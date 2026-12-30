package com.workshop.ordenes.application.service;

import com.workshop.ordenes.application.input.port.OrderProjectionInputPort;
import com.workshop.ordenes.application.output.port.CustomerStatsOutputPort;
import com.workshop.ordenes.application.output.port.DeadLetterOutputPort;
import com.workshop.ordenes.application.output.port.OrderOutputPort;
import com.workshop.ordenes.application.output.port.OrderSummaryOutputPort;
import com.workshop.ordenes.application.output.port.OutboxOutputPort;
import com.workshop.ordenes.domain.CustomerStats;
import com.workshop.ordenes.domain.DeadLetter;
import com.workshop.ordenes.domain.Order;
import com.workshop.ordenes.domain.OrderEvent;
import com.workshop.ordenes.domain.OrderEventType;
import com.workshop.ordenes.domain.ReconciliationReport;
import com.workshop.ordenes.infrastructure.exception.OrderNotFoundException;
import com.workshop.ordenes.util.LogUtil;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;

/**
 * ===================== PASOS 5, 7 y 8 - EL PROJECTOR (el corazon del ejercicio) =====================
 * Tests que validan estos pasos:  Paso5ProjectionTest, Paso7IdempotenceTest, Paso8DeadLetterAndReconcileTest
 *
 * CASO DE USO (sincronizacion): lleva los eventos de la outbox al Read Model.
 * Esta clase NO tiene @Scheduled ni sabe cada cuanto corre: quien la dispara es un adapter de entrada
 * (OrderProjectorSchedulerAdapter, o el DebugController simulando un consumer de broker).
 *
 * Flujo de un evento:
 *   projectEvent -> updateReadModel -> loadOrderOrFail -> applyEventToReadModel -> (una proyeccion por tipo)
 *   y si algo falla en cualquier punto -> (Paso 8) sendToDeadLetterQueue.
 *
 * ORDEN SUGERIDO: primero todo el Paso 5 (sin idempotencia) hasta que Paso5ProjectionTest pase,
 * despues el Paso 7, despues el Paso 8.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OrderProjectionServiceImpl implements OrderProjectionInputPort {

    private final OutboxOutputPort outboxOutputPort;
    private final OrderOutputPort orderOutputPort;
    private final OrderSummaryOutputPort orderSummaryOutputPort;
    private final CustomerStatsOutputPort customerStatsOutputPort;
    private final DeadLetterOutputPort deadLetterOutputPort;
    private final OrderSummaryAssembler orderSummaryAssembler;

    /** Ya implementado: drena la outbox y proyecta los eventos EN ORDEN (concatMap, no flatMap). */
    @Override
    public Mono<Void> projectPendingEvents() {
        return outboxOutputPort.pollPendingEvents()
                .concatMap(this::projectEvent)
                .then();
    }

    /**
     * Punto de entrada por evento. Nunca debe terminar en error: si la proyeccion falla, el evento
     * no se pierde en silencio (Paso 8).
     */
    @Override
    public Mono<Void> projectEvent(OrderEvent event) {
        return updateReadModel(event)
                .onErrorResume(error -> {
                    // TODO Paso 8: en vez de solo loguear, guardar el evento fallido en la Dead Letter Queue
                    //              devolviendo sendToDeadLetterQueue(event, error).
                    //LogUtil.logProjectionFailure(log, event, error);
                    return sendToDeadLetterQueue(event, error);
                    //return Mono.empty();
                });
    }

    // ------------------------------------------------------------------ PASO 5 y 7: nucleo de la proyeccion

    /**
     * TODO Paso 5 (sin idempotencia todavia): loadOrderOrFail(event)
     *      .flatMap(order -> applyEventToReadModel(event.getType(), order)).
     *
     * TODO Paso 7 (idempotencia): antes de aplicar, preguntar outboxOutputPort.isEventProcessed(eventId):
     *      - si ya fue procesado -> ignorarlo (LogUtil.logDuplicateEventSkipped) y devolver Mono.empty().
     *      - si no -> aplicarlo y, SOLO si todo salio bien, outboxOutputPort.markEventAsProcessed(eventId).
     *      Pista: flatMap(alreadyProcessed -> alreadyProcessed ? ... : ...) y .then(Mono.defer(() -> ...)).
     */
    private Mono<Void> updateReadModel(OrderEvent event) {
        return outboxOutputPort.isEventProcessed(event.getEventId())
                .flatMap(alreadyProcessed -> {
                    if (alreadyProcessed) {
                        LogUtil.logDuplicateEventSkipped(log, event);
                        return Mono.empty();
                    } else {
                        return loadOrderOrFail(event)
                                .flatMap(order -> applyEventToReadModel(event.getType(), order))
                                .then(Mono.defer(() -> outboxOutputPort.markEventAsProcessed(event.getEventId())));
                    }
                });
    }

    /** TODO Paso 5: orderOutputPort.findOrderById(...) + switchIfEmpty(Mono.error(new OrderNotFoundException(...))). */
    private Mono<Order> loadOrderOrFail(OrderEvent event) {
        return orderOutputPort.findOrderById(event.getOrderId())
                .switchIfEmpty(Mono.error(new OrderNotFoundException(event.getOrderId())));
    }

    /** TODO Paso 5: switch sobre el tipo de evento -> projectOrderCreated / projectStatusChange / projectOrderCancelled. */
    private Mono<Void> applyEventToReadModel(OrderEventType eventType, Order order) {
        switch (eventType) {
            case ORDER_CREATED:
                return projectOrderCreated(order);
            case ORDER_PAID:
                return projectStatusChange(order);
            case ORDER_CANCELLED:
                return projectOrderCancelled(order);
            default:
                break;
        }
        return Mono.empty(); // en caso de evento desconocido, no hacer nada
    }

    // ------------------------------------------------------------------ PASO 5: una proyeccion por tipo de evento

    /**
     * TODO Paso 5: orderSummaryAssembler.assemble(order) -> saveSummary -> addOrderToCustomerStats(customerId, total).
     */
    private Mono<Void> projectOrderCreated(Order order) {
        return orderSummaryAssembler.assemble(order)
                .flatMap(orderSummaryOutputPort::saveSummary)
                .flatMap(orderSummary -> addOrderToCustomerStats(order.getCustomerId(), orderSummary.getTotal()))
                .then();
    }

    /** TODO Paso 5: findSummaryByOrderId -> summary.withStatus(order.getStatus()) -> saveSummary. */
    private Mono<Void> projectStatusChange(Order order) {
        return orderSummaryOutputPort.findSummaryByOrderId(order.getId())
                .flatMap(summary -> orderSummaryOutputPort.saveSummary(summary.withStatus(order.getStatus())))
                .then();
    }

    /**
     * TODO Paso 5: actualizar el estado del summary (como projectStatusChange) Y ADEMAS restar la orden
     * de los acumulados del cliente con removeOrderFromCustomerStats(customerId, summary.getTotal()).
     */
    private Mono<Void> projectOrderCancelled(Order order) {
        return orderSummaryOutputPort.findSummaryByOrderId(order.getId())
                .flatMap(summary -> orderSummaryOutputPort.saveSummary(summary.withStatus(order.getStatus()))
                .then(removeOrderFromCustomerStats(order.getCustomerId(), summary.getTotal())))
                .then();
    }

    /**
     * TODO Paso 5: findStatsByCustomerId(...).defaultIfEmpty(CustomerStats.empty(customerId))
     *      .map(stats -> stats.withOrderAdded(orderTotal)).flatMap(customerStatsOutputPort::saveStats).then().
     */
    private Mono<Void> addOrderToCustomerStats(String customerId, BigDecimal orderTotal) {
        return customerStatsOutputPort.findStatsByCustomerId(customerId)
                .defaultIfEmpty(CustomerStats.empty(customerId))
                .map(stats -> stats.withOrderAdded(orderTotal))
                .flatMap(customerStatsOutputPort::saveStats)
                .then();
    }

    /** TODO Paso 5: igual que addOrderToCustomerStats pero con stats.withOrderRemoved(orderTotal). */
    private Mono<Void> removeOrderFromCustomerStats(String customerId, BigDecimal orderTotal) {
        return customerStatsOutputPort.findStatsByCustomerId(customerId)
                .defaultIfEmpty(CustomerStats.empty(customerId))
                .map(stats -> stats.withOrderRemoved(orderTotal))
                .flatMap(customerStatsOutputPort::saveStats)
                .then();
    }

    // ------------------------------------------------------------------ PASO 8: fallas y reconciliacion

    /**
     * TODO Paso 8: LogUtil.logProjectionFailure(...) y guardar un DeadLetter (event + error.getMessage())
     * con deadLetterOutputPort.saveDeadLetter(...).then().
     */
    private Mono<Void> sendToDeadLetterQueue(OrderEvent event, Throwable error) {
        LogUtil.logProjectionFailure(log, event, error);
        return deadLetterOutputPort.saveDeadLetter(
            DeadLetter.builder()
                .event(event)
                .errorMessage(error.getMessage())
                .build()
            )
            .then();
    }

    /**
     * TODO Paso 8: ordenes del Write Model (orderOutputPort.findAllOrders()) que NO tienen summary en el
     * Read Model (orderSummaryOutputPort.findSummaryByOrderId(...).hasElement()).
     * Devolver new ReconciliationReport(cantidad, ids).
     */
    @Override
    public Mono<ReconciliationReport> findOrdersMissingFromReadModel() {
        return orderOutputPort.findAllOrders()
                .flatMap(order -> orderSummaryOutputPort.findSummaryByOrderId(order.getId())
                        .hasElement()
                        .filter(hasSummary -> !hasSummary)
                        .map(hasNoSummary -> order.getId()))
                .collectList()
                .map(ids -> new ReconciliationReport(ids.size(), ids));
    }

    /** Ya implementado. */
    @Override
    public Flux<DeadLetter> findDeadLetters() {
        return deadLetterOutputPort.findAllDeadLetters();
    }
}
