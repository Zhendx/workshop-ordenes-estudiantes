package com.workshop.ordenes.application.service;

import com.workshop.ordenes.application.input.port.OrderCommandInputPort;
import com.workshop.ordenes.application.output.port.CatalogOutputPort;
import com.workshop.ordenes.application.output.port.OrderOutputPort;
import com.workshop.ordenes.application.output.port.OutboxOutputPort;
import com.workshop.ordenes.domain.Customer;
import com.workshop.ordenes.domain.Order;
import com.workshop.ordenes.domain.OrderEvent;
import com.workshop.ordenes.domain.OrderEventType;
import com.workshop.ordenes.domain.OrderItem;
import com.workshop.ordenes.domain.OrderStatus;
import com.workshop.ordenes.domain.Product;
import com.workshop.ordenes.infrastructure.exception.InvalidStateTransitionException;
import com.workshop.ordenes.infrastructure.exception.OrderNotFoundException;
import com.workshop.ordenes.infrastructure.exception.ValidationException;
import com.workshop.ordenes.util.IdGenerator;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.List;

/**
 * ===================== PASO 2 - COMMANDS =====================
 * Test que valida este paso: Paso2CommandsTest
 *
 * CASO DE USO (lado Command). Implementa el puerto de entrada y depende SOLO de
 * puertos de salida
 * (OrderOutputPort, CatalogOutputPort, OutboxOutputPort): nunca de clases de
 * infrastructure.
 *
 * Patron de cada command: validar -> cambiar el Write Model -> publicar un
 * evento en la outbox.
 *
 * Recordatorio reactivo: NADA se ejecuta hasta que alguien se suscribe.
 * Encadenen todo en una unica cadena
 * (flatMap / then) y devuelvanla; un "save" suelto que no se encadena nunca se
 * ejecuta.
 *
 * Reglas de negocio (los errores son excepciones de infrastructure.exception,
 * emitidas con Mono.error):
 * createOrder -> ValidationException si: el cliente no existe ("Customer not
 * found"), no hay items,
 * algun item tiene quantity <= 0, o algun producto no existe.
 * payOrder -> OrderNotFoundException si no existe;
 * InvalidStateTransitionException si no esta PENDING.
 * cancelOrder -> igual que payOrder (solo se cancela una orden PENDING).
 * Una orden invalida NO debe dejar rastro en la outbox: validen ANTES de
 * guardar y publicar.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OrderCommandServiceImpl implements OrderCommandInputPort {

    private final OrderOutputPort orderOutputPort;
    private final CatalogOutputPort catalogOutputPort;
    private final OutboxOutputPort outboxOutputPort;

    @Override
    public Mono<String> createOrder(String customerId, List<OrderItem> items) {
        // TODO Paso 2: componer la cadena
        // validateCustomerExists(customerId)
        // .then(validateItems(items)) (usen Mono.defer para que se evalue al
        // suscribirse)
        // .then(...construir la orden con buildPendingOrder(...))
        // .flatMap(orderOutputPort::saveOrder)
        // .flatMap(savedOrder -> publishOrderEvent(ORDER_CREATED,
        // savedOrder).thenReturn(savedOrder.getId()))
        // Pista: LogUtil.logCommandExecuted(log, "createOrder", orderId) en un doOnNext
        // deja trazabilidad.
        return validateCustomerExists(customerId)
                .then(validateItems(items))
                .then(Mono.defer(() -> {
                    Order order = buildPendingOrder(customerId, items);
                    return Mono.just(order);
                }))
                .flatMap(orderOutputPort::saveOrder)
                .flatMap(savedOrder -> publishOrderEvent(OrderEventType.ORDER_CREATED, savedOrder)
                        .thenReturn(savedOrder.getId()));
    }

    @Override
    public Mono<Void> payOrder(String orderId) {
        // TODO Paso 2: reutilizar changeStatusOfPendingOrder(orderId, PAID, "pay",
        // ORDER_PAID)
        return changeStatusOfPendingOrder(orderId, OrderStatus.PAID, "pay", OrderEventType.ORDER_PAID);
    }

    @Override
    public Mono<Void> cancelOrder(String orderId) {
        // TODO Paso 2: reutilizar changeStatusOfPendingOrder(orderId, CANCELLED,
        // "cancel", ORDER_CANCELLED)
        return changeStatusOfPendingOrder(orderId, OrderStatus.CANCELLED, "cancel", OrderEventType.ORDER_CANCELLED);
    }

    // ------------------------------------------------------------------
    // validaciones

    /**
     * TODO Paso 2: catalogOutputPort.findCustomerById(...) +
     * switchIfEmpty(Mono.error(new ValidationException(...))).
     */
    private Mono<Customer> validateCustomerExists(String customerId) {
        return catalogOutputPort.findCustomerById(customerId)
                .switchIfEmpty(Mono.error(new ValidationException("Customer not found")));
    }

    /**
     * TODO Paso 2: items null o vacio -> ValidationException("Order must have at
     * least one item").
     * Si no, validar cada item en orden:
     * Flux.fromIterable(items).concatMap(this::validateItem).then().
     */
    private Mono<Void> validateItems(List<OrderItem> items) {
        return (items == null || items.isEmpty())
                ? Mono.error(new ValidationException("Order must have at least one item"))
                : Flux.fromIterable(items).concatMap(this::validateItem).then();
    }

    /**
     * TODO Paso 2: quantity > 0 y el producto debe existir en el catalogo
     * (catalogOutputPort.findProductById).
     */
    private Mono<Product> validateItem(OrderItem item) {
        if (item.getQuantity() <= 0) {
            return Mono.error(new ValidationException("Item quantity must be greater than zero"));
        }
        return catalogOutputPort.findProductById(item.getProductId())
                .switchIfEmpty(Mono.error(new ValidationException("Product does not exist")));
    }

    // ------------------------------------------------------------------
    // construccion y transiciones

    /**
     * TODO Paso 2: Order.builder() con id = IdGenerator.newId(), customerId, items
     * (List.copyOf),
     * status PENDING y createdAt = Instant.now().
     */
    private Order buildPendingOrder(String customerId, List<OrderItem> items) {
        return Order.builder()
                .id(IdGenerator.newId())
                .customerId(customerId)
                .items(List.copyOf(items))
                .status(OrderStatus.PENDING)
                .createdAt(Instant.now())
                .build();
    }

    /**
     * TODO Paso 2: findPendingOrderOrFail -> cambiar el estado (order.setStatus) ->
     * saveOrder -> publishOrderEvent.
     */
    private Mono<Void> changeStatusOfPendingOrder(String orderId, OrderStatus newStatus, String actionName,
            OrderEventType eventType) {
        return findPendingOrderOrFail(orderId, actionName)
                .flatMap(order -> {
                    order.setStatus(newStatus);
                    return orderOutputPort.saveOrder(order)
                            .then(publishOrderEvent(eventType, order));
                });
        // throw new UnsupportedOperationException("TODO Paso 2:
        // changeStatusOfPendingOrder");
    }

    /**
     * TODO Paso 2: orderOutputPort.findOrderById(...)
     * .switchIfEmpty(Mono.error(new OrderNotFoundException(orderId)))
     * y si !order.isPending() -> Mono.error(new
     * InvalidStateTransitionException("Cannot " + actionName + " ...")).
     */
    private Mono<Order> findPendingOrderOrFail(String orderId, String actionName) {
        return orderOutputPort.findOrderById(orderId)
                .switchIfEmpty(Mono.error(new OrderNotFoundException(orderId)))
                .flatMap(order -> {
                    if (!order.isPending()) {
                        return Mono.error(new InvalidStateTransitionException(
                                "Cannot " + actionName + " order with status " + order.getStatus()));
                    }
                    return Mono.just(order);
                });
    }

    /**
     * TODO Paso 2: crear un OrderEvent (eventId = IdGenerator.newId(), type,
     * orderId) y publicarlo con
     * outboxOutputPort.publishEvent(event).
     */
    private Mono<Void> publishOrderEvent(OrderEventType eventType, Order order) {
        OrderEvent event = OrderEvent.builder()
                .eventId(IdGenerator.newId())
                .type(eventType)
                .orderId(order.getId())
                .build();
        return outboxOutputPort.publishEvent(event);
    }
}
