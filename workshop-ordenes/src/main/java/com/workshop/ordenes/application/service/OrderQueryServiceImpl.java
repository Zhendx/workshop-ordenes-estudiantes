package com.workshop.ordenes.application.service;

import com.workshop.ordenes.application.input.port.OrderQueryInputPort;
import com.workshop.ordenes.application.output.port.CustomerStatsOutputPort;
import com.workshop.ordenes.application.output.port.OrderOutputPort;
import com.workshop.ordenes.application.output.port.OrderSummaryOutputPort;
import com.workshop.ordenes.domain.CustomerStats;
import com.workshop.ordenes.domain.Order;
import com.workshop.ordenes.domain.OrderSummary;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * ===================== PASO 3 - QUERIES =====================
 * Test que valida este paso:  Paso3QueriesTest
 *
 * CASO DE USO (lado Query). Solo LEE: sin validaciones de negocio y sin efectos secundarios.
 *   - getOrderById            -> Write Model  (orderOutputPort)          fuente de verdad
 *   - las otras tres queries  -> Read Model   (orderSummaryOutputPort / customerStatsOutputPort)
 *
 * Cada metodo es una linea: delegar en el puerto de salida correspondiente.
 * Un Mono vacio significa "no encontrado" (el adapter REST lo convierte en 404): NO lancen excepciones aqui.
 */
@Service
@RequiredArgsConstructor
public class OrderQueryServiceImpl implements OrderQueryInputPort {

    private final OrderOutputPort orderOutputPort;
    private final OrderSummaryOutputPort orderSummaryOutputPort;
    private final CustomerStatsOutputPort customerStatsOutputPort;

    @Override
    public Mono<Order> getOrderById(String orderId) {
        // TODO Paso 3
        return orderOutputPort.findOrderById(orderId);
    }

    @Override
    public Mono<OrderSummary> getOrderSummaryById(String orderId) {
        // TODO Paso 3
        return orderSummaryOutputPort.findSummaryByOrderId(orderId);
    }

    @Override
    public Flux<OrderSummary> getOrderSummariesByCustomer(String customerId) {
        // TODO Paso 3
        return orderSummaryOutputPort.findSummariesByCustomerId(customerId);
    }

    @Override
    public Mono<CustomerStats> getCustomerStats(String customerId) {
        // TODO Paso 3
        return customerStatsOutputPort.findStatsByCustomerId(customerId);
    }
}
