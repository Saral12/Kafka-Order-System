package com.kafka.order_producer.controller;


import com.kafka.order_producer.dto.Order;
import com.kafka.order_producer.service.OrderProducerService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/orders")
public class OrdersController {

    private final OrderProducerService orderProducerService;

    public OrdersController(OrderProducerService orderProducerService) {
        this.orderProducerService = orderProducerService;
    }

    @PostMapping("/createOrder")
    public CompletableFuture<ResponseEntity<String>> createOrder(
            @RequestBody Order order) {

        return orderProducerService.publishToKafka(order)
                .thenApply(result ->
                        ResponseEntity.status(HttpStatus.ACCEPTED)
                                .body("Order published successfully: " + order.getOrderId())
                )
                .exceptionally(ex ->
                        ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                                .body("Failed to publish order: " + ex.getMessage())
                );
    }
}
