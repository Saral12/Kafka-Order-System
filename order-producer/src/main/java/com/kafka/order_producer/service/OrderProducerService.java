package com.kafka.order_producer.service;

import com.kafka.order_producer.dto.Order;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import utils.Constants;

import java.util.concurrent.CompletableFuture;

@Service
public class OrderProducerService {

    private final KafkaTemplate<String, Order> kafkaTemplate;

    public OrderProducerService(KafkaTemplate<String, Order> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public CompletableFuture<SendResult<String, Order>> publishToKafka(Order order) {

        // Send is used to send message to kafka, it takes in 3 args, topic, key and message. Key is optional.
        return kafkaTemplate.send(Constants.KafkaConstants.ORDERS_RELIABILITY, order.getOrderId(), order);



    }
}
