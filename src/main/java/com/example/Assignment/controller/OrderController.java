package com.example.Assignment.controller;


import com.example.Assignment.KafkaConfig.OrderProducerSendToKafka;
import com.example.Assignment.DTO.OrderRequestDTO;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final OrderProducerSendToKafka orderProducerSendToKafka;

    public OrderController(OrderProducerSendToKafka orderProducerSendToKafka) {
        this.orderProducerSendToKafka = orderProducerSendToKafka;
    }

    @PostMapping
    public ResponseEntity<String> createOrder(@RequestBody OrderRequestDTO orderRequest) {
        orderProducerSendToKafka.sendOrder(orderRequest);
        return ResponseEntity.ok("Order sent to Kafka successfully");
    }
}
