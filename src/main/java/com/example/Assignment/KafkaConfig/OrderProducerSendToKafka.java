package com.example.Assignment.KafkaConfig;

import com.example.Assignment.DTO.OrderRequestDTO;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class OrderProducerSendToKafka {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private static final Logger log = LoggerFactory.getLogger(OrderProducerSendToKafka.class);

    @Value("${spring.kafka.topic.name:order-events}")
    private String topicName;

    public OrderProducerSendToKafka(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    public void sendOrder(OrderRequestDTO orderRequestDTO) {
        try {
            String message = objectMapper.writeValueAsString(orderRequestDTO);
            kafkaTemplate.send(topicName, orderRequestDTO.getOrderId(), message);
            log.info("[Producer] Sent order {} to topic 'order-events'", orderRequestDTO.getOrderId());
        } catch (JsonProcessingException e) {
            log.error("[Producer] Failed to serialize order {}", orderRequestDTO.getOrderId(), e);
        }
    }
}

