package com.example.Assignment.Service;

import com.example.Assignment.DTO.OrderRequestDTO;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;


@Service
public class NotificationService {

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    @KafkaListener(topics = "order-events", groupId = "notification-group")
    public void notifyUser(String message) {
        try {
            ObjectMapper mapper = new ObjectMapper();
            OrderRequestDTO order = mapper.readValue(message, OrderRequestDTO.class);

            log.info("[NotificationService] User {} notified to order {} ", order.getUserId(), order.getOrderId());

        } catch (Exception e) {
            log.error("[NotificationService] Failed to process message", e);
        }
    }
}
