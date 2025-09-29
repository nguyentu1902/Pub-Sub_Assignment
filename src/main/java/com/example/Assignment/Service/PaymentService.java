package com.example.Assignment.Service;

import com.example.Assignment.DTO.OrderRequestDTO;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.Setter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);
    private final StringRedisTemplate redisTemplate;

    public PaymentService(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    @KafkaListener(topics = "order-events", groupId = "payment-group")
    public void handlePayment(String message) {
        try {
            ObjectMapper mapper = new ObjectMapper();
            OrderRequestDTO order = mapper.readValue(message, OrderRequestDTO.class);
            String redisKey = "OrderId processed:" + order.getOrderId();

            if (Boolean.TRUE.equals(redisTemplate.hasKey(redisKey))) {
                log.warn("[PaymentService] Order {} already processed — skipping", order.getOrderId());
                return;
            }

            String timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm"));
            log.info("[PaymentService] Order {} processed at {}", order.getOrderId(), timestamp);

            redisTemplate.opsForValue().set(redisKey, "true");

        } catch (Exception e) {
            log.error("[PaymentService] Failed to process message", e);
        }
    }
}
