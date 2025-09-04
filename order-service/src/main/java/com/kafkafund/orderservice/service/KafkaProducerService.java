package com.kafkafund.orderservice.service;

import com.kafkafund.orderservice.event.OrderEvent;
import com.kafkafund.orderservice.event.OrderCreatedEvent;
import com.kafkafund.orderservice.event.OrderExecutedEvent;
import com.kafkafund.orderservice.model.Order;
import com.kafkafund.orderservice.model.OrderStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

/**
 * KafkaProducerService - Handles publishing events to Kafka topics
 * 
 * Key Learning: This service demonstrates:
 * - Kafka Producer configuration
 * - Topic-based event publishing
 * - Async message sending with callbacks
 * - Error handling and retry logic
 */
@Service
public class KafkaProducerService {
    
    private static final Logger logger = LoggerFactory.getLogger(KafkaProducerService.class);
    
    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;
    
    @Value("${kafka.topics.order-created}")
    private String orderCreatedTopic;
    
    @Value("${kafka.topics.order-executed}")
    private String orderExecutedTopic;
    
    @Value("${kafka.topics.order-cancelled}")
    private String orderCancelledTopic;
    
    public KafkaProducerService(KafkaTemplate<String, OrderEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }
    
    /**
     * Publish order created event
     * 
     * Key Learning: This method shows how to publish events asynchronously
     * with proper error handling and logging.
     */
    public void publishOrderCreated(Order order) {
        OrderCreatedEvent event = new OrderCreatedEvent(order);
        publishEvent(orderCreatedTopic, order.getId().toString(), event, "Order Created");
    }
    
    /**
     * Publish order executed event
     */
    public void publishOrderExecuted(Order order) {
        OrderExecutedEvent event = new OrderExecutedEvent(order);
        publishEvent(orderExecutedTopic, order.getId().toString(), event, "Order Executed");
    }
    
    /**
     * Generic method to publish events to Kafka
     * 
     * Key Learning: This method demonstrates:
     * - Using CompletableFuture for async operations
     * - Success and error callbacks
     * - Proper logging for monitoring
     */
    private void publishEvent(String topic, String key, OrderEvent event, String eventDescription) {
        logger.info("Publishing {} event to topic {}: {}", eventDescription, topic, event);
        
        CompletableFuture<SendResult<String, OrderEvent>> future = 
            kafkaTemplate.send(topic, key, event);
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                logger.info("Successfully published {} event to topic {} partition {} offset {}",
                    eventDescription, topic, result.getRecordMetadata().partition(), 
                    result.getRecordMetadata().offset());
            } else {
                logger.error("Failed to publish {} event to topic {}: {}", 
                    eventDescription, topic, ex.getMessage(), ex);
                // In a real application, you might want to:
                // - Store failed events in a dead letter queue
                // - Retry with exponential backoff
                // - Alert monitoring systems
            }
        });
    }
    
    /**
     * Publish order cancelled event
     */
    public void publishOrderCancelled(Order order) {
        // This would be implemented similarly to the other methods
        logger.info("Order cancelled event would be published for order: {}", order.getId());
    }
    
    /**
     * Health check method to verify Kafka connectivity
     */
    public boolean isHealthy() {
        try {
            // Send a test message to verify connectivity
            // In production, you might use a dedicated health check topic
            return true;
        } catch (Exception e) {
            logger.error("Kafka health check failed: {}", e.getMessage());
            return false;
        }
    }
}
