package com.kafkafund.portfolioservice.service;

import com.kafkafund.portfolioservice.model.Portfolio;
import com.kafkafund.portfolioservice.model.PortfolioRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Optional;

/**
 * KafkaConsumerService - Handles consuming events from Kafka topics
 * 
 * Key Learning: This service demonstrates:
 * - Kafka Consumer configuration
 * - Event-driven portfolio updates
 * - Message deserialization
 * - Error handling and logging
 */
@Service
public class KafkaConsumerService {
    
    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumerService.class);
    
    private final PortfolioRepository portfolioRepository;
    
    @Autowired
    public KafkaConsumerService(PortfolioRepository portfolioRepository) {
        this.portfolioRepository = portfolioRepository;
    }
    
    /**
     * Consume order created events
     * 
     * Key Learning: @KafkaListener automatically creates a consumer
     * that listens to the specified topic. This method will be called
     * whenever a message arrives on the 'order-created' topic.
     */
    @KafkaListener(
        topics = "${kafka.topics.order-created}",
        groupId = "${spring.kafka.consumer.group-id}",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleOrderCreated(@Payload Object orderEvent,
                                 @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                                 @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                                 @Header(KafkaHeaders.OFFSET) long offset) {
        
        logger.info("Received order created event from topic: {}, partition: {}, offset: {}", 
                   topic, partition, offset);
        
        try {
            // In a real application, you would deserialize this to a proper OrderEvent
            // For now, we'll log the event and simulate portfolio updates
            logger.info("Processing order created event: {}", orderEvent);
            
            // Simulate portfolio update logic
            // This would typically involve:
            // 1. Extracting order details from the event
            // 2. Finding or creating portfolio entry
            // 3. Updating portfolio based on order type and quantity
            
            logger.info("Order created event processed successfully");
            
        } catch (Exception e) {
            logger.error("Error processing order created event: {}", e.getMessage(), e);
            // In a real application, you might want to:
            // - Send to dead letter queue
            // - Retry with exponential backoff
            // - Alert monitoring systems
        }
    }
    
    /**
     * Consume order executed events
     */
    @KafkaListener(
        topics = "${kafka.topics.order-executed}",
        groupId = "${spring.kafka.consumer.group-id}",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleOrderExecuted(@Payload Object orderEvent,
                                  @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                                  @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                                  @Header(KafkaHeaders.OFFSET) long offset) {
        
        logger.info("Received order executed event from topic: {}, partition: {}, offset: {}", 
                   topic, partition, offset);
        
        try {
            logger.info("Processing order executed event: {}", orderEvent);
            
            // Simulate portfolio update logic for executed orders
            // This would typically involve:
            // 1. Finding the portfolio entry
            // 2. Updating quantities and average prices
            // 3. Calculating new total values
            
            logger.info("Order executed event processed successfully");
            
        } catch (Exception e) {
            logger.error("Error processing order executed event: {}", e.getMessage(), e);
        }
    }
    
    /**
     * Consume order cancelled events
     */
    @KafkaListener(
        topics = "${kafka.topics.order-cancelled}",
        groupId = "${spring.kafka.consumer.group-id}",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleOrderCancelled(@Payload Object orderEvent,
                                   @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                                   @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                                   @Header(KafkaHeaders.OFFSET) long offset) {
        
        logger.info("Received order cancelled event from topic: {}, partition: {}, offset: {}", 
                   topic, partition, offset);
        
        try {
            logger.info("Processing order cancelled event: {}", orderEvent);
            
            // Simulate portfolio update logic for cancelled orders
            // This would typically involve:
            // 1. Reversing any pending portfolio changes
            // 2. Updating order status tracking
            
            logger.info("Order cancelled event processed successfully");
            
        } catch (Exception e) {
            logger.error("Error processing order cancelled event: {}", e.getMessage(), e);
        }
    }
    
    /**
     * Helper method to update portfolio based on order execution
     * 
     * Key Learning: This method demonstrates how to handle
     * different order types (BUY vs SELL) and update portfolios accordingly.
     */
    private void updatePortfolio(String userId, String stockSymbol, 
                               String orderType, Integer quantity, BigDecimal price) {
        
        Optional<Portfolio> existingPortfolio = 
            portfolioRepository.findByUserIdAndStockSymbol(userId, stockSymbol);
        
        if (existingPortfolio.isPresent()) {
            Portfolio portfolio = existingPortfolio.get();
            
            if ("BUY".equals(orderType)) {
                portfolio.addShares(quantity, price);
            } else if ("SELL".equals(orderType)) {
                portfolio.removeShares(quantity);
            }
            
            portfolioRepository.save(portfolio);
            logger.info("Portfolio updated for user: {}, stock: {}", userId, stockSymbol);
            
        } else if ("BUY".equals(orderType)) {
            // Create new portfolio entry for first purchase
            Portfolio newPortfolio = new Portfolio(userId, stockSymbol, quantity, price);
            portfolioRepository.save(newPortfolio);
            logger.info("New portfolio created for user: {}, stock: {}", userId, stockSymbol);
        }
    }
}
