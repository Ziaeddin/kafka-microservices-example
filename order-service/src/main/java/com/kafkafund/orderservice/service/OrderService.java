package com.kafkafund.orderservice.service;

import com.kafkafund.orderservice.dto.CreateOrderRequest;
import com.kafkafund.orderservice.event.OrderCreatedEvent;
import com.kafkafund.orderservice.model.Order;
import com.kafkafund.orderservice.model.OrderStatus;
import com.kafkafund.orderservice.repository.OrderRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Optional;

/**
 * OrderService - Core business logic for order management
 * 
 * Key Learning: This service demonstrates:
 * - Transactional boundaries
 * - Event publishing after successful operations
 * - Business rule validation
 * - Separation of concerns
 */
@Service
@Transactional
public class OrderService {
    
    private static final Logger logger = LoggerFactory.getLogger(OrderService.class);
    
    private final OrderRepository orderRepository;
    private final KafkaProducerService kafkaProducerService;
    
    public OrderService(OrderRepository orderRepository, KafkaProducerService kafkaProducerService) {
        this.orderRepository = orderRepository;
        this.kafkaProducerService = kafkaProducerService;
    }
    
    /**
     * Create a new order
     * 
     * Key Learning: This method shows the complete flow:
     * 1. Validate input
     * 2. Create entity
     * 3. Persist to database
     * 4. Publish event to Kafka
     * 5. Return result
     */
    public Order createOrder(CreateOrderRequest request) {
        logger.info("Creating new order: {}", request);
        
        // Create the order entity
        Order order = new Order(
            request.getUserId(),
            request.getStockSymbol(),
            request.getOrderType(),
            request.getQuantity(),
            request.getPrice()
        );
        
        // Save to database
        Order savedOrder = orderRepository.save(order);
        logger.info("Order saved with ID: {}", savedOrder.getId());
        
        // Publish event to Kafka
        try {
            kafkaProducerService.publishOrderCreated(savedOrder);
            logger.info("Order created event published successfully");
        } catch (Exception e) {
            logger.error("Failed to publish order created event: {}", e.getMessage());
            // In a real application, you might want to:
            // - Rollback the transaction
            // - Store the event for later retry
            // - Alert monitoring systems
        }
        
        return savedOrder;
    }
    
    /**
     * Execute an order (simulate market execution)
     */
    public Order executeOrder(Long orderId) {
        logger.info("Executing order: {}", orderId);
        
        Optional<Order> orderOpt = orderRepository.findById(orderId);
        if (orderOpt.isEmpty()) {
            throw new IllegalArgumentException("Order not found: " + orderId);
        }
        
        Order order = orderOpt.get();
        if (order.getStatus() != OrderStatus.PENDING) {
            throw new IllegalStateException("Order is not in PENDING status: " + orderId);
        }
        
        // Update order status
        order.setStatus(OrderStatus.EXECUTED);
        order.setExecutedAt(java.time.LocalDateTime.now());
        
        Order executedOrder = orderRepository.save(order);
        logger.info("Order executed: {}", executedOrder.getId());
        
        // Publish execution event
        try {
            kafkaProducerService.publishOrderExecuted(executedOrder);
            logger.info("Order executed event published successfully");
        } catch (Exception e) {
            logger.error("Failed to publish order executed event: {}", e.getMessage());
        }
        
        return executedOrder;
    }
    
    /**
     * Get order by ID
     */
    @Transactional(readOnly = true)
    public Optional<Order> getOrderById(Long orderId) {
        return orderRepository.findById(orderId);
    }
    
    /**
     * Get all orders for a user
     */
    @Transactional(readOnly = true)
    public List<Order> getOrdersByUserId(String userId) {
        return orderRepository.findByUserId(userId);
    }
    
    /**
     * Get orders by status
     */
    @Transactional(readOnly = true)
    public List<Order> getOrdersByStatus(OrderStatus status) {
        return orderRepository.findByStatus(status);
    }
    
    /**
     * Get pending orders for a specific stock
     */
    @Transactional(readOnly = true)
    public List<Order> getPendingOrdersByStock(String stockSymbol) {
        return orderRepository.findPendingOrdersByStock(stockSymbol);
    }
    
    /**
     * Cancel an order
     */
    public Order cancelOrder(Long orderId) {
        logger.info("Cancelling order: {}", orderId);
        
        Optional<Order> orderOpt = orderRepository.findById(orderId);
        if (orderOpt.isEmpty()) {
            throw new IllegalArgumentException("Order not found: " + orderId);
        }
        
        Order order = orderOpt.get();
        if (order.getStatus() != OrderStatus.PENDING) {
            throw new IllegalStateException("Order cannot be cancelled: " + orderId);
        }
        
        order.setStatus(OrderStatus.CANCELLED);
        Order cancelledOrder = orderRepository.save(order);
        
        // Publish cancellation event
        try {
            kafkaProducerService.publishOrderCancelled(cancelledOrder);
            logger.info("Order cancelled event published successfully");
        } catch (Exception e) {
            logger.error("Failed to publish order cancelled event: {}", e.getMessage());
        }
        
        return cancelledOrder;
    }
    
    /**
     * Get order statistics
     */
    @Transactional(readOnly = true)
    public OrderStatistics getOrderStatistics(String userId) {
        long totalOrders = orderRepository.countByUserId(userId);
        long pendingOrders = orderRepository.countByUserIdAndStatus(userId, OrderStatus.PENDING);
        long executedOrders = orderRepository.countByUserIdAndStatus(userId, OrderStatus.EXECUTED);
        long cancelledOrders = orderRepository.countByUserIdAndStatus(userId, OrderStatus.CANCELLED);
        
        return new OrderStatistics(totalOrders, pendingOrders, executedOrders, cancelledOrders);
    }
    
    /**
     * Inner class for order statistics
     */
    public static class OrderStatistics {
        private final long totalOrders;
        private final long pendingOrders;
        private final long executedOrders;
        private final long cancelledOrders;
        
        public OrderStatistics(long totalOrders, long pendingOrders, 
                            long executedOrders, long cancelledOrders) {
            this.totalOrders = totalOrders;
            this.pendingOrders = pendingOrders;
            this.executedOrders = executedOrders;
            this.cancelledOrders = cancelledOrders;
        }
        
        // Getters
        public long getTotalOrders() { return totalOrders; }
        public long getPendingOrders() { return pendingOrders; }
        public long getExecutedOrders() { return executedOrders; }
        public long getCancelledOrders() { return cancelledOrders; }
    }
}
