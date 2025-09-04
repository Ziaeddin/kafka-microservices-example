package com.kafkafund.orderservice.repository;

import com.kafkafund.orderservice.model.Order;
import com.kafkafund.orderservice.model.OrderStatus;
import com.kafkafund.orderservice.model.OrderType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;

/**
 * OrderRepository - Data access layer for Order entities
 * 
 * Key Learning: Spring Data JPA provides powerful query methods
 * and custom queries. This repository will be used by the service
 * layer to persist and retrieve orders.
 */
@Repository
public interface OrderRepository extends JpaRepository<Order, Long> {
    
    /**
     * Find orders by user ID
     */
    List<Order> findByUserId(String userId);
    
    /**
     * Find orders by status
     */
    List<Order> findByStatus(OrderStatus status);
    
    /**
     * Find orders by stock symbol
     */
    List<Order> findByStockSymbol(String stockSymbol);
    
    /**
     * Find orders by user ID and status
     */
    List<Order> findByUserIdAndStatus(String userId, OrderStatus status);
    
    /**
     * Find orders by user ID and order type
     */
    List<Order> findByUserIdAndOrderType(String userId, OrderType orderType);
    
    /**
     * Custom query to find pending orders for a specific stock
     */
    @Query("SELECT o FROM Order o WHERE o.stockSymbol = :stockSymbol AND o.status = 'PENDING' ORDER BY o.createdAt ASC")
    List<Order> findPendingOrdersByStock(@Param("stockSymbol") String stockSymbol);
    
    /**
     * Count orders by user ID and status
     */
    long countByUserIdAndStatus(String userId, OrderStatus status);
    
    /**
     * Count orders by user ID
     */
    long countByUserId(String userId);
    
    /**
     * Find orders created after a specific timestamp
     */
    List<Order> findByCreatedAtAfter(java.time.LocalDateTime timestamp);
}
