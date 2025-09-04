package com.kafkafund.orderservice.controller;

import com.kafkafund.orderservice.dto.CreateOrderRequest;
import com.kafkafund.orderservice.model.Order;
import com.kafkafund.orderservice.model.OrderStatus;
import com.kafkafund.orderservice.service.OrderService;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Optional;

/**
 * OrderController - REST API endpoints for order management
 * 
 * Key Learning: This controller demonstrates:
 * - RESTful API design
 * - Input validation
 * - Proper HTTP status codes
 * - Error handling
 * - API documentation through clear method names
 */
@RestController
@RequestMapping("/api/orders")
@CrossOrigin(origins = "*")
public class OrderController {
    
    private static final Logger logger = LoggerFactory.getLogger(OrderController.class);
    
    private final OrderService orderService;
    
    public OrderController(OrderService orderService) {
        this.orderService = orderService;
    }
    
    /**
     * Create a new order
     * POST /api/orders
     */
    @PostMapping
    public ResponseEntity<Order> createOrder(@Valid @RequestBody CreateOrderRequest request) {
        logger.info("Received request to create order: {}", request);
        
        try {
            Order createdOrder = orderService.createOrder(request);
            logger.info("Order created successfully with ID: {}", createdOrder.getId());
            
            return ResponseEntity.status(HttpStatus.CREATED).body(createdOrder);
        } catch (Exception e) {
            logger.error("Failed to create order: {}", e.getMessage());
            throw e; // Let global exception handler deal with it
        }
    }
    
    /**
     * Get order by ID
     * GET /api/orders/{id}
     */
    @GetMapping("/{id}")
    public ResponseEntity<Order> getOrderById(@PathVariable Long id) {
        logger.info("Received request to get order: {}", id);
        
        Optional<Order> order = orderService.getOrderById(id);
        if (order.isPresent()) {
            return ResponseEntity.ok(order.get());
        } else {
            return ResponseEntity.notFound().build();
        }
    }
    
    /**
     * Get all orders for a user
     * GET /api/orders/user/{userId}
     */
    @GetMapping("/user/{userId}")
    public ResponseEntity<List<Order>> getOrdersByUserId(@PathVariable String userId) {
        logger.info("Received request to get orders for user: {}", userId);
        
        List<Order> orders = orderService.getOrdersByUserId(userId);
        return ResponseEntity.ok(orders);
    }
    
    /**
     * Get orders by status
     * GET /api/orders/status/{status}
     */
    @GetMapping("/status/{status}")
    public ResponseEntity<List<Order>> getOrdersByStatus(@PathVariable OrderStatus status) {
        logger.info("Received request to get orders with status: {}", status);
        
        List<Order> orders = orderService.getOrdersByStatus(status);
        return ResponseEntity.ok(orders);
    }
    
    /**
     * Get pending orders for a specific stock
     * GET /api/orders/stock/{stockSymbol}/pending
     */
    @GetMapping("/stock/{stockSymbol}/pending")
    public ResponseEntity<List<Order>> getPendingOrdersByStock(@PathVariable String stockSymbol) {
        logger.info("Received request to get pending orders for stock: {}", stockSymbol);
        
        List<Order> orders = orderService.getPendingOrdersByStock(stockSymbol);
        return ResponseEntity.ok(orders);
    }
    
    /**
     * Execute an order
     * PUT /api/orders/{id}/execute
     */
    @PutMapping("/{id}/execute")
    public ResponseEntity<Order> executeOrder(@PathVariable Long id) {
        logger.info("Received request to execute order: {}", id);
        
        try {
            Order executedOrder = orderService.executeOrder(id);
            logger.info("Order executed successfully: {}", id);
            
            return ResponseEntity.ok(executedOrder);
        } catch (IllegalArgumentException e) {
            logger.warn("Order not found: {}", id);
            return ResponseEntity.notFound().build();
        } catch (IllegalStateException e) {
            logger.warn("Order cannot be executed: {}", e.getMessage());
            return ResponseEntity.badRequest().build();
        }
    }
    
    /**
     * Cancel an order
     * PUT /api/orders/{id}/cancel
     */
    @PutMapping("/{id}/cancel")
    public ResponseEntity<Order> cancelOrder(@PathVariable Long id) {
        logger.info("Received request to cancel order: {}", id);
        
        try {
            Order cancelledOrder = orderService.cancelOrder(id);
            logger.info("Order cancelled successfully: {}", id);
            
            return ResponseEntity.ok(cancelledOrder);
        } catch (IllegalArgumentException e) {
            logger.warn("Order not found: {}", id);
            return ResponseEntity.notFound().build();
        } catch (IllegalStateException e) {
            logger.warn("Order cannot be cancelled: {}", e.getMessage());
            return ResponseEntity.badRequest().build();
        }
    }
    
    /**
     * Get order statistics for a user
     * GET /api/orders/user/{userId}/statistics
     */
    @GetMapping("/user/{userId}/statistics")
    public ResponseEntity<OrderService.OrderStatistics> getOrderStatistics(@PathVariable String userId) {
        logger.info("Received request to get order statistics for user: {}", userId);
        
        OrderService.OrderStatistics statistics = orderService.getOrderStatistics(userId);
        return ResponseEntity.ok(statistics);
    }
    
    /**
     * Health check endpoint
     * GET /api/orders/health
     */
    @GetMapping("/health")
    public ResponseEntity<String> health() {
        return ResponseEntity.ok("Order Service is running!");
    }
}
