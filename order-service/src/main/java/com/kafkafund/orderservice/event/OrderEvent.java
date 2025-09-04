package com.kafkafund.orderservice.event;

import com.kafkafund.orderservice.model.Order;
import com.kafkafund.orderservice.model.OrderStatus;
import com.kafkafund.orderservice.model.OrderType;
import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * OrderEvent - Base class for all Kafka events related to orders
 * 
 * Key Learning: Events represent state changes and are the core
 * of event-driven architecture. They enable loose coupling between services.
 */
public abstract class OrderEvent {
    
    private final Long orderId;
    private final String userId;
    private final String stockSymbol;
    private final OrderType orderType;
    private final Integer quantity;
    private final BigDecimal price;
    private final OrderStatus status;
    private final LocalDateTime timestamp;
    private final String eventType;
    
    protected OrderEvent(Order order, String eventType) {
        this.orderId = order.getId();
        this.userId = order.getUserId();
        this.stockSymbol = order.getStockSymbol();
        this.orderType = order.getOrderType();
        this.quantity = order.getQuantity();
        this.price = order.getPrice();
        this.status = order.getStatus();
        this.timestamp = LocalDateTime.now();
        this.eventType = eventType;
    }
    
    // Getters
    public Long getOrderId() { return orderId; }
    public String getUserId() { return userId; }
    public String getStockSymbol() { return stockSymbol; }
    public OrderType getOrderType() { return orderType; }
    public Integer getQuantity() { return quantity; }
    public BigDecimal getPrice() { return price; }
    public OrderStatus getStatus() { return status; }
    public LocalDateTime getTimestamp() { return timestamp; }
    public String getEventType() { return eventType; }
    
    @Override
    public String toString() {
        return "OrderEvent{" +
                "orderId=" + orderId +
                ", userId='" + userId + '\'' +
                ", stockSymbol='" + stockSymbol + '\'' +
                ", orderType=" + orderType +
                ", quantity=" + quantity +
                ", price=" + price +
                ", status=" + status +
                ", timestamp=" + timestamp +
                ", eventType='" + eventType + '\'' +
                '}';
    }
}
