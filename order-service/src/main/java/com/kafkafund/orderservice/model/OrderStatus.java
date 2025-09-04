package com.kafkafund.orderservice.model;

/**
 * OrderStatus Enum - Defines the possible states of an order
 * 
 * Key Learning: Status enums are crucial for state machines
 * and event-driven systems. Each status change can trigger
 * different Kafka events.
 */
public enum OrderStatus {
    PENDING("Order is pending execution"),
    EXECUTED("Order has been executed"),
    CANCELLED("Order has been cancelled"),
    REJECTED("Order was rejected"),
    PARTIALLY_FILLED("Order was partially filled");
    
    private final String description;
    
    OrderStatus(String description) {
        this.description = description;
    }
    
    public String getDescription() {
        return description;
    }
}
