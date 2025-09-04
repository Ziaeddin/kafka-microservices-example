package com.kafkafund.orderservice.model;

/**
 * OrderType Enum - Defines the types of stock orders
 * 
 * Key Learning: Enums are commonly used in domain models
 * to represent fixed sets of values.
 */
public enum OrderType {
    BUY("Buy order to purchase stocks"),
    SELL("Sell order to sell stocks");
    
    private final String description;
    
    OrderType(String description) {
        this.description = description;
    }
    
    public String getDescription() {
        return description;
    }
}
