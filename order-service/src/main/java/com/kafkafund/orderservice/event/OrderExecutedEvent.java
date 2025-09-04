package com.kafkafund.orderservice.event;

import com.kafkafund.orderservice.model.Order;

/**
 * OrderExecutedEvent - Published when an order is executed
 * 
 * Key Learning: This event represents a state transition from
 * PENDING to EXECUTED. It will trigger portfolio updates and
 * notification sending.
 */
public class OrderExecutedEvent extends OrderEvent {
    
    public OrderExecutedEvent(Order order) {
        super(order, "ORDER_EXECUTED");
    }
}
