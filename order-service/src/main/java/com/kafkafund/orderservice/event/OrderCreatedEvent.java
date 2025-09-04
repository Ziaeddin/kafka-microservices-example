package com.kafkafund.orderservice.event;

import com.kafkafund.orderservice.model.Order;

/**
 * OrderCreatedEvent - Published when a new order is created
 * 
 * Key Learning: Specific event types allow consumers to handle
 * different scenarios appropriately. This event will be consumed
 * by the Portfolio Service to update user positions.
 */
public class OrderCreatedEvent extends OrderEvent {
    
    public OrderCreatedEvent(Order order) {
        super(order, "ORDER_CREATED");
    }
}
