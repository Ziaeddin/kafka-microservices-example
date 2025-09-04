package com.kafkafund.orderservice.dto;

import com.kafkafund.orderservice.model.OrderType;
import jakarta.validation.constraints.*;
import java.math.BigDecimal;

/**
 * CreateOrderRequest DTO - Used for API input validation
 * 
 * Key Learning: DTOs separate API contracts from internal models.
 * They provide validation and can evolve independently of entities.
 */
public class CreateOrderRequest {
    
    @NotBlank(message = "User ID is required")
    private String userId;
    
    @NotBlank(message = "Stock symbol is required")
    @Pattern(regexp = "^[A-Z]{1,5}$", message = "Stock symbol must be 1-5 uppercase letters")
    private String stockSymbol;
    
    @NotNull(message = "Order type is required")
    private OrderType orderType;
    
    @NotNull(message = "Quantity is required")
    @Min(value = 1, message = "Quantity must be at least 1")
    @Max(value = 1000000, message = "Quantity cannot exceed 1,000,000")
    private Integer quantity;
    
    @NotNull(message = "Price is required")
    @DecimalMin(value = "0.01", message = "Price must be greater than 0")
    @DecimalMax(value = "1000000.00", message = "Price cannot exceed 1,000,000")
    private BigDecimal price;
    
    // Default constructor
    public CreateOrderRequest() {}
    
    // Constructor with all fields
    public CreateOrderRequest(String userId, String stockSymbol, OrderType orderType, 
                            Integer quantity, BigDecimal price) {
        this.userId = userId;
        this.stockSymbol = stockSymbol;
        this.orderType = orderType;
        this.quantity = quantity;
        this.price = price;
    }
    
    // Getters and Setters
    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }
    
    public String getStockSymbol() { return stockSymbol; }
    public void setStockSymbol(String stockSymbol) { this.stockSymbol = stockSymbol; }
    
    public OrderType getOrderType() { return orderType; }
    public void setOrderType(OrderType orderType) { this.orderType = orderType; }
    
    public Integer getQuantity() { return quantity; }
    public void setQuantity(Integer quantity) { this.quantity = quantity; }
    
    public BigDecimal getPrice() { return price; }
    public void setPrice(BigDecimal price) { this.price = price; }
    
    @Override
    public String toString() {
        return "CreateOrderRequest{" +
                "userId='" + userId + '\'' +
                ", stockSymbol='" + stockSymbol + '\'' +
                ", orderType=" + orderType +
                ", quantity=" + quantity +
                ", price=" + price +
                '}';
    }
}
