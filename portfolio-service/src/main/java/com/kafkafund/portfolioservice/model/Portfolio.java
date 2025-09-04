package com.kafkafund.portfolioservice.model;

import jakarta.persistence.*;
import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * Portfolio Entity - Represents a user's stock portfolio
 * 
 * Key Learning: This entity will be updated based on Kafka events
 * from the Order Service, demonstrating event sourcing patterns.
 */
@Entity
@Table(name = "portfolios")
public class Portfolio {
    
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    
    @Column(name = "user_id", nullable = false, unique = true)
    private String userId;
    
    @Column(name = "stock_symbol", nullable = false)
    private String stockSymbol;
    
    @Column(name = "quantity", nullable = false)
    private Integer quantity;
    
    @Column(name = "average_price", nullable = false, precision = 10, scale = 2)
    private BigDecimal averagePrice;
    
    @Column(name = "total_value", nullable = false, precision = 10, scale = 2)
    private BigDecimal totalValue;
    
    @Column(name = "created_at", nullable = false)
    private LocalDateTime createdAt;
    
    @Column(name = "updated_at")
    private LocalDateTime updatedAt;
    
    // Constructors
    public Portfolio() {
        this.createdAt = LocalDateTime.now();
        this.updatedAt = LocalDateTime.now();
    }
    
    public Portfolio(String userId, String stockSymbol, Integer quantity, BigDecimal averagePrice) {
        this();
        this.userId = userId;
        this.stockSymbol = stockSymbol;
        this.quantity = quantity;
        this.averagePrice = averagePrice;
        this.totalValue = averagePrice.multiply(BigDecimal.valueOf(quantity));
    }
    
    // Pre-persist hook to set timestamps
    @PrePersist
    protected void onCreate() {
        createdAt = LocalDateTime.now();
        updatedAt = LocalDateTime.now();
    }
    
    @PreUpdate
    protected void onUpdate() {
        updatedAt = LocalDateTime.now();
    }
    
    // Business methods
    public void addShares(Integer additionalQuantity, BigDecimal price) {
        if (additionalQuantity <= 0) {
            throw new IllegalArgumentException("Additional quantity must be positive");
        }
        
        BigDecimal currentTotal = this.averagePrice.multiply(BigDecimal.valueOf(this.quantity));
        BigDecimal additionalTotal = price.multiply(BigDecimal.valueOf(additionalQuantity));
        
        this.quantity += additionalQuantity;
        this.averagePrice = currentTotal.add(additionalTotal)
                .divide(BigDecimal.valueOf(this.quantity), 2, BigDecimal.ROUND_HALF_UP);
        this.totalValue = this.averagePrice.multiply(BigDecimal.valueOf(this.quantity));
    }
    
    public void removeShares(Integer quantityToRemove) {
        if (quantityToRemove <= 0) {
            throw new IllegalArgumentException("Quantity to remove must be positive");
        }
        if (quantityToRemove > this.quantity) {
            throw new IllegalArgumentException("Cannot remove more shares than owned");
        }
        
        this.quantity -= quantityToRemove;
        if (this.quantity == 0) {
            this.averagePrice = BigDecimal.ZERO;
            this.totalValue = BigDecimal.ZERO;
        } else {
            this.totalValue = this.averagePrice.multiply(BigDecimal.valueOf(this.quantity));
        }
    }
    
    // Getters and Setters
    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    
    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }
    
    public String getStockSymbol() { return stockSymbol; }
    public void setStockSymbol(String stockSymbol) { this.stockSymbol = stockSymbol; }
    
    public Integer getQuantity() { return quantity; }
    public void setQuantity(Integer quantity) { this.quantity = quantity; }
    
    public BigDecimal getAveragePrice() { return averagePrice; }
    public void setAveragePrice(BigDecimal averagePrice) { this.averagePrice = averagePrice; }
    
    public BigDecimal getTotalValue() { return totalValue; }
    public void setTotalValue(BigDecimal totalValue) { this.totalValue = totalValue; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
    
    @Override
    public String toString() {
        return "Portfolio{" +
                "id=" + id +
                ", userId='" + userId + '\'' +
                ", stockSymbol='" + stockSymbol + '\'' +
                ", quantity=" + quantity +
                ", averagePrice=" + averagePrice +
                ", totalValue=" + totalValue +
                ", createdAt=" + createdAt +
                '}';
    }
}
