package com.kafkafund.portfolioservice.model;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

/**
 * PortfolioRepository - Data access layer for Portfolio entities
 * 
 * Key Learning: This repository provides methods to query and update
 * portfolio data based on Kafka events.
 */
@Repository
public interface PortfolioRepository extends JpaRepository<Portfolio, Long> {
    
    /**
     * Find portfolio by user ID and stock symbol
     */
    Optional<Portfolio> findByUserIdAndStockSymbol(String userId, String stockSymbol);
    
    /**
     * Find all portfolios for a user
     */
    List<Portfolio> findByUserId(String userId);
    
    /**
     * Find portfolios by stock symbol
     */
    List<Portfolio> findByStockSymbol(String stockSymbol);
    
    /**
     * Find portfolios with quantity greater than zero
     */
    List<Portfolio> findByQuantityGreaterThan(Integer quantity);
    
    /**
     * Custom query to find portfolios with total value above threshold
     */
    @Query("SELECT p FROM Portfolio p WHERE p.totalValue > :minValue ORDER BY p.totalValue DESC")
    List<Portfolio> findPortfoliosAboveValue(@Param("minValue") java.math.BigDecimal minValue);
    
    /**
     * Count portfolios by user ID
     */
    long countByUserId(String userId);
    
    /**
     * Find portfolios created after a specific timestamp
     */
    List<Portfolio> findByCreatedAtAfter(java.time.LocalDateTime timestamp);
}
