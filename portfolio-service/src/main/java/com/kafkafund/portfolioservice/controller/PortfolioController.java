package com.kafkafund.portfolioservice.controller;

import com.kafkafund.portfolioservice.model.Portfolio;
import com.kafkafund.portfolioservice.model.PortfolioRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

/**
 * PortfolioController - REST API endpoints for portfolio management
 * 
 * Key Learning: This controller demonstrates:
 * - Query-side of CQRS pattern
 * - Read-optimized API design
 * - Portfolio aggregation views
 */
@RestController
@RequestMapping("/api/portfolios")
@CrossOrigin(origins = "*")
public class PortfolioController {
    
    private static final Logger logger = LoggerFactory.getLogger(PortfolioController.class);
    
    private final PortfolioRepository portfolioRepository;
    
    public PortfolioController(PortfolioRepository portfolioRepository) {
        this.portfolioRepository = portfolioRepository;
    }
    
    /**
     * Get portfolios for a specific user
     * GET /api/portfolios/user/{userId}
     */
    @GetMapping("/user/{userId}")
    public ResponseEntity<List<Portfolio>> getPortfoliosByUserId(@PathVariable String userId) {
        logger.info("Received request to get portfolios for user: {}", userId);
        
        List<Portfolio> portfolios = portfolioRepository.findByUserId(userId);
        return ResponseEntity.ok(portfolios);
    }
    
    /**
     * Get all portfolios for a specific stock symbol
     * GET /api/portfolios/stock/{stockSymbol}
     */
    @GetMapping("/stock/{stockSymbol}")
    public ResponseEntity<List<Portfolio>> getPortfoliosByStock(@PathVariable String stockSymbol) {
        logger.info("Received request to get portfolios for stock: {}", stockSymbol);
        
        List<Portfolio> portfolios = portfolioRepository.findByStockSymbol(stockSymbol);
        return ResponseEntity.ok(portfolios);
    }
    
    /**
     * Get portfolios with quantity greater than specified amount
     * GET /api/portfolios/quantity/{minQuantity}
     */
    @GetMapping("/quantity/{minQuantity}")
    public ResponseEntity<List<Portfolio>> getPortfoliosByMinQuantity(@PathVariable Integer minQuantity) {
        logger.info("Received request to get portfolios with quantity > {}", minQuantity);
        
        List<Portfolio> portfolios = portfolioRepository.findByQuantityGreaterThan(minQuantity);
        return ResponseEntity.ok(portfolios);
    }
    
    /**
     * Get portfolios with total value above threshold
     * GET /api/portfolios/value/{minValue}
     */
    @GetMapping("/value/{minValue}")
    public ResponseEntity<List<Portfolio>> getPortfoliosAboveValue(@PathVariable String minValue) {
        logger.info("Received request to get portfolios with value > {}", minValue);
        
        try {
            java.math.BigDecimal threshold = new java.math.BigDecimal(minValue);
            List<Portfolio> portfolios = portfolioRepository.findPortfoliosAboveValue(threshold);
            return ResponseEntity.ok(portfolios);
        } catch (NumberFormatException e) {
            logger.error("Invalid value format: {}", minValue);
            return ResponseEntity.badRequest().build();
        }
    }
    
    /**
     * Get all portfolios (for testing/admin purposes)
     * GET /api/portfolios
     */
    @GetMapping
    public ResponseEntity<List<Portfolio>> getAllPortfolios() {
        logger.info("Received request to get all portfolios");
        
        List<Portfolio> portfolios = portfolioRepository.findAll();
        return ResponseEntity.ok(portfolios);
    }
    
    /**
     * Health check endpoint
     * GET /api/portfolios/health
     */
    @GetMapping("/health")
    public ResponseEntity<String> health() {
        return ResponseEntity.ok("Portfolio Service is running!");
    }
    
    /**
     * Get portfolio statistics for a user
     * GET /api/portfolios/user/{userId}/stats
     */
    @GetMapping("/user/{userId}/stats")
    public ResponseEntity<PortfolioStats> getPortfolioStats(@PathVariable String userId) {
        logger.info("Received request to get portfolio stats for user: {}", userId);
        
        List<Portfolio> portfolios = portfolioRepository.findByUserId(userId);
        
        long totalPositions = portfolios.size();
        int totalShares = portfolios.stream().mapToInt(Portfolio::getQuantity).sum();
        java.math.BigDecimal totalValue = portfolios.stream()
                .map(Portfolio::getTotalValue)
                .reduce(java.math.BigDecimal.ZERO, java.math.BigDecimal::add);
        
        PortfolioStats stats = new PortfolioStats(totalPositions, totalShares, totalValue);
        return ResponseEntity.ok(stats);
    }
    
    /**
     * Portfolio statistics DTO
     */
    public static class PortfolioStats {
        private final long totalPositions;
        private final int totalShares;
        private final java.math.BigDecimal totalValue;
        
        public PortfolioStats(long totalPositions, int totalShares, java.math.BigDecimal totalValue) {
            this.totalPositions = totalPositions;
            this.totalShares = totalShares;
            this.totalValue = totalValue;
        }
        
        public long getTotalPositions() { return totalPositions; }
        public int getTotalShares() { return totalShares; }
        public java.math.BigDecimal getTotalValue() { return totalValue; }
    }
}
