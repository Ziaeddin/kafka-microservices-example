package com.kafkafund.portfolioservice;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Portfolio Service - Main Application Class
 * 
 * This service demonstrates Kafka Consumer concepts:
 * - Consuming events from Kafka topics
 * - Event-driven portfolio updates
 * - Asynchronous processing of order events
 */
@SpringBootApplication
public class PortfolioServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(PortfolioServiceApplication.class, args);
        System.out.println("🚀 Portfolio Service started successfully!");
        System.out.println("📊 Kafka Consumer ready to process events");
        System.out.println("🌐 Service available at: http://localhost:8082");
    }
}
