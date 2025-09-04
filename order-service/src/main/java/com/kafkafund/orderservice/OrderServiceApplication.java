package com.kafkafund.orderservice;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Order Service - Main Application Class
 * 
 * This service demonstrates Kafka Producer concepts:
 * - Publishing events to Kafka topics
 * - Event-driven architecture
 * - Asynchronous communication with other services
 */
@SpringBootApplication
public class OrderServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(OrderServiceApplication.class, args);
        System.out.println("🚀 Order Service started successfully!");
        System.out.println("📊 Kafka Producer ready to publish events");
        System.out.println("🌐 Service available at: http://localhost:8081");
    }
}
