package com.kafkafund.orderservice.service;

import com.kafkafund.orderservice.event.OrderCreatedEvent;
import com.kafkafund.orderservice.event.OrderEvent;
import com.kafkafund.orderservice.event.OrderExecutedEvent;
import com.kafkafund.orderservice.model.Order;
import com.kafkafund.orderservice.model.OrderStatus;
import com.kafkafund.orderservice.model.OrderType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

/**
 * Unit tests for KafkaProducerService
 * 
 * Key Learning: How to test Kafka producers without actual Kafka infrastructure
 * - Mock KafkaTemplate to verify message publishing
 * - Test event creation and serialization
 * - Verify topic routing and key selection
 */
@ExtendWith(MockitoExtension.class)
class KafkaProducerServiceTest {

    @Mock
    private KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Mock
    private SendResult<String, OrderEvent> sendResult;

    private KafkaProducerService kafkaProducerService;

    private Order testOrder;

    @BeforeEach
    void setUp() {
        kafkaProducerService = new KafkaProducerService(kafkaTemplate);
        
        // Set topic names using reflection (simulating @Value injection)
        ReflectionTestUtils.setField(kafkaProducerService, "orderCreatedTopic", "order-created");
        ReflectionTestUtils.setField(kafkaProducerService, "orderExecutedTopic", "order-executed");
        ReflectionTestUtils.setField(kafkaProducerService, "orderCancelledTopic", "order-cancelled");
        
        // Create test order
        testOrder = new Order("user123", "AAPL", OrderType.BUY, 100, new BigDecimal("150.50"));
        testOrder.setId(1L);
    }

    @Test
    void shouldPublishOrderCreatedEvent() {
        // Given
        CompletableFuture<SendResult<String, OrderEvent>> future = new CompletableFuture<>();
        future.complete(sendResult);
        when(kafkaTemplate.send(any(String.class), any(String.class), any(OrderEvent.class)))
                .thenReturn(future);

        // When
        kafkaProducerService.publishOrderCreated(testOrder);

        // Then
        ArgumentCaptor<String> topicCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> keyCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<OrderEvent> eventCaptor = ArgumentCaptor.forClass(OrderEvent.class);

        verify(kafkaTemplate).send(topicCaptor.capture(), keyCaptor.capture(), eventCaptor.capture());

        // Verify topic
        assertThat(topicCaptor.getValue()).isEqualTo("order-created");
        
        // Verify key (should be order ID)
        assertThat(keyCaptor.getValue()).isEqualTo("1");
        
        // Verify event
        OrderEvent capturedEvent = eventCaptor.getValue();
        assertThat(capturedEvent).isInstanceOf(OrderCreatedEvent.class);
        assertThat(capturedEvent.getOrderId()).isEqualTo(1L);
        assertThat(capturedEvent.getUserId()).isEqualTo("user123");
        assertThat(capturedEvent.getStockSymbol()).isEqualTo("AAPL");
        assertThat(capturedEvent.getOrderType()).isEqualTo(OrderType.BUY);
        assertThat(capturedEvent.getQuantity()).isEqualTo(100);
        assertThat(capturedEvent.getPrice()).isEqualTo(new BigDecimal("150.50"));
        assertThat(capturedEvent.getEventType()).isEqualTo("ORDER_CREATED");
    }

    @Test
    void shouldPublishOrderExecutedEvent() {
        // Given
        testOrder.setStatus(OrderStatus.EXECUTED);
        CompletableFuture<SendResult<String, OrderEvent>> future = new CompletableFuture<>();
        future.complete(sendResult);
        when(kafkaTemplate.send(any(String.class), any(String.class), any(OrderEvent.class)))
                .thenReturn(future);

        // When
        kafkaProducerService.publishOrderExecuted(testOrder);

        // Then
        ArgumentCaptor<String> topicCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> keyCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<OrderEvent> eventCaptor = ArgumentCaptor.forClass(OrderEvent.class);

        verify(kafkaTemplate).send(topicCaptor.capture(), keyCaptor.capture(), eventCaptor.capture());

        // Verify topic routing
        assertThat(topicCaptor.getValue()).isEqualTo("order-executed");
        
        // Verify event type
        OrderEvent capturedEvent = eventCaptor.getValue();
        assertThat(capturedEvent).isInstanceOf(OrderExecutedEvent.class);
        assertThat(capturedEvent.getEventType()).isEqualTo("ORDER_EXECUTED");
        assertThat(capturedEvent.getStatus()).isEqualTo(OrderStatus.EXECUTED);
    }

    @Test
    void shouldUseOrderIdAsPartitionKey() {
        // Given
        CompletableFuture<SendResult<String, OrderEvent>> future = new CompletableFuture<>();
        future.complete(sendResult);
        when(kafkaTemplate.send(any(String.class), any(String.class), any(OrderEvent.class)))
                .thenReturn(future);

        // When
        kafkaProducerService.publishOrderCreated(testOrder);

        // Then
        ArgumentCaptor<String> keyCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate).send(any(String.class), keyCaptor.capture(), any(OrderEvent.class));
        
        // Key Learning: Using order ID as partition key ensures all events 
        // for the same order go to the same partition, maintaining order
        assertThat(keyCaptor.getValue()).isEqualTo(testOrder.getId().toString());
    }

    @Test
    void shouldHandleKafkaPublishingFailureGracefully() {
        // Given
        CompletableFuture<SendResult<String, OrderEvent>> future = new CompletableFuture<>();
        future.completeExceptionally(new RuntimeException("Kafka connection failed"));
        when(kafkaTemplate.send(any(String.class), any(String.class), any(OrderEvent.class)))
                .thenReturn(future);

        // When & Then - Should not throw exception
        kafkaProducerService.publishOrderCreated(testOrder);
        
        // Verify that send was attempted
        verify(kafkaTemplate).send(any(String.class), any(String.class), any(OrderEvent.class));
        
        // Key Learning: Producer should handle failures gracefully
        // In production, implement retry logic, dead letter queues, etc.
    }

    @Test
    void shouldCreateEventWithCorrectTimestamp() {
        // Given
        CompletableFuture<SendResult<String, OrderEvent>> future = new CompletableFuture<>();
        future.complete(sendResult);
        when(kafkaTemplate.send(any(String.class), any(String.class), any(OrderEvent.class)))
                .thenReturn(future);

        // When
        kafkaProducerService.publishOrderCreated(testOrder);

        // Then
        ArgumentCaptor<OrderEvent> eventCaptor = ArgumentCaptor.forClass(OrderEvent.class);
        verify(kafkaTemplate).send(any(String.class), any(String.class), eventCaptor.capture());
        
        OrderEvent capturedEvent = eventCaptor.getValue();
        assertThat(capturedEvent.getTimestamp()).isNotNull();
        
        // Key Learning: Events should include timestamps for audit trails
        // and event ordering across distributed systems
    }

    @Test
    void shouldIncludeAllRequiredEventData() {
        // Given
        CompletableFuture<SendResult<String, OrderEvent>> future = new CompletableFuture<>();
        future.complete(sendResult);
        when(kafkaTemplate.send(any(String.class), any(String.class), any(OrderEvent.class)))
                .thenReturn(future);

        // When
        kafkaProducerService.publishOrderCreated(testOrder);

        // Then
        ArgumentCaptor<OrderEvent> eventCaptor = ArgumentCaptor.forClass(OrderEvent.class);
        verify(kafkaTemplate).send(any(String.class), any(String.class), eventCaptor.capture());
        
        OrderEvent event = eventCaptor.getValue();
        
        // Verify all required fields are present
        assertThat(event.getOrderId()).isNotNull();
        assertThat(event.getUserId()).isNotBlank();
        assertThat(event.getStockSymbol()).isNotBlank();
        assertThat(event.getOrderType()).isNotNull();
        assertThat(event.getQuantity()).isPositive();
        assertThat(event.getPrice()).isPositive();
        assertThat(event.getStatus()).isNotNull();
        assertThat(event.getTimestamp()).isNotNull();
        assertThat(event.getEventType()).isNotBlank();
        
        // Key Learning: Events must be self-contained with all necessary
        // information for downstream consumers
    }
}
