package com.kafkafund.orderservice.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkafund.orderservice.dto.CreateOrderRequest;
import com.kafkafund.orderservice.event.OrderEvent;
import com.kafkafund.orderservice.model.Order;
import com.kafkafund.orderservice.model.OrderStatus;
import com.kafkafund.orderservice.model.OrderType;
import com.kafkafund.orderservice.repository.OrderRepository;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests using Testcontainers
 * 
 * Key Learning: Integration tests with real infrastructure components
 * - Testcontainers provides lightweight, throwaway instances
 * - Tests real Kafka and PostgreSQL interactions
 * - Validates end-to-end event flow
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class OrderServiceIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>(DockerImageName.parse("postgres:15"))
            .withDatabaseName("testdb")
            .withUsername("testuser")
            .withPassword("testpass");

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.4.0"));

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        // Configure database connection
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        
        // Configure Kafka connection
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @LocalServerPort
    private int port;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void shouldCreateOrderAndPublishEvent() throws Exception {
        // Given
        CreateOrderRequest request = new CreateOrderRequest(
                "integration-user",
                "AAPL",
                OrderType.BUY,
                100,
                new BigDecimal("150.50")
        );

        // Create Kafka consumer to verify events
        Consumer<String, OrderEvent> consumer = createKafkaConsumer();
        consumer.subscribe(Collections.singletonList("order-created"));

        // When
        ResponseEntity<Order> response = restTemplate.postForEntity(
                "http://localhost:" + port + "/api/orders",
                request,
                Order.class
        );

        // Then
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getBody()).isNotNull();
        
        Order createdOrder = response.getBody();
        assertThat(createdOrder.getId()).isNotNull();
        assertThat(createdOrder.getUserId()).isEqualTo("integration-user");
        assertThat(createdOrder.getStockSymbol()).isEqualTo("AAPL");
        assertThat(createdOrder.getOrderType()).isEqualTo(OrderType.BUY);
        assertThat(createdOrder.getQuantity()).isEqualTo(100);
        assertThat(createdOrder.getPrice()).isEqualTo(new BigDecimal("150.50"));
        assertThat(createdOrder.getStatus()).isEqualTo(OrderStatus.PENDING);

        // Verify order persisted in database
        Optional<Order> persistedOrder = orderRepository.findById(createdOrder.getId());
        assertThat(persistedOrder).isPresent();
        assertThat(persistedOrder.get().getUserId()).isEqualTo("integration-user");

        // Verify Kafka event published
        ConsumerRecords<String, OrderEvent> records = consumer.poll(Duration.ofSeconds(10));
        assertThat(records).isNotEmpty();
        
        ConsumerRecord<String, OrderEvent> record = records.iterator().next();
        assertThat(record.topic()).isEqualTo("order-created");
        assertThat(record.key()).isEqualTo(createdOrder.getId().toString());
        
        OrderEvent event = record.value();
        assertThat(event.getOrderId()).isEqualTo(createdOrder.getId());
        assertThat(event.getUserId()).isEqualTo("integration-user");
        assertThat(event.getStockSymbol()).isEqualTo("AAPL");
        assertThat(event.getEventType()).isEqualTo("ORDER_CREATED");

        consumer.close();
    }

    @Test
    void shouldExecuteOrderAndPublishExecutionEvent() throws Exception {
        // Given - Create an order first
        CreateOrderRequest request = new CreateOrderRequest(
                "execution-user",
                "TSLA",
                OrderType.BUY,
                50,
                new BigDecimal("245.75")
        );

        ResponseEntity<Order> createResponse = restTemplate.postForEntity(
                "http://localhost:" + port + "/api/orders",
                request,
                Order.class
        );
        
        Long orderId = createResponse.getBody().getId();

        // Create Kafka consumer for execution events
        Consumer<String, OrderEvent> consumer = createKafkaConsumer();
        consumer.subscribe(Collections.singletonList("order-executed"));

        // When - Execute the order
        ResponseEntity<Order> executeResponse = restTemplate.exchange(
                "http://localhost:" + port + "/api/orders/" + orderId + "/execute",
                org.springframework.http.HttpMethod.PUT,
                null,
                Order.class
        );

        // Then
        assertThat(executeResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        Order executedOrder = executeResponse.getBody();
        assertThat(executedOrder.getStatus()).isEqualTo(OrderStatus.EXECUTED);
        assertThat(executedOrder.getExecutedAt()).isNotNull();

        // Verify database update
        Optional<Order> updatedOrder = orderRepository.findById(orderId);
        assertThat(updatedOrder).isPresent();
        assertThat(updatedOrder.get().getStatus()).isEqualTo(OrderStatus.EXECUTED);

        // Verify execution event published
        ConsumerRecords<String, OrderEvent> records = consumer.poll(Duration.ofSeconds(10));
        assertThat(records).isNotEmpty();
        
        ConsumerRecord<String, OrderEvent> record = records.iterator().next();
        assertThat(record.topic()).isEqualTo("order-executed");
        assertThat(record.key()).isEqualTo(orderId.toString());
        
        OrderEvent event = record.value();
        assertThat(event.getOrderId()).isEqualTo(orderId);
        assertThat(event.getEventType()).isEqualTo("ORDER_EXECUTED");
        assertThat(event.getStatus()).isEqualTo(OrderStatus.EXECUTED);

        consumer.close();
    }

    @Test
    void shouldHandleInvalidOrderCreation() {
        // Given - Invalid request (negative quantity)
        CreateOrderRequest invalidRequest = new CreateOrderRequest(
                "test-user",
                "AAPL",
                OrderType.BUY,
                -10,  // Invalid negative quantity
                new BigDecimal("150.00")
        );

        // When
        ResponseEntity<String> response = restTemplate.postForEntity(
                "http://localhost:" + port + "/api/orders",
                invalidRequest,
                String.class
        );

        // Then
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        
        // Verify no order created in database
        assertThat(orderRepository.count()).isEqualTo(0);
        
        // Key Learning: Validation prevents invalid data from entering the system
        // and corrupting the event stream
    }

    @Test
    void shouldReturnOrdersByUserId() {
        // Given - Create multiple orders for a user
        String userId = "multi-order-user";
        
        CreateOrderRequest request1 = new CreateOrderRequest(userId, "AAPL", OrderType.BUY, 100, new BigDecimal("150.00"));
        CreateOrderRequest request2 = new CreateOrderRequest(userId, "TSLA", OrderType.SELL, 50, new BigDecimal("250.00"));
        
        restTemplate.postForEntity("http://localhost:" + port + "/api/orders", request1, Order.class);
        restTemplate.postForEntity("http://localhost:" + port + "/api/orders", request2, Order.class);

        // When
        ResponseEntity<Order[]> response = restTemplate.getForEntity(
                "http://localhost:" + port + "/api/orders/user/" + userId,
                Order[].class
        );

        // Then
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).hasSize(2);
        
        Order[] orders = response.getBody();
        assertThat(orders[0].getUserId()).isEqualTo(userId);
        assertThat(orders[1].getUserId()).isEqualTo(userId);
    }

    private Consumer<String, OrderEvent> createKafkaConsumer() {
        Map<String, Object> consumerProps = new HashMap<>();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "test-group-" + System.currentTimeMillis());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        consumerProps.put(JsonDeserializer.TRUSTED_PACKAGES, "*");

        return new DefaultKafkaConsumerFactory<String, OrderEvent>(consumerProps).createConsumer();
    }
}
