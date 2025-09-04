# 🚀 Event-Driven Stock Trading System

A **microservices architecture** demonstrating **Apache Kafka** event streaming with **Spring Boot** services. This project showcases modern distributed systems patterns including event sourcing, CQRS, and reliable messaging.

## 🏗️ Architecture Overview

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Order Service │    │ Portfolio       │    │ Notification    │
│   Port: 8081   │    │ Service         │    │ Service         │
│                 │    │ Port: 8082      │    │ Port: 8083      │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │
         └───────────────────────┼───────────────────────┘
                                 │
                    ┌─────────────────┐
                    │     KAFKA       │
                    │  Event Stream   │
                    └─────────────────┘
```

## 🎯 Key Features

### **Apache Kafka Integration**
- **Event-driven communication** between microservices
- **Producer/Consumer patterns** with Spring Kafka
- **Topic-based event routing** for scalability
- **Reliable message delivery** with acknowledgments
- **Consumer groups** for load balancing

### **Microservices Architecture**
- **Service independence** with separate databases
- **Domain-driven design** with clear boundaries
- **RESTful APIs** for external communication
- **Async event processing** for loose coupling
- **Database per service** pattern

### **Modern Spring Boot Stack**
- **Spring Boot 3.2** with Java 17
- **Spring Data JPA** for data persistence
- **Spring Kafka** for event streaming
- **PostgreSQL** databases per service
- **Docker Compose** for local development

## 🛠️ Technology Stack

| Component | Technology |
|-----------|------------|
| **Language** | Java 17 |
| **Framework** | Spring Boot 3.2 |
| **Message Broker** | Apache Kafka 7.4 |
| **Database** | PostgreSQL 15 |
| **Build Tool** | Maven |
| **Containerization** | Docker & Docker Compose |
| **Event Streaming** | Spring Kafka |

## 🚀 Quick Start

### Prerequisites
- Java 17+
- Maven 3.6+
- Docker & Docker Compose
- Git

### 1. Clone Repository
```bash
git clone https://github.com/yourusername/kafka-microservices.git
cd kafka-microservices
```

### 2. Start Infrastructure
```bash
# Option 1: Use Docker Compose
docker-compose up -d

# Option 2: Use Local Services (if already running)
# Ensure Kafka (9092), Zookeeper (2181), PostgreSQL (5432) are running
```

### 3. Build Services
```bash
# Build Order Service
cd order-service
mvn clean install
cd ..

# Build Portfolio Service
cd portfolio-service
mvn clean install
cd ..
```

### 4. Start Services
```bash
# Terminal 1: Order Service
java -jar order-service/target/order-service-1.0.0.jar

# Terminal 2: Portfolio Service
java -jar portfolio-service/target/portfolio-service-1.0.0.jar
```

### 5. Test the System
```bash
# Create an order
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "user123",
    "stockSymbol": "AAPL",
    "orderType": "BUY",
    "quantity": 100,
    "price": 150.50
  }'

# Execute the order
curl -X PUT http://localhost:8081/api/orders/1/execute

# View portfolio updates
curl http://localhost:8082/api/portfolios/user/user123
```

## 📊 System Flow

1. **Order Creation**: User creates stock order via REST API
2. **Event Publishing**: Order service publishes `OrderCreatedEvent` to Kafka
3. **Event Consumption**: Portfolio service consumes event asynchronously
4. **Portfolio Update**: Portfolio updated based on order execution
5. **Event Sourcing**: Complete audit trail maintained in Kafka

## 🔧 Configuration

### Kafka Topics
- `order-created` - New order events
- `order-executed` - Order execution events
- `order-cancelled` - Order cancellation events

### Service Ports
- **Order Service**: 8081
- **Portfolio Service**: 8082
- **Kafka UI**: 8080 (when using Docker)

### Database Schemas
- **Order Service**: `orderdb` - Stores order data
- **Portfolio Service**: `portfoliodb` - Stores portfolio data

## 🎨 Design Patterns

### **Event Sourcing**
All state changes captured as immutable events in Kafka topics.

### **CQRS (Command Query Responsibility Segregation)**
- **Commands**: Order Service handles writes
- **Queries**: Portfolio Service optimized for reads

### **Saga Pattern**
Distributed transactions managed through event choreography.

### **Database per Service**
Each microservice owns its data with no shared databases.

## 🔍 Monitoring

### Kafka UI (Docker)
Access Kafka topics and consumer groups at `http://localhost:8080`

### Health Checks
- Order Service: `GET http://localhost:8081/api/orders/health`
- Portfolio Service: `GET http://localhost:8082/api/portfolios/health`

### Metrics
- Consumer lag monitoring
- Event processing rates
- Service response times

## 🧪 Testing

```bash
# Run unit tests
mvn test

# Integration tests with Testcontainers
mvn verify
```

## 📚 API Documentation

### Order Service Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/api/orders` | Create new order |
| GET | `/api/orders/{id}` | Get order by ID |
| PUT | `/api/orders/{id}/execute` | Execute order |
| GET | `/api/orders/user/{userId}` | Get user orders |

### Portfolio Service Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/api/portfolios/user/{userId}` | Get user portfolio |
| GET | `/api/portfolios/stock/{symbol}` | Get stock positions |

## 🚧 Development

### Adding New Features
1. Define new event types in `event/` packages
2. Update Kafka topic configuration
3. Implement producers and consumers
4. Add corresponding REST endpoints

### Event Schema Evolution
Use backward-compatible changes and schema versioning.

## 🔒 Security Considerations

- Environment-specific configuration externalized
- Database credentials managed via environment variables
- Kafka ACLs for production deployment
- API authentication (implement as needed)

## 📈 Scaling

### Horizontal Scaling
- Multiple service instances behind load balancer
- Kafka partitioning for parallel processing
- Database read replicas

### Performance Tuning
- Kafka producer batching and compression
- Consumer thread pools
- Database connection pooling

## 🐳 Production Deployment

### Docker Images
```bash
# Build service images
docker build -t order-service ./order-service
docker build -t portfolio-service ./portfolio-service
```

### Kubernetes Deployment
Helm charts and K8s manifests available in `/k8s` directory.

## 🤝 Contributing

1. Fork the repository
2. Create feature branch (`git checkout -b feature/amazing-feature`)
3. Commit changes (`git commit -m 'Add amazing feature'`)
4. Push to branch (`git push origin feature/amazing-feature`)
5. Open Pull Request

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🔗 Related Technologies

- [Apache Kafka](https://kafka.apache.org/)
- [Spring Boot](https://spring.io/projects/spring-boot)
- [Spring Kafka](https://spring.io/projects/spring-kafka)
- [PostgreSQL](https://www.postgresql.org/)

---

**Built with ❤️ by [Your Name]** - *Demonstrating enterprise-grade event-driven architecture*