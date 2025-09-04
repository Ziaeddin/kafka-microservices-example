#!/bin/bash

echo "🚀 Kafka + Microservices Demo Script"
echo "====================================="
echo ""

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

print_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Simple TCP check (host, port)
check_port() {
    local host=$1
    local port=$2
    (echo > /dev/tcp/${host}/${port}) >/dev/null 2>&1
}

# Detect local infra
detect_local_services() {
    print_status "Detecting local services on localhost..."
    KAFKA_LOCAL=false
    ZK_LOCAL=false
    PG_LOCAL=false

    if check_port localhost 9092; then KAFKA_LOCAL=true; fi
    if check_port localhost 2181; then ZK_LOCAL=true; fi
    if check_port localhost 5432; then PG_LOCAL=true; fi

    print_status "Kafka local: ${KAFKA_LOCAL} | Zookeeper local: ${ZK_LOCAL} | Postgres local: ${PG_LOCAL}"
}

# Check if Docker is running
check_docker() {
    if ! command -v docker >/dev/null 2>&1; then
        print_warning "Docker not installed or not in PATH. Will use local services if available."
        return 1
    fi
    if ! docker info > /dev/null 2>&1; then
        print_warning "Docker is not running. Will use local services if available."
        return 1
    fi
    return 0
}

# Start infrastructure (only if not available locally)
start_infrastructure() {
    detect_local_services

    if ${KAFKA_LOCAL} && ${ZK_LOCAL} && ${PG_LOCAL}; then
        print_success "Local Kafka/Zookeeper/Postgres detected. Skipping Docker startup."
        return 0
    fi

    if ! check_docker; then
        print_error "Docker unavailable and local services not all detected. Please start Kafka (9092), ZK (2181), and Postgres (5432)."
        exit 1
    fi

    print_status "Starting Kafka, Zookeeper, and PostgreSQL containers via docker-compose..."
    if [ -f "docker-compose.yml" ]; then
        docker-compose up -d
        print_success "Infrastructure started successfully"
        print_status "Waiting for services to be ready..."
        sleep 30
    else
        print_error "docker-compose.yml not found!"
        exit 1
    fi
}

# Build services
build_services() {
    print_status "Building microservices..."
    
    # Build Order Service
    print_status "Building Order Service..."
    cd order-service
    if mvn clean install -DskipTests; then
        print_success "Order Service built successfully"
    else
        print_error "Failed to build Order Service"
        exit 1
    fi
    cd ..
    
    # Build Portfolio Service
    print_status "Building Portfolio Service..."
    cd portfolio-service
    if mvn clean install -DskipTests; then
        print_success "Portfolio Service built successfully"
    else
        print_error "Failed to build Portfolio Service"
        exit 1
    fi
    cd ..
}

# Start services
start_services() {
    print_status "Starting microservices..."
    
    # Start Order Service
    print_status "Starting Order Service on port 8081..."
    cd order-service
    java -jar target/order-service-1.0.0.jar &
    ORDER_PID=$!
    cd ..
    sleep 10
    
    # Start Portfolio Service
    print_status "Starting Portfolio Service on port 8082..."
    cd portfolio-service
    java -jar target/portfolio-service-1.0.0.jar &
    PORTFOLIO_PID=$!
    cd ..
    sleep 10
    
    print_success "Services started with PIDs: Order=$ORDER_PID, Portfolio=$PORTFOLIO_PID"
}

# Test the system
test_system() {
    print_status "Testing the system..."
    
    # Wait for services to be ready
    sleep 15
    
    # Test Order Service health
    print_status "Testing Order Service health..."
    if curl -s http://localhost:8081/api/orders/health | grep -q "Order Service is running"; then
        print_success "Order Service is healthy"
    else
        print_error "Order Service health check failed"
    fi
    
    # Test Portfolio Service health
    print_status "Testing Portfolio Service health..."
    if curl -s http://localhost:8082/api/portfolios/health | grep -q "Portfolio Service is running"; then
        print_success "Portfolio Service is healthy"
    else
        print_error "Portfolio Service health check failed"
    fi
    
    # Create a test order
    print_status "Creating a test order..."
    ORDER_RESPONSE=$(curl -s -X POST http://localhost:8081/api/orders \
        -H "Content-Type: application/json" \
        -d '{
            "userId": "user123",
            "stockSymbol": "AAPL",
            "orderType": "BUY",
            "quantity": 100,
            "price": 150.50
        }')
    
    if echo "$ORDER_RESPONSE" | grep -q "id"; then
        ORDER_ID=$(echo "$ORDER_RESPONSE" | grep -o '"id":[0-9]*' | cut -d: -f2)
        print_success "Test order created with ID: $ORDER_ID"
        
        # Execute the order
        print_status "Executing the order..."
        if curl -s -X PUT "http://localhost:8081/api/orders/$ORDER_ID/execute" | grep -q "EXECUTED"; then
            print_success "Order executed successfully"
        else
            print_warning "Order execution failed or still processing"
        fi
    else
        print_error "Failed to create test order"
        echo "Response: $ORDER_RESPONSE"
    fi
}

# Show monitoring information
show_monitoring() {
    echo ""
    echo "📊 Monitoring Information"
    echo "========================="
    echo "Kafka UI (if using docker-compose): http://localhost:8080"
    echo "Order Service: http://localhost:8081"
    echo "Portfolio Service: http://localhost:8082"
    echo ""
    echo "Useful commands:"
    echo "  - Check Order Service: curl http://localhost:8081/api/orders/health"
    echo "  - Check Portfolio Service: curl http://localhost:8082/api/portfolios/health"
    echo "  - View user portfolios: curl http://localhost:8082/api/portfolios/user/user123"
    echo ""
}

# Cleanup function
cleanup() {
    print_status "Cleaning up..."
    
    # Kill background processes
    if [ ! -z "$ORDER_PID" ]; then
        kill $ORDER_PID 2>/dev/null
        print_status "Order Service stopped"
    fi
    
    if [ ! -z "$PORTFOLIO_PID" ]; then
        kill $PORTFOLIO_PID 2>/dev/null
        print_status "Portfolio Service stopped"
    fi

    # If docker-compose was used, allow user to stop it manually
    print_status "If you started infrastructure via Docker, run: docker-compose down"
    print_success "Cleanup completed"
}

# Main execution
main() {
    echo "🎯 Kafka + Microservices Learning Project"
    echo "========================================="
    echo ""
    echo "This script will:"
    echo "1. Detect local Kafka/Zookeeper/PostgreSQL or start via Docker"
    echo "2. Build the microservices"
    echo "3. Start the services"
    echo "4. Test the system"
    echo "5. Show monitoring information"
    echo ""
    
    read -p "Press Enter to continue or Ctrl+C to cancel..."
    
    # Set trap for cleanup
    trap cleanup EXIT
    
    start_infrastructure
    build_services
    start_services
    test_system
    show_monitoring
    
    echo ""
    print_success "Demo completed successfully!"
    echo "Press Ctrl+C to stop services and cleanup"
    
    # Keep running until interrupted
    while true; do
        sleep 1
    done
}

# Run main function
main
