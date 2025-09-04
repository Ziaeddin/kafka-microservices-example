#!/bin/bash

# Start Kafka + Microservices System
echo "🚀 Starting Kafka + Microservices System"
echo "========================================"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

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

# Check if port is in use
check_port() {
    local port=$1
    if lsof -Pi :$port -sTCP:LISTEN -t >/dev/null ; then
        return 0  # Port is in use
    else
        return 1  # Port is free
    fi
}

# Wait for service to be ready
wait_for_service() {
    local url=$1
    local service_name=$2
    local max_attempts=30
    local attempt=1
    
    print_status "Waiting for $service_name to be ready..."
    
    while [ $attempt -le $max_attempts ]; do
        if curl -s "$url" > /dev/null 2>&1; then
            print_success "$service_name is ready at $url"
            return 0
        fi
        sleep 2
        attempt=$((attempt + 1))
        echo -n "."
    done
    echo ""
    
    print_error "$service_name failed to start within timeout"
    return 1
}

# Check if infrastructure is running
check_infrastructure() {
    print_status "Checking infrastructure status..."
    
    KAFKA_RUNNING=false
    ZK_RUNNING=false
    PG_RUNNING=false
    
    if check_port 9092; then KAFKA_RUNNING=true; fi
    if check_port 2181; then ZK_RUNNING=true; fi
    if check_port 5432; then PG_RUNNING=true; fi
    
    echo "  Kafka (9092): $([ "$KAFKA_RUNNING" = true ] && echo "✅ Running" || echo "❌ Not running")"
    echo "  Zookeeper (2181): $([ "$ZK_RUNNING" = true ] && echo "✅ Running" || echo "❌ Not running")"
    echo "  PostgreSQL (5432): $([ "$PG_RUNNING" = true ] && echo "✅ Running" || echo "❌ Not running")"
    
    if [ "$KAFKA_RUNNING" = true ] && [ "$ZK_RUNNING" = true ] && [ "$PG_RUNNING" = true ]; then
        print_success "All infrastructure services are running"
        return 0
    else
        return 1
    fi
}

# Start infrastructure via Docker
start_infrastructure() {
    print_status "Starting infrastructure with Docker Compose..."
    
    if [ ! -f "docker-compose.yml" ]; then
        print_error "docker-compose.yml not found!"
        exit 1
    fi
    
    # Start containers
    docker-compose up -d
    
    if [ $? -eq 0 ]; then
        print_success "Docker containers started"
        
        # Wait for services to be ready
        print_status "Waiting for infrastructure to be ready (this may take 30-60 seconds)..."
        sleep 30
        
        # Check Kafka readiness
        if wait_for_service "http://localhost:8080" "Kafka UI"; then
            print_success "Kafka infrastructure ready"
        else
            print_warning "Kafka UI not accessible, but services may still work"
        fi
    else
        print_error "Failed to start Docker containers"
        exit 1
    fi
}

# Build services
build_services() {
    print_status "Building microservices..."
    
    # Check if already built
    if [ -f "order-service/target/order-service-1.0.0.jar" ] && [ -f "portfolio-service/target/portfolio-service-1.0.0.jar" ]; then
        read -p "Services already built. Rebuild? (y/N): " rebuild
        if [[ ! $rebuild =~ ^[Yy]$ ]]; then
            print_success "Using existing builds"
            return 0
        fi
    fi
    
    # Build Order Service
    print_status "Building Order Service..."
    cd order-service
    if mvn clean install -DskipTests -q; then
        print_success "Order Service built successfully"
    else
        print_error "Failed to build Order Service"
        exit 1
    fi
    cd ..
    
    # Build Portfolio Service
    print_status "Building Portfolio Service..."
    cd portfolio-service
    if mvn clean install -DskipTests -q; then
        print_success "Portfolio Service built successfully"
    else
        print_error "Failed to build Portfolio Service"
        exit 1
    fi
    cd ..
}

# Start Order Service
start_order_service() {
    if check_port 8081; then
        print_warning "Port 8081 already in use. Order Service may already be running."
        return 1
    fi
    
    print_status "Starting Order Service on port 8081..."
    cd order-service
    
    # Start in background and save PID
    nohup java -jar target/order-service-1.0.0.jar > ../logs/order-service.log 2>&1 &
    ORDER_PID=$!
    echo $ORDER_PID > ../pids/order-service.pid
    
    cd ..
    
    if wait_for_service "http://localhost:8081/api/orders/health" "Order Service"; then
        print_success "Order Service started (PID: $ORDER_PID)"
        return 0
    else
        print_error "Order Service failed to start"
        return 1
    fi
}

# Start Portfolio Service
start_portfolio_service() {
    if check_port 8082; then
        print_warning "Port 8082 already in use. Portfolio Service may already be running."
        return 1
    fi
    
    print_status "Starting Portfolio Service on port 8082..."
    cd portfolio-service
    
    # Start in background and save PID
    nohup java -jar target/portfolio-service-1.0.0.jar > ../logs/portfolio-service.log 2>&1 &
    PORTFOLIO_PID=$!
    echo $PORTFOLIO_PID > ../pids/portfolio-service.pid
    
    cd ..
    
    if wait_for_service "http://localhost:8082/api/portfolios/health" "Portfolio Service"; then
        print_success "Portfolio Service started (PID: $PORTFOLIO_PID)"
        return 0
    else
        print_error "Portfolio Service failed to start"
        return 1
    fi
}

# Create necessary directories
setup_directories() {
    mkdir -p logs pids
}

# Main execution
main() {
    echo "🎯 Starting Kafka + Microservices System"
    echo ""
    
    # Parse command line arguments
    START_INFRA=true
    BUILD_SERVICES=true
    START_ORDER=true
    START_PORTFOLIO=true
    
    while [[ $# -gt 0 ]]; do
        case $1 in
            --no-infra)
                START_INFRA=false
                shift
                ;;
            --no-build)
                BUILD_SERVICES=false
                shift
                ;;
            --order-only)
                START_PORTFOLIO=false
                shift
                ;;
            --portfolio-only)
                START_ORDER=false
                shift
                ;;
            --help)
                echo "Usage: $0 [options]"
                echo ""
                echo "Options:"
                echo "  --no-infra       Skip infrastructure startup (use existing Kafka/DB)"
                echo "  --no-build       Skip building services (use existing JARs)"
                echo "  --order-only     Start only Order Service"
                echo "  --portfolio-only Start only Portfolio Service"
                echo "  --help           Show this help message"
                echo ""
                echo "Examples:"
                echo "  $0                    # Start everything"
                echo "  $0 --no-infra        # Start services only (infra already running)"
                echo "  $0 --order-only      # Start infrastructure + Order Service only"
                exit 0
                ;;
            *)
                print_error "Unknown option: $1"
                echo "Use --help for usage information"
                exit 1
                ;;
        esac
    done
    
    setup_directories
    
    # Step 1: Infrastructure
    if [ "$START_INFRA" = true ]; then
        if ! check_infrastructure; then
            start_infrastructure
        else
            print_success "Infrastructure already running, skipping startup"
        fi
    else
        print_status "Skipping infrastructure startup (--no-infra specified)"
        if ! check_infrastructure; then
            print_error "Infrastructure not running! Start Kafka/Zookeeper/PostgreSQL first."
            exit 1
        fi
    fi
    
    # Step 2: Build services
    if [ "$BUILD_SERVICES" = true ]; then
        build_services
    else
        print_status "Skipping build (--no-build specified)"
    fi
    
    # Step 3: Start services
    echo ""
    print_status "Starting microservices..."
    
    if [ "$START_ORDER" = true ]; then
        start_order_service
    fi
    
    if [ "$START_PORTFOLIO" = true ]; then
        start_portfolio_service
    fi
    
    # Summary
    echo ""
    print_success "🎉 System startup completed!"
    echo ""
    echo "📊 Service Status:"
    echo "  Order Service:     http://localhost:8081"
    echo "  Portfolio Service: http://localhost:8082"
    if [ "$START_INFRA" = true ]; then
        echo "  Kafka UI:          http://localhost:8080"
    fi
    echo ""
    echo "📁 Logs available in: ./logs/"
    echo "🔧 Process IDs in:    ./pids/"
    echo ""
    echo "🛑 To stop services:  ./stop-services.sh"
    echo "🧪 To run tests:      ./test-scripts/run-test-scenarios.sh"
    echo ""
    
    # Quick health check
    print_status "Running quick health check..."
    if [ "$START_ORDER" = true ]; then
        curl -s http://localhost:8081/api/orders/health > /dev/null && echo "✅ Order Service healthy" || echo "❌ Order Service unhealthy"
    fi
    if [ "$START_PORTFOLIO" = true ]; then
        curl -s http://localhost:8082/api/portfolios/health > /dev/null && echo "✅ Portfolio Service healthy" || echo "❌ Portfolio Service unhealthy"
    fi
    
    echo ""
    print_success "System ready for use! 🚀"
}

# Run main function
main "$@"
