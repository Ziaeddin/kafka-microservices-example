#!/bin/bash

# Test Scenarios Runner
echo "🧪 Running Kafka + Microservices Test Scenarios"
echo "================================================"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

print_test() {
    echo -e "${BLUE}[TEST]${NC} $1"
}

print_success() {
    echo -e "${GREEN}[PASS]${NC} $1"
}

print_fail() {
    echo -e "${RED}[FAIL]${NC} $1"
}

print_info() {
    echo -e "${YELLOW}[INFO]${NC} $1"
}

# Wait for services to be ready
wait_for_service() {
    local url=$1
    local service_name=$2
    local max_attempts=30
    local attempt=1
    
    print_info "Waiting for $service_name to be ready..."
    
    while [ $attempt -le $max_attempts ]; do
        if curl -s "$url" > /dev/null 2>&1; then
            print_success "$service_name is ready"
            return 0
        fi
        sleep 2
        attempt=$((attempt + 1))
    done
    
    print_fail "$service_name failed to start within timeout"
    return 1
}

# Test Phase 1: Basic Producer/Consumer
test_phase_1() {
    print_test "Phase 1: Basic Kafka Producer/Consumer"
    
    # Scenario 1.1: Order Creation Event Flow
    print_test "Scenario 1.1: Order Creation Event Flow"
    
    ORDER_RESPONSE=$(curl -s -X POST http://localhost:8081/api/orders \
        -H "Content-Type: application/json" \
        -d '{
            "userId": "test-user-001",
            "stockSymbol": "AAPL",
            "orderType": "BUY",
            "quantity": 50,
            "price": 175.25
        }')
    
    if echo "$ORDER_RESPONSE" | grep -q '"id":'; then
        ORDER_ID=$(echo "$ORDER_RESPONSE" | grep -o '"id":[0-9]*' | cut -d: -f2)
        print_success "Order created successfully with ID: $ORDER_ID"
        
        # Verify order exists
        ORDER_CHECK=$(curl -s "http://localhost:8081/api/orders/$ORDER_ID")
        if echo "$ORDER_CHECK" | grep -q "AAPL"; then
            print_success "Order verification passed"
        else
            print_fail "Order verification failed"
        fi
    else
        print_fail "Order creation failed: $ORDER_RESPONSE"
    fi
    
    # Wait for event processing
    sleep 3
    
    # Scenario 1.2: Portfolio Service Event Consumption
    print_test "Scenario 1.2: Portfolio Service Event Consumption"
    
    PORTFOLIO_RESPONSE=$(curl -s "http://localhost:8082/api/portfolios/user/test-user-001")
    if echo "$PORTFOLIO_RESPONSE" | grep -q '\[\]' || echo "$PORTFOLIO_RESPONSE" | grep -q 'empty'; then
        print_success "Portfolio correctly empty (order created but not executed)"
    else
        print_info "Portfolio state: $PORTFOLIO_RESPONSE"
    fi
}

# Test Phase 2: Event-Driven State Changes
test_phase_2() {
    print_test "Phase 2: Event-Driven State Changes"
    
    # Scenario 2.1: Order Execution and Portfolio Update
    print_test "Scenario 2.1: Order Execution and Portfolio Update"
    
    # Create order
    ORDER_RESPONSE=$(curl -s -X POST http://localhost:8081/api/orders \
        -H "Content-Type: application/json" \
        -d '{
            "userId": "trader-123",
            "stockSymbol": "TSLA",
            "orderType": "BUY",
            "quantity": 25,
            "price": 245.50
        }')
    
    ORDER_ID=$(echo "$ORDER_RESPONSE" | grep -o '"id":[0-9]*' | cut -d: -f2)
    
    # Execute order
    EXECUTE_RESPONSE=$(curl -s -X PUT "http://localhost:8081/api/orders/$ORDER_ID/execute")
    
    if echo "$EXECUTE_RESPONSE" | grep -q "EXECUTED"; then
        print_success "Order executed successfully"
        
        # Wait for portfolio update
        sleep 5
        
        # Check portfolio
        PORTFOLIO_RESPONSE=$(curl -s "http://localhost:8082/api/portfolios/user/trader-123")
        if echo "$PORTFOLIO_RESPONSE" | grep -q "TSLA"; then
            print_success "Portfolio updated with TSLA position"
        else
            print_fail "Portfolio not updated: $PORTFOLIO_RESPONSE"
        fi
    else
        print_fail "Order execution failed: $EXECUTE_RESPONSE"
    fi
    
    # Scenario 2.2: Multiple Orders - Same Stock
    print_test "Scenario 2.2: Multiple Orders - Same Stock Aggregation"
    
    # First order
    ORDER1_RESPONSE=$(curl -s -X POST http://localhost:8081/api/orders \
        -H "Content-Type: application/json" \
        -d '{
            "userId": "investor-456",
            "stockSymbol": "AAPL",
            "orderType": "BUY",
            "quantity": 100,
            "price": 150.00
        }')
    
    ORDER1_ID=$(echo "$ORDER1_RESPONSE" | grep -o '"id":[0-9]*' | cut -d: -f2)
    curl -s -X PUT "http://localhost:8081/api/orders/$ORDER1_ID/execute" > /dev/null
    
    # Second order
    ORDER2_RESPONSE=$(curl -s -X POST http://localhost:8081/api/orders \
        -H "Content-Type: application/json" \
        -d '{
            "userId": "investor-456",
            "stockSymbol": "AAPL",
            "orderType": "BUY",
            "quantity": 50,
            "price": 160.00
        }')
    
    ORDER2_ID=$(echo "$ORDER2_RESPONSE" | grep -o '"id":[0-9]*' | cut -d: -f2)
    curl -s -X PUT "http://localhost:8081/api/orders/$ORDER2_ID/execute" > /dev/null
    
    # Wait for processing
    sleep 5
    
    # Check aggregated portfolio
    PORTFOLIO_RESPONSE=$(curl -s "http://localhost:8082/api/portfolios/user/investor-456")
    if echo "$PORTFOLIO_RESPONSE" | grep -q "quantity.*150"; then
        print_success "Portfolio correctly aggregated (150 shares)"
    else
        print_info "Portfolio aggregation result: $PORTFOLIO_RESPONSE"
    fi
}

# Test Phase 3: Error Handling
test_phase_3() {
    print_test "Phase 3: Error Handling & Resilience"
    
    # Scenario 3.2: Invalid Order Handling
    print_test "Scenario 3.2: Invalid Order Handling"
    
    # Invalid order (negative quantity)
    INVALID_RESPONSE=$(curl -s -w "%{http_code}" -X POST http://localhost:8081/api/orders \
        -H "Content-Type: application/json" \
        -d '{
            "userId": "test-user",
            "stockSymbol": "AAPL",
            "orderType": "BUY",
            "quantity": -10,
            "price": 150.00
        }')
    
    if echo "$INVALID_RESPONSE" | grep -q "400"; then
        print_success "Invalid order correctly rejected (400 status)"
    else
        print_fail "Invalid order not properly handled: $INVALID_RESPONSE"
    fi
    
    # Execute non-existent order
    NOT_FOUND_RESPONSE=$(curl -s -w "%{http_code}" -X PUT http://localhost:8081/api/orders/99999/execute)
    
    if echo "$NOT_FOUND_RESPONSE" | grep -q "404"; then
        print_success "Non-existent order correctly handled (404 status)"
    else
        print_fail "Non-existent order not properly handled: $NOT_FOUND_RESPONSE"
    fi
}

# Health check
check_services() {
    print_test "Service Health Checks"
    
    if ! wait_for_service "http://localhost:8081/api/orders/health" "Order Service"; then
        return 1
    fi
    
    if ! wait_for_service "http://localhost:8082/api/portfolios/health" "Portfolio Service"; then
        return 1
    fi
    
    return 0
}

# Main execution
main() {
    echo "🎯 Starting comprehensive test scenarios..."
    echo ""
    
    # Check if services are running
    if ! check_services; then
        print_fail "Services not ready. Please start Order and Portfolio services."
        exit 1
    fi
    
    print_success "All services ready. Starting tests..."
    echo ""
    
    # Run test phases
    test_phase_1
    echo ""
    test_phase_2
    echo ""
    test_phase_3
    echo ""
    
    print_success "🎉 Test scenarios completed!"
    echo ""
    echo "📊 Next steps:"
    echo "  1. Check Kafka UI at http://localhost:8080 to see events"
    echo "  2. Review service logs for event processing details"
    echo "  3. Run load tests with test-phase-4.sh"
    echo "  4. Practice explaining the flows for interviews"
}

# Run main function
main
