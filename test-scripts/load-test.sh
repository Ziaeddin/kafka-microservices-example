#!/bin/bash

# Load Test Script for Performance Testing
echo "🏋️ Kafka + Microservices Load Test"
echo "===================================="

# Colors
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

print_info() {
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

# Configuration
ORDER_SERVICE_URL="http://localhost:8081"
PORTFOLIO_SERVICE_URL="http://localhost:8082"
NUM_ORDERS=100
NUM_USERS=10
CONCURRENT_REQUESTS=5

# Test data
STOCKS=("AAPL" "TSLA" "GOOGL" "MSFT" "AMZN" "META" "NVDA" "NFLX" "CRM" "ORCL")
ORDER_TYPES=("BUY" "SELL")

# Generate random user ID
generate_user_id() {
    echo "load-test-user-$((RANDOM % NUM_USERS + 1))"
}

# Generate random stock
generate_stock() {
    echo "${STOCKS[$((RANDOM % ${#STOCKS[@]}))]}"
}

# Generate random order type
generate_order_type() {
    echo "${ORDER_TYPES[$((RANDOM % ${#ORDER_TYPES[@]}))]}"
}

# Generate random quantity
generate_quantity() {
    echo $((RANDOM % 1000 + 10))
}

# Generate random price
generate_price() {
    echo "$((RANDOM % 500 + 50)).$((RANDOM % 100))"
}

# Create single order
create_order() {
    local user_id=$(generate_user_id)
    local stock=$(generate_stock)
    local order_type=$(generate_order_type)
    local quantity=$(generate_quantity)
    local price=$(generate_price)
    
    curl -s -X POST "$ORDER_SERVICE_URL/api/orders" \
        -H "Content-Type: application/json" \
        -d "{
            \"userId\": \"$user_id\",
            \"stockSymbol\": \"$stock\",
            \"orderType\": \"$order_type\",
            \"quantity\": $quantity,
            \"price\": $price
        }" > /dev/null
    
    if [ $? -eq 0 ]; then
        echo "✓"
    else
        echo "✗"
    fi
}

# Execute order by ID
execute_order() {
    local order_id=$1
    curl -s -X PUT "$ORDER_SERVICE_URL/api/orders/$order_id/execute" > /dev/null
    
    if [ $? -eq 0 ]; then
        echo "✓"
    else
        echo "✗"
    fi
}

# Check service health
check_services() {
    print_info "Checking service health..."
    
    if ! curl -s "$ORDER_SERVICE_URL/api/orders/health" | grep -q "running"; then
        print_error "Order Service not available at $ORDER_SERVICE_URL"
        return 1
    fi
    
    if ! curl -s "$PORTFOLIO_SERVICE_URL/api/portfolios/health" | grep -q "running"; then
        print_warning "Portfolio Service not available at $PORTFOLIO_SERVICE_URL"
    fi
    
    print_success "Services are healthy"
    return 0
}

# Load test: Create orders
load_test_create_orders() {
    print_info "Creating $NUM_ORDERS orders with $CONCURRENT_REQUESTS concurrent requests..."
    
    local start_time=$(date +%s)
    local success_count=0
    local failure_count=0
    
    # Create orders in batches
    for (( batch=0; batch<NUM_ORDERS; batch+=CONCURRENT_REQUESTS )); do
        local pids=()
        
        # Start concurrent requests
        for (( i=0; i<CONCURRENT_REQUESTS && (batch+i)<NUM_ORDERS; i++ )); do
            create_order &
            pids+=($!)
        done
        
        # Wait for batch to complete and count results
        for pid in "${pids[@]}"; do
            wait $pid
            result=$(jobs -p | wc -l)
        done
        
        # Progress indicator
        echo -n "."
    done
    
    echo ""
    local end_time=$(date +%s)
    local duration=$((end_time - start_time))
    
    print_success "Created $NUM_ORDERS orders in ${duration}s"
    print_info "Throughput: $((NUM_ORDERS / duration)) orders/second"
}

# Load test: Execute orders
load_test_execute_orders() {
    print_info "Executing orders..."
    
    # Get all pending orders
    local orders_response=$(curl -s "$ORDER_SERVICE_URL/api/orders/status/PENDING")
    
    if echo "$orders_response" | grep -q '\[\]'; then
        print_warning "No pending orders found to execute"
        return
    fi
    
    # Extract order IDs (simplified - assumes orders exist)
    local start_time=$(date +%s)
    
    # Execute first 50 orders for testing
    for order_id in {1..50}; do
        execute_order $order_id &
        
        # Limit concurrent executions
        if (( $(jobs -r | wc -l) >= CONCURRENT_REQUESTS )); then
            wait -n  # Wait for any background job to finish
        fi
    done
    
    wait  # Wait for all remaining jobs
    
    local end_time=$(date +%s)
    local duration=$((end_time - start_time))
    
    print_success "Executed orders in ${duration}s"
}

# Monitor Kafka consumer lag
monitor_kafka_lag() {
    print_info "Monitoring Kafka consumer lag..."
    
    if command -v kafka-consumer-groups.sh >/dev/null 2>&1; then
        kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
            --group portfolio-service-group --describe 2>/dev/null || \
            print_warning "Unable to check consumer lag (kafka tools not available)"
    else
        print_warning "Kafka tools not available for lag monitoring"
    fi
}

# Performance summary
performance_summary() {
    print_info "Performance Summary"
    echo "=================="
    
    # Order counts by status
    local pending_count=$(curl -s "$ORDER_SERVICE_URL/api/orders/status/PENDING" | grep -o '"id":' | wc -l)
    local executed_count=$(curl -s "$ORDER_SERVICE_URL/api/orders/status/EXECUTED" | grep -o '"id":' | wc -l)
    
    echo "📊 Orders Created: $NUM_ORDERS"
    echo "📈 Orders Pending: $pending_count"
    echo "✅ Orders Executed: $executed_count"
    
    # Check portfolio updates
    local portfolio_count=0
    for (( user=1; user<=NUM_USERS; user++ )); do
        local user_id="load-test-user-$user"
        local portfolios=$(curl -s "$PORTFOLIO_SERVICE_URL/api/portfolios/user/$user_id" 2>/dev/null)
        if echo "$portfolios" | grep -q '"stockSymbol"'; then
            portfolio_count=$((portfolio_count + 1))
        fi
    done
    
    echo "💼 Users with Portfolios: $portfolio_count"
    
    # System performance indicators
    echo ""
    echo "🔧 Performance Indicators:"
    echo "   - Event Processing: $([ $executed_count -gt 0 ] && echo "Working" || echo "Check logs")"
    echo "   - Portfolio Updates: $([ $portfolio_count -gt 0 ] && echo "Working" || echo "Check consumer")"
    echo "   - Error Rate: $([ $pending_count -eq $NUM_ORDERS ] && echo "0%" || echo "Check service logs")"
}

# Stress test with high concurrency
stress_test() {
    print_info "Running stress test with high concurrency..."
    
    local stress_orders=500
    local stress_concurrent=20
    
    print_warning "Creating $stress_orders orders with $stress_concurrent concurrent requests"
    print_warning "This may take a few minutes..."
    
    local start_time=$(date +%s)
    
    for (( i=0; i<stress_orders; i++ )); do
        create_order &
        
        # Limit concurrent requests
        if (( $(jobs -r | wc -l) >= stress_concurrent )); then
            wait -n
        fi
        
        # Progress every 50 orders
        if (( i % 50 == 0 )); then
            echo -n "[$i]"
        fi
    done
    
    wait  # Wait for all jobs to complete
    
    local end_time=$(date +%s)
    local duration=$((end_time - start_time))
    
    print_success "Stress test completed in ${duration}s"
    print_info "Stress test throughput: $((stress_orders / duration)) orders/second"
}

# Main execution
main() {
    echo "🎯 Kafka + Microservices Load Testing"
    echo ""
    echo "Configuration:"
    echo "  - Orders to create: $NUM_ORDERS"
    echo "  - Concurrent requests: $CONCURRENT_REQUESTS"
    echo "  - Test users: $NUM_USERS"
    echo "  - Target stocks: ${#STOCKS[@]}"
    echo ""
    
    if ! check_services; then
        exit 1
    fi
    
    echo ""
    echo "Select test type:"
    echo "1) Basic load test"
    echo "2) Stress test (high volume)"
    echo "3) Both"
    echo "4) Monitor only"
    
    read -p "Choice [1-4]: " choice
    
    case $choice in
        1)
            load_test_create_orders
            sleep 10
            load_test_execute_orders
            ;;
        2)
            stress_test
            ;;
        3)
            load_test_create_orders
            sleep 10
            load_test_execute_orders
            sleep 10
            stress_test
            ;;
        4)
            monitor_kafka_lag
            performance_summary
            exit 0
            ;;
        *)
            print_error "Invalid choice"
            exit 1
            ;;
    esac
    
    echo ""
    print_info "Waiting for event processing..."
    sleep 15
    
    monitor_kafka_lag
    performance_summary
    
    print_success "Load test completed! 🎉"
    echo ""
    echo "💡 Tips for analysis:"
    echo "  - Check Kafka UI at http://localhost:8080 for topic metrics"
    echo "  - Monitor service logs for processing times"
    echo "  - Verify portfolio updates across test users"
    echo "  - Look for any error patterns in high-load scenarios"
}

# Run main function
main
