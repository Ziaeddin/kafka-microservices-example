#!/bin/bash

# Stop Kafka + Microservices System
echo "🛑 Stopping Kafka + Microservices System"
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

# Stop service by PID file
stop_service_by_pid() {
    local service_name=$1
    local pid_file=$2
    
    if [ -f "$pid_file" ]; then
        local pid=$(cat "$pid_file")
        print_status "Stopping $service_name (PID: $pid)..."
        
        if kill -0 "$pid" 2>/dev/null; then
            # Try graceful shutdown first
            kill -TERM "$pid" 2>/dev/null
            
            # Wait up to 10 seconds for graceful shutdown
            local count=0
            while kill -0 "$pid" 2>/dev/null && [ $count -lt 10 ]; do
                sleep 1
                count=$((count + 1))
                echo -n "."
            done
            echo ""
            
            # Force kill if still running
            if kill -0 "$pid" 2>/dev/null; then
                print_warning "Graceful shutdown failed, force killing $service_name..."
                kill -KILL "$pid" 2>/dev/null
                sleep 2
            fi
            
            # Verify it's stopped
            if ! kill -0 "$pid" 2>/dev/null; then
                print_success "$service_name stopped"
                rm -f "$pid_file"
                return 0
            else
                print_error "Failed to stop $service_name"
                return 1
            fi
        else
            print_warning "$service_name PID $pid not running, cleaning up PID file"
            rm -f "$pid_file"
            return 0
        fi
    else
        print_warning "No PID file found for $service_name at $pid_file"
        return 1
    fi
}

# Stop service by port (fallback method)
stop_service_by_port() {
    local service_name=$1
    local port=$2
    
    print_status "Looking for $service_name on port $port..."
    
    local pid=$(lsof -ti :$port 2>/dev/null)
    if [ -n "$pid" ]; then
        print_status "Found $service_name running on port $port (PID: $pid)"
        
        # Try graceful shutdown
        kill -TERM "$pid" 2>/dev/null
        sleep 3
        
        # Force kill if still running
        if kill -0 "$pid" 2>/dev/null; then
            print_warning "Force killing $service_name on port $port..."
            kill -KILL "$pid" 2>/dev/null
            sleep 2
        fi
        
        # Verify it's stopped
        if ! lsof -ti :$port >/dev/null 2>&1; then
            print_success "$service_name stopped (was on port $port)"
            return 0
        else
            print_error "Failed to stop $service_name on port $port"
            return 1
        fi
    else
        print_status "$service_name not running on port $port"
        return 0
    fi
}

# Stop Order Service
stop_order_service() {
    print_status "Stopping Order Service..."
    
    if stop_service_by_pid "Order Service" "pids/order-service.pid"; then
        return 0
    else
        # Fallback to port-based stopping
        stop_service_by_port "Order Service" 8081
    fi
}

# Stop Portfolio Service
stop_portfolio_service() {
    print_status "Stopping Portfolio Service..."
    
    if stop_service_by_pid "Portfolio Service" "pids/portfolio-service.pid"; then
        return 0
    else
        # Fallback to port-based stopping
        stop_service_by_port "Portfolio Service" 8082
    fi
}

# Stop Docker infrastructure
stop_infrastructure() {
    print_status "Stopping Docker infrastructure..."
    
    if [ -f "docker-compose.yml" ]; then
        docker-compose down
        
        if [ $? -eq 0 ]; then
            print_success "Docker containers stopped"
        else
            print_warning "Some issues stopping Docker containers"
        fi
    else
        print_warning "docker-compose.yml not found, skipping Docker cleanup"
    fi
}

# Clean up process files and logs
cleanup() {
    print_status "Cleaning up..."
    
    # Remove PID files
    if [ -d "pids" ]; then
        rm -f pids/*.pid
        print_status "PID files cleaned"
    fi
    
    # Optional: Clean old logs
    if [ "$CLEAN_LOGS" = true ]; then
        if [ -d "logs" ]; then
            rm -f logs/*.log
            print_status "Log files cleaned"
        fi
    fi
}

# Kill all Java processes (nuclear option)
kill_all_java() {
    print_warning "Nuclear option: Killing all Java processes..."
    print_warning "This will stop ALL Java applications on your system!"
    
    read -p "Are you sure? (y/N): " confirm
    if [[ $confirm =~ ^[Yy]$ ]]; then
        pkill -f "java.*order-service"
        pkill -f "java.*portfolio-service"
        sleep 2
        print_warning "Java processes killed"
    else
        print_status "Cancelled nuclear option"
    fi
}

# Display running services
show_status() {
    print_status "Current service status:"
    echo ""
    
    # Check services by port
    echo "Port Status:"
    for port in 8081 8082 9092 2181 5432 8080; do
        if lsof -Pi :$port -sTCP:LISTEN -t >/dev/null 2>&1; then
            echo "  Port $port: ✅ In use"
        else
            echo "  Port $port: ❌ Free"
        fi
    done
    
    echo ""
    echo "Service Processes:"
    
    # Check for our services specifically
    local order_pid=$(pgrep -f "java.*order-service")
    local portfolio_pid=$(pgrep -f "java.*portfolio-service")
    
    if [ -n "$order_pid" ]; then
        echo "  Order Service: ✅ Running (PID: $order_pid)"
    else
        echo "  Order Service: ❌ Not running"
    fi
    
    if [ -n "$portfolio_pid" ]; then
        echo "  Portfolio Service: ✅ Running (PID: $portfolio_pid)"
    else
        echo "  Portfolio Service: ❌ Not running"
    fi
    
    echo ""
    echo "Docker Containers:"
    if command -v docker >/dev/null 2>&1; then
        docker ps --filter "name=kafka" --filter "name=zookeeper" --filter "name=postgres" --format "table {{.Names}}\t{{.Status}}" 2>/dev/null || echo "  No Docker containers found"
    else
        echo "  Docker not available"
    fi
}

# Main execution
main() {
    echo "🎯 Stopping Kafka + Microservices System"
    echo ""
    
    # Parse command line arguments
    STOP_SERVICES=true
    STOP_INFRA=false
    CLEAN_LOGS=false
    SHOW_STATUS=false
    NUCLEAR=false
    
    while [[ $# -gt 0 ]]; do
        case $1 in
            --services-only)
                STOP_INFRA=false
                shift
                ;;
            --infra-only)
                STOP_SERVICES=false
                STOP_INFRA=true
                shift
                ;;
            --all)
                STOP_SERVICES=true
                STOP_INFRA=true
                shift
                ;;
            --clean-logs)
                CLEAN_LOGS=true
                shift
                ;;
            --status)
                SHOW_STATUS=true
                shift
                ;;
            --nuclear)
                NUCLEAR=true
                shift
                ;;
            --help)
                echo "Usage: $0 [options]"
                echo ""
                echo "Options:"
                echo "  --services-only  Stop only microservices (keep Kafka/DB running)"
                echo "  --infra-only     Stop only infrastructure (Docker containers)"
                echo "  --all            Stop everything (services + infrastructure)"
                echo "  --clean-logs     Also clean log files"
                echo "  --status         Show current status of services"
                echo "  --nuclear        Kill all Java processes (dangerous!)"
                echo "  --help           Show this help message"
                echo ""
                echo "Examples:"
                echo "  $0                    # Stop microservices only"
                echo "  $0 --all             # Stop everything"
                echo "  $0 --status          # Just show status"
                echo "  $0 --infra-only      # Stop Docker only"
                exit 0
                ;;
            *)
                print_error "Unknown option: $1"
                echo "Use --help for usage information"
                exit 1
                ;;
        esac
    done
    
    # Show status if requested
    if [ "$SHOW_STATUS" = true ]; then
        show_status
        exit 0
    fi
    
    # Nuclear option
    if [ "$NUCLEAR" = true ]; then
        kill_all_java
        cleanup
        exit 0
    fi
    
    # Stop services
    if [ "$STOP_SERVICES" = true ]; then
        echo "🔧 Stopping microservices..."
        stop_order_service
        stop_portfolio_service
    fi
    
    # Stop infrastructure
    if [ "$STOP_INFRA" = true ]; then
        echo ""
        echo "🐳 Stopping infrastructure..."
        stop_infrastructure
    fi
    
    # Cleanup
    echo ""
    cleanup
    
    # Final status
    echo ""
    print_success "🎉 Stop operations completed!"
    echo ""
    
    if [ "$STOP_SERVICES" = true ] && [ "$STOP_INFRA" = false ]; then
        echo "💡 Infrastructure (Kafka/DB) is still running"
        echo "   Use --all or --infra-only to stop Docker containers"
    fi
    
    echo ""
    echo "🔧 Useful commands:"
    echo "  ./stop-services.sh --status    # Check what's still running"
    echo "  ./stop-services.sh --all       # Stop everything"
    echo "  ./start-services.sh --no-infra # Restart services only"
    echo ""
}

# Run main function
main "$@"
