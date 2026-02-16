#!/bin/bash

# Kafka Performance Monitoring Script
# This script provides various monitoring commands for Kafka cluster

set -e

# Colors
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

print_header() {
    echo -e "${BLUE}=== $1 ===${NC}"
}

print_info() {
    echo -e "${GREEN}$1${NC}"
}

# Check cluster health
check_cluster_health() {
    print_header "Cluster Health Check"
    
    echo "Container Status:"
    docker-compose ps
    
    echo -e "\nKafka Broker API Versions:"
    docker-compose exec -T kafka kafka-broker-api-versions --bootstrap-server localhost:9092 | head -5
    
    echo -e "\nCluster Metadata:"
    docker-compose exec -T kafka kafka-metadata-shell --snapshot /tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log --print
}

# Show topic information
show_topic_info() {
    print_header "Topic Information"
    
    echo "All Topics:"
    docker-compose exec -T kafka kafka-topics --list --bootstrap-server localhost:9092
    
    echo -e "\nTopic Details:"
    for topic in $(docker-compose exec -T kafka kafka-topics --list --bootstrap-server localhost:9092); do
        echo -e "\n--- Topic: $topic ---"
        docker-compose exec -T kafka kafka-topics --describe --topic "$topic" --bootstrap-server localhost:9092
    done
}

# Show consumer groups
show_consumer_groups() {
    print_header "Consumer Groups"
    
    echo "Active Consumer Groups:"
    docker-compose exec -T kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list
    
    echo -e "\nConsumer Group Details:"
    for group in $(docker-compose exec -T kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list); do
        if [ -n "$group" ] && [ "$group" != " " ]; then
            echo -e "\n--- Group: $group ---"
            docker-compose exec -T kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group "$group" 2>/dev/null || echo "No active consumers"
        fi
    done
}

# Show log size and retention
show_log_info() {
    print_header "Log Information"
    
    echo "Log Directory Size:"
    docker-compose exec kafka du -sh /tmp/kraft-combined-logs/
    
    echo -e "\nLog Segments:"
    docker-compose exec kafka find /tmp/kraft-combined-logs/ -name "*.log" -exec ls -lh {} \; | head -10
}

# Performance metrics
show_performance_metrics() {
    print_header "Performance Metrics"
    
    echo "JMX Metrics (sample):"
    echo "Note: Access full metrics at http://localhost:9101"
    
    # You can extend this with specific JMX queries using tools like jmxterm
    echo "Available JMX endpoints on port 9101"
}

# Network and connectivity
check_connectivity() {
    print_header "Connectivity Check"
    
    echo "Testing bootstrap server connectivity:"
    docker-compose exec -T kafka kafka-broker-api-versions --bootstrap-server localhost:9092 >/dev/null 2>&1 && 
        print_info "✓ Bootstrap server is accessible" || 
        echo "✗ Bootstrap server is not accessible"
    
    echo -e "\nTesting Schema Registry:"
    curl -s http://localhost:8081/subjects >/dev/null 2>&1 && 
        print_info "✓ Schema Registry is accessible" || 
        echo "✗ Schema Registry is not accessible"
    
    echo -e "\nTesting Kafka UI:"
    curl -s http://localhost:8080 >/dev/null 2>&1 && 
        print_info "✓ Kafka UI is accessible" || 
        echo "✗ Kafka UI is not accessible"
}

# Main menu
show_menu() {
    echo "Kafka Monitoring Script"
    echo "======================="
    echo "1. Cluster Health Check"
    echo "2. Topic Information"
    echo "3. Consumer Groups"
    echo "4. Log Information"
    echo "5. Performance Metrics"
    echo "6. Connectivity Check"
    echo "7. Full Report"
    echo "8. Exit"
}

# Full monitoring report
full_report() {
    echo "🔍 Generating Full Kafka Monitoring Report"
    echo "=========================================="
    
    check_cluster_health
    echo -e "\n"
    show_topic_info
    echo -e "\n"
    show_consumer_groups
    echo -e "\n"
    show_log_info
    echo -e "\n"
    show_performance_metrics
    echo -e "\n"
    check_connectivity
    
    echo -e "\n📊 Report generated at: $(date)"
}

# Main execution
if [ $# -eq 0 ]; then
    while true; do
        echo ""
        show_menu
        read -p "Select an option (1-8): " choice
        
        case $choice in
            1) check_cluster_health ;;
            2) show_topic_info ;;
            3) show_consumer_groups ;;
            4) show_log_info ;;
            5) show_performance_metrics ;;
            6) check_connectivity ;;
            7) full_report ;;
            8) echo "Goodbye!"; exit 0 ;;
            *) echo "Invalid option. Please try again." ;;
        esac
        
        echo ""
        read -p "Press Enter to continue..."
    done
else
    case $1 in
        health) check_cluster_health ;;
        topics) show_topic_info ;;
        consumers) show_consumer_groups ;;
        logs) show_log_info ;;
        metrics) show_performance_metrics ;;
        connectivity) check_connectivity ;;
        report) full_report ;;
        *) echo "Usage: $0 [health|topics|consumers|logs|metrics|connectivity|report]" ;;
    esac
fi
