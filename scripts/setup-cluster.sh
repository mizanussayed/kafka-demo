#!/bin/bash

# Kafka KRaft Cluster Setup Script
# This script initializes and starts a Kafka cluster in KRaft mode

set -e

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

# Check if Docker is running
check_docker() {
    print_status "Checking Docker status..."
    if ! docker info >/dev/null 2>&1; then
        print_error "Docker is not running. Please start Docker and try again."
        exit 1
    fi
    print_success "Docker is running"
}

# Check if Docker Compose is available
check_docker_compose() {
    print_status "Checking Docker Compose..."
    if ! command -v docker-compose >/dev/null 2>&1; then
        print_error "Docker Compose is not installed. Please install it and try again."
        exit 1
    fi
    print_success "Docker Compose is available"
}

# Generate a new cluster ID
generate_cluster_id() {
    print_status "Generating new cluster ID..."
    CLUSTER_ID=$(docker run --rm confluentinc/cp-kafka:7.5.0 kafka-storage random-uuid)
    print_success "Generated cluster ID: $CLUSTER_ID"
    
    # Update docker-compose.yml with new cluster ID
    if [[ "$OSTYPE" == "darwin"* ]]; then
        # macOS
        sed -i '' "s/CLUSTER_ID: '.*'/CLUSTER_ID: '$CLUSTER_ID'/" docker-compose.yml
    else
        # Linux
        sed -i "s/CLUSTER_ID: '.*'/CLUSTER_ID: '$CLUSTER_ID'/" docker-compose.yml
    fi
    print_success "Updated docker-compose.yml with new cluster ID"
}

# Start the cluster
start_cluster() {
    print_status "Starting Kafka KRaft cluster..."
    docker-compose up -d
    
    print_status "Waiting for services to be ready..."
    sleep 30
    
    # Wait for Kafka to be ready
    print_status "Waiting for Kafka to be ready..."
    timeout=60
    counter=0
    
    while [ $counter -lt $timeout ]; do
        if docker-compose exec -T kafka kafka-broker-api-versions --bootstrap-server localhost:9092 >/dev/null 2>&1; then
            print_success "Kafka is ready!"
            break
        fi
        sleep 2
        counter=$((counter + 2))
        echo -n "."
    done
    
    if [ $counter -ge $timeout ]; then
        print_error "Timeout waiting for Kafka to be ready"
        exit 1
    fi
}

# Show cluster status
show_status() {
    print_status "Cluster Status:"
    docker-compose ps
    
    echo ""
    print_status "Available endpoints:"
    echo "  🌐 Kafka UI: http://localhost:8080"
    echo "  📡 Kafka Bootstrap Server: localhost:9092"
    echo "  📋 Schema Registry: http://localhost:8081"
    echo "  📊 JMX Metrics: localhost:9101"
}

# Create test topics
create_test_topics() {
    print_status "Creating test topics..."
    
    topics=("events" "logs" "metrics")
    
    for topic in "${topics[@]}"; do
        docker-compose exec -T kafka kafka-topics --create \
            --topic "test-$topic" \
            --bootstrap-server localhost:9092 \
            --partitions 3 \
            --replication-factor 1 \
            --if-not-exists
        print_success "Created topic: test-$topic"
    done
}

# Main execution
main() {
    echo "🚀 Kafka KRaft Cluster Setup"
    echo "=============================="
    
    check_docker
    check_docker_compose
    generate_cluster_id
    start_cluster
    show_status
    
    echo ""
    read -p "Do you want to create test topics? (y/N): " -n 1 -r
    echo
    if [[ $REPLY =~ ^[Yy]$ ]]; then
        create_test_topics
    fi
    
    echo ""
    print_success "Kafka KRaft cluster is ready!"
    print_status "Use 'make help' to see available commands"
}

# Run main function
main "$@"
