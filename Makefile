.PHONY: help up down logs restart clean health status create-topic list-topics delete-topic produce consume describe-topic

# Default target
help: ## Show this help message
	@echo 'Usage: make [target]'
	@echo ''
	@echo 'Targets:'
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "  %-15s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

# Docker Compose Management
up: ## Start all services in background
	@echo "🚀 Starting Kafka KRaft cluster..."
	docker-compose up -d
	@echo "✅ Services started!"
	@echo "🌐 Kafka UI: http://localhost:8080"
	@echo "📡 Kafka Bootstrap Server: localhost:9092"
	@echo "📋 Schema Registry: http://localhost:8081"

down: ## Stop all services
	@echo "🛑 Stopping Kafka cluster..."
	docker-compose down
	@echo "✅ Services stopped!"

restart: down up ## Restart all services

logs: ## Show logs for all services (or specific service with SERVICE=name)
ifdef SERVICE
	docker-compose logs -f $(SERVICE)
else
	docker-compose logs -f
endif

status: ## Show status of all services
	@echo "📊 Service Status:"
	docker-compose ps

health: ## Check health of services
	@echo "🏥 Health Check:"
	@docker-compose ps --format "table {{.Name}}\t{{.Status}}\t{{.Ports}}"

# Cleanup
clean: ## Stop services and remove volumes
	@echo "🧹 Cleaning up..."
	docker-compose down -v
	docker system prune -f
	@echo "✅ Cleanup complete!"

clean-all: ## Remove everything including images
	@echo "🧹 Deep cleaning..."
	docker-compose down -v --rmi all
	docker system prune -af
	@echo "✅ Deep cleanup complete!"

# Kafka Topic Management
create-topic: ## Create a topic (usage: make create-topic TOPIC=my-topic PARTITIONS=3)
ifndef TOPIC
	$(error TOPIC is required. Usage: make create-topic TOPIC=my-topic)
endif
	@echo "📝 Creating topic: $(TOPIC)"
	docker-compose exec kafka kafka-topics --create \
		--topic $(TOPIC) \
		--bootstrap-server localhost:9092 \
		--partitions $(or $(PARTITIONS),3) \
		--replication-factor 1
	@echo "✅ Topic '$(TOPIC)' created!"

list-topics: ## List all topics
	@echo "📋 Available topics:"
	docker-compose exec kafka kafka-topics --list --bootstrap-server localhost:9092

describe-topic: ## Describe a topic (usage: make describe-topic TOPIC=my-topic)
ifndef TOPIC
	$(error TOPIC is required. Usage: make describe-topic TOPIC=my-topic)
endif
	@echo "🔍 Topic details for: $(TOPIC)"
	docker-compose exec kafka kafka-topics --describe --topic $(TOPIC) --bootstrap-server localhost:9092

delete-topic: ## Delete a topic (usage: make delete-topic TOPIC=my-topic)
ifndef TOPIC
	$(error TOPIC is required. Usage: make delete-topic TOPIC=my-topic)
endif
	@echo "🗑️  Deleting topic: $(TOPIC)"
	docker-compose exec kafka kafka-topics --delete --topic $(TOPIC) --bootstrap-server localhost:9092
	@echo "✅ Topic '$(TOPIC)' deleted!"

# Producer/Consumer
produce: ## Start console producer (usage: make produce TOPIC=my-topic)
ifndef TOPIC
	$(error TOPIC is required. Usage: make produce TOPIC=my-topic)
endif
	@echo "📤 Starting producer for topic: $(TOPIC)"
	@echo "Type messages and press Enter. Use Ctrl+C to exit."
	docker-compose exec kafka kafka-console-producer --topic $(TOPIC) --bootstrap-server localhost:9092

consume: ## Start console consumer (usage: make consume TOPIC=my-topic)
ifndef TOPIC
	$(error TOPIC is required. Usage: make consume TOPIC=my-topic)
endif
	@echo "📥 Starting consumer for topic: $(TOPIC)"
	@echo "Press Ctrl+C to exit."
	docker-compose exec kafka kafka-console-consumer \
		--topic $(TOPIC) \
		--from-beginning \
		--bootstrap-server localhost:9092

consume-latest: ## Start console consumer from latest (usage: make consume-latest TOPIC=my-topic)
ifndef TOPIC
	$(error TOPIC is required. Usage: make consume-latest TOPIC=my-topic)
endif
	@echo "📥 Starting consumer for topic: $(TOPIC) (latest messages only)"
	@echo "Press Ctrl+C to exit."
	docker-compose exec kafka kafka-console-consumer \
		--topic $(TOPIC) \
		--bootstrap-server localhost:9092

# Utility commands
shell: ## Access Kafka container shell
	docker-compose exec kafka bash

ui: ## Open Kafka UI in browser (Linux)
	@echo "🌐 Opening Kafka UI..."
	xdg-open http://localhost:8080 2>/dev/null || echo "Please open http://localhost:8080 in your browser"

# Testing
test-setup: ## Create test topics and produce sample data
	@echo "🧪 Setting up test environment..."
	$(MAKE) create-topic TOPIC=test-events PARTITIONS=3
	$(MAKE) create-topic TOPIC=user-activity PARTITIONS=2
	@echo "✅ Test setup complete!"

test-produce: ## Produce test messages
	@echo "📤 Producing test messages to test-events topic..."
	@for i in {1..5}; do \
		echo "Test message $$i - $(shell date)" | \
		docker-compose exec -T kafka kafka-console-producer --topic test-events --bootstrap-server localhost:9092; \
	done
	@echo "✅ Test messages sent!"

# Monitoring
cluster-info: ## Show cluster information
	@echo "ℹ️  Cluster Information:"
	docker-compose exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092

consumer-groups: ## List consumer groups
	@echo "👥 Consumer Groups:"
	docker-compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list

# Performance testing
perf-test: ## Run performance test (usage: make perf-test TOPIC=my-topic)
ifndef TOPIC
	$(error TOPIC is required. Usage: make perf-test TOPIC=my-topic)
endif
	@echo "⚡ Running performance test on topic: $(TOPIC)"
	docker-compose exec kafka kafka-producer-perf-test \
		--topic $(TOPIC) \
		--num-records 10000 \
		--record-size 1024 \
		--throughput 1000 \
		--producer-props bootstrap.servers=localhost:9092
