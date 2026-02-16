# Kafka KRaft Docker Project

This project sets up Apache Kafka in KRaft mode (without ZooKeeper) using Docker Compose.

## Components

- **Kafka Broker**: Running in KRaft mode (combines broker and controller roles)
- **Kafka UI**: Web interface for managing Kafka topics and messages
- **Schema Registry**: For managing Avro schemas

## Services

| Service | Port | Description |
|---------|------|-------------|
| Kafka | 9092 | Kafka broker (external access) |
| Kafka UI | 8080 | Web interface for Kafka management |
| Schema Registry | 8081 | Schema management service |

## Quick Start

### Prerequisites
- Docker and Docker Compose installed
- Make (optional, for using Makefile commands)

### Using Make Commands

```bash
# Start all services
make up

# Stop all services
make down

# View logs
make logs

# Create a test topic
make create-topic TOPIC=test-topic

# List all topics
make list-topics

# Produce test messages
make produce TOPIC=test-topic

# Consume messages
make consume TOPIC=test-topic

# Clean everything (remove volumes)
make clean
```

### Manual Docker Compose Commands

```bash
# Start services
docker-compose up -d

# Stop services
docker-compose down

# View logs
docker-compose logs -f
```

## Accessing Services

- **Kafka UI**: http://localhost:8080
- **Schema Registry**: http://localhost:8081
- **Kafka Bootstrap Server**: localhost:9092

## Topic Management

### Create Topic
```bash
docker-compose exec kafka kafka-topics --create --topic my-topic --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

### List Topics
```bash
docker-compose exec kafka kafka-topics --list --bootstrap-server localhost:9092
```

### Describe Topic
```bash
docker-compose exec kafka kafka-topics --describe --topic my-topic --bootstrap-server localhost:9092
```

## Producer/Consumer Examples

### Console Producer
```bash
docker-compose exec kafka kafka-console-producer --topic my-topic --bootstrap-server localhost:9092
```

### Console Consumer
```bash
docker-compose exec kafka kafka-console-consumer --topic my-topic --from-beginning --bootstrap-server localhost:9092
```

## KRaft Mode Benefits

- **No ZooKeeper dependency**: Simplified architecture
- **Better performance**: Reduced latency and improved throughput
- **Easier management**: Single technology stack
- **Better scalability**: More efficient metadata management

## Configuration Notes

- The cluster uses a single Kafka node configured as both broker and controller
- Replication factor is set to 1 (suitable for development)
- For production, use multiple nodes and higher replication factors

## Troubleshooting

### Check Service Health
```bash
make health
```

### View Detailed Logs
```bash
make logs SERVICE=kafka
```

### Reset Everything
```bash
make clean
make up
```

## Development Tips

1. Use Kafka UI at http://localhost:8080 for visual topic management
2. Monitor JMX metrics on port 9101
3. Use Schema Registry for Avro message schemas
4. Check container health status with `docker-compose ps`
