# Mochapot - Distributed Logging Service

A high-performance distributed logging service that ingests logs from Kafka, stores them in Elasticsearch, and provides REST APIs for querying with advanced filters.

## Architecture

```
┌─────────────────┐
│  Log Producers  │
└────────┬────────┘
         │ Publish
         ▼
┌─────────────────┐
│ Kafka (KRaft)   │
│ Topic:code_logs │
└────────┬────────┘
         │ Consume
         ▼
┌─────────────────┐
│  Go Service     │
│ - Batch Process │
│ - REST API      │
└────┬────────┬───┘
     │        │ Query
     │ Index  │
     ▼        ▼
┌──────────┐  ┌────────────┐
│Elasticsearch│◄─┤API Clients │
│code_logs idx│  └────────────┘
└──────────┘
```

## Features

- **Kafka Integration**: Consumes logs from Kafka topic with consumer group support
- **Batch Processing**: Efficient batching (size + timeout based) for optimal Elasticsearch performance
- **Elasticsearch Storage**: Structured schema with optimized field types for search and aggregation
- **REST API**: Query logs with multiple filters (time range, level, service, message, trace ID, host)
- **Health Monitoring**: Health check endpoint for service status
- **Graceful Shutdown**: Proper cleanup and batch flushing on shutdown
- **Docker Compose**: Complete infrastructure setup with one command

## Prerequisites

- Docker and Docker Compose
- Go 1.21+ (for local development)

## Quick Start

### 1. Start All Services

```bash
cd /home/sipun/Documents/mochapot
docker compose up -d
```

Wait ~30 seconds for all services to be healthy.

### 2. Verify Services

Check Elasticsearch:
```bash
curl http://localhost:9200/_cluster/health?pretty
```

Check Kafka topics:
```bash
docker compose exec kafka kafka-topics.sh --list --bootstrap-server localhost:9092
```

### 3. Send Test Logs

```bash
go run scripts/test_producer.go
```

This will send 10 sample logs to Kafka.

### 4. Query Logs

Search all logs:
```bash
curl "http://localhost:8080/api/v1/logs/search?limit=10" | jq
```

## API Documentation

### Search Logs

**Endpoint**: `GET /api/v1/logs/search`

**Query Parameters**:
- `start_time` (string): Start time in RFC3339 format (e.g., `2026-02-08T00:00:00Z`)
- `end_time` (string): End time in RFC3339 format
- `level` (string): Log level (INFO, WARN, ERROR, DEBUG)
- `service` (string): Service name
- `message` (string): Full-text search in log message
- `trace_id` (string): Distributed tracing ID
- `host` (string): Host/container identifier
- `limit` (int): Maximum results to return (default: 100, max: 1000)
- `offset` (int): Offset for pagination (default: 0)

**Examples**:

Search by time range:
```bash
curl "http://localhost:8080/api/v1/logs/search?start_time=2026-02-08T00:00:00Z&end_time=2026-02-08T23:59:59Z&limit=10"
```

Search ERROR logs:
```bash
curl "http://localhost:8080/api/v1/logs/search?level=ERROR&limit=10"
```

Search by service:
```bash
curl "http://localhost:8080/api/v1/logs/search?service=auth-service&limit=10"
```

Full-text search in messages:
```bash
curl "http://localhost:8080/api/v1/logs/search?message=authentication&limit=10"
```

Combined filters:
```bash
curl "http://localhost:8080/api/v1/logs/search?level=ERROR&service=payment-service&start_time=2026-02-08T00:00:00Z&limit=10"
```

**Response**:
```json
{
  "total": 42,
  "logs": [
    {
      "timestamp": "2026-02-08T16:14:00Z",
      "level": "ERROR",
      "service": "auth-service",
      "message": "User authentication failed",
      "metadata": {
        "request_id": "req-1234",
        "duration": 250
      },
      "trace_id": "trace-456",
      "host": "host-1"
    }
  ]
}
```

### Health Check

**Endpoint**: `GET /api/v1/health`

**Response**:
```json
{
  "status": "healthy",
  "kafka_status": "healthy",
  "elastic_status": "healthy"
}
```

## Elasticsearch Schema

The `code_logs` index uses the following mapping:

| Field | Type | Description |
|-------|------|-------------|
| `timestamp` | date | Log creation time (RFC3339 or epoch millis) |
| `level` | keyword | Log level for exact matching |
| `service` | keyword | Service name for filtering |
| `message` | text | Log message with full-text search support |
| `metadata` | object | Additional structured data |
| `trace_id` | keyword | Distributed tracing identifier |
| `host` | keyword | Host/container identifier |

## Configuration

Environment variables (see `.env` file):

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BROKERS` | `kafka:9092` | Kafka broker addresses (comma-separated) |
| `KAFKA_TOPIC` | `code_logs` | Kafka topic name |
| `KAFKA_GROUP_ID` | `log-consumer-group` | Consumer group ID |
| `ES_ADDRESSES` | `http://elasticsearch:9200` | Elasticsearch addresses (comma-separated) |
| `ES_INDEX` | `code_logs` | Elasticsearch index name |
| `BATCH_SIZE` | `100` | Number of logs to batch before indexing |
| `BATCH_TIMEOUT` | `5s` | Maximum time to wait before flushing batch |
| `SERVER_PORT` | `8080` | HTTP server port |

## Development

### Build Locally

```bash
go mod download
go build -o log-service .
```

### Run Locally

```bash
# Start infrastructure only
docker compose up -d kafka elasticsearch

# Run the Go service locally
export KAFKA_BROKERS=localhost:9092
export ES_ADDRESSES=http://localhost:9200
go run main.go
```

### Stop Services

```bash
docker compose down
```

### View Logs

```bash
docker compose logs -f log-service
```

## Project Structure

```
mochapot/
├── api/                    # REST API handlers and routing
│   └── handlers.go
├── config/                 # Configuration management
│   └── config.go
├── consumer/               # Kafka consumer implementation
│   └── kafka_consumer.go
├── elasticsearch/          # Elasticsearch client and operations
│   └── client.go
├── models/                 # Data models
│   └── log.go
├── processor/              # Batch processing logic
│   └── batch_processor.go
├── scripts/                # Utility scripts
│   └── test_producer.go
├── docker-compose.yml      # Docker Compose configuration
├── Dockerfile              # Go service container image
├── main.go                 # Application entry point
├── go.mod                  # Go module definition
└── README.md               # This file
```

## Performance Tuning

- **Batch Size**: Increase `BATCH_SIZE` for higher throughput (trade-off: higher memory usage)
- **Batch Timeout**: Decrease `BATCH_TIMEOUT` for lower latency (trade-off: more ES requests)
- **Elasticsearch**: Adjust JVM heap size via `ES_JAVA_OPTS` in docker-compose.yml
- **Kafka**: Tune consumer fetch settings in `consumer/kafka_consumer.go`

## Troubleshooting

**Logs not appearing in Elasticsearch**:
1. Check Kafka consumer is running: `docker compose logs log-service`
2. Verify messages in Kafka: `docker compose exec kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic code_logs --from-beginning`
3. Check Elasticsearch index: `curl http://localhost:9200/code_logs/_count`

**Service unhealthy**:
1. Check health endpoint: `curl http://localhost:8080/api/v1/health`
2. Verify Kafka is running: `docker compose ps kafka`
3. Verify Elasticsearch is running: `curl http://localhost:9200/_cluster/health`

## License

MIT
