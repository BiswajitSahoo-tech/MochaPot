#!/bin/bash

# Test script for MochaPot Log Service
# This script produces logs to Kafka and then queries them via the API

set -e

KAFKA_BROKER="localhost:9092"
KAFKA_TOPIC="code_logs"
API_URL="http://localhost:8080/api/v1"

echo "========================================="
echo "MochaPot Log Service Test Script"
echo "========================================="
echo ""

# Colors for output
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Function to produce a log to Kafka
produce_log() {
    local log_json="$1"
    echo "$log_json" | docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh \
        --bootstrap-server localhost:9092 \
        --topic "$KAFKA_TOPIC" 2>/dev/null
}

# Function to format JSON
format_json() {
    python3 -m json.tool 2>/dev/null || cat
}

# Function to query the API
query_api() {
    local endpoint="$1"
    local description="$2"
    
    echo -e "${BLUE}Query: ${description}${NC}"
    echo "GET ${API_URL}${endpoint}"
    echo ""
    
    response=$(curl -s "${API_URL}${endpoint}")
    echo "$response" | format_json
    echo ""
    echo "---"
    echo ""
}

echo -e "${YELLOW}Step 1: Check service health${NC}"
echo "---"
curl -s "${API_URL}/health" | format_json
echo ""
echo ""

echo -e "${YELLOW}Step 2: Producing test logs to Kafka topic '${KAFKA_TOPIC}'${NC}"
echo "---"

# Generate current timestamp in RFC3339 format
TIMESTAMP=$(date -u +"%Y-%m-%dT%H:%M:%SZ")

# Produce various log entries
echo "Producing log 1: INFO level, auth-service..."
produce_log '{"timestamp": "'$TIMESTAMP'", "level": "INFO", "service": "auth-service", "message": "User login successful", "trace_id": "trace-123", "host": "server-01", "metadata": {"user_id": "user-456", "ip": "192.168.1.100"}}'

sleep 0.5

echo "Producing log 2: ERROR level, payment-service..."
produce_log '{"timestamp": "'$TIMESTAMP'", "level": "ERROR", "service": "payment-service", "message": "Payment processing failed", "trace_id": "trace-456", "host": "server-02", "metadata": {"transaction_id": "txn-789", "amount": 99.99}}'

sleep 0.5

echo "Producing log 3: WARN level, auth-service..."
produce_log '{"timestamp": "'$TIMESTAMP'", "level": "WARN", "service": "auth-service", "message": "Multiple failed login attempts detected", "trace_id": "trace-789", "host": "server-01", "metadata": {"attempts": 5, "ip": "192.168.1.200"}}'

sleep 0.5

echo "Producing log 4: INFO level, api-gateway..."
produce_log '{"timestamp": "'$TIMESTAMP'", "level": "INFO", "service": "api-gateway", "message": "Request processed successfully", "trace_id": "trace-123", "host": "server-03", "metadata": {"endpoint": "/api/users", "method": "GET", "duration_ms": 45}}'

sleep 0.5

echo "Producing log 5: DEBUG level, database-service..."
produce_log '{"timestamp": "'$TIMESTAMP'", "level": "DEBUG", "service": "database-service", "message": "Query execution completed", "trace_id": "trace-999", "host": "server-04", "metadata": {"query": "SELECT * FROM users", "rows_affected": 150}}'

echo -e "${GREEN}✓ Produced 5 test logs to Kafka${NC}"
echo ""

# Wait for logs to be processed
echo "Waiting 8 seconds for logs to be processed and indexed..."
sleep 8
echo ""

echo -e "${YELLOW}Step 3: Querying logs via API${NC}"
echo "========================================="
echo ""

# Query 1: Get all logs
query_api "/logs/search?limit=10" "Fetch all logs (limit 10)"

# Query 2: Filter by level
query_api "/logs/search?level=ERROR" "Fetch ERROR level logs only"

# Query 3: Filter by service
query_api "/logs/search?service=auth-service" "Fetch logs from auth-service"

# Query 4: Filter by trace_id
query_api "/logs/search?trace_id=trace-123" "Fetch logs with trace_id=trace-123"

# Query 5: Filter by host
query_api "/logs/search?host=server-01" "Fetch logs from server-01"

# Query 6: Search by message content
query_api "/logs/search?message=login" "Search logs containing 'login' in message"

# Query 7: Multiple filters
query_api "/logs/search?service=auth-service&level=INFO" "Fetch INFO logs from auth-service"

# Query 8: Pagination
query_api "/logs/search?limit=2&offset=0" "Fetch first 2 logs (pagination)"

echo -e "${GREEN}=========================================${NC}"
echo -e "${GREEN}Test completed successfully!${NC}"
echo -e "${GREEN}=========================================${NC}"
