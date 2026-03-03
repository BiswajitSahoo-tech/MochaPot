package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all application configuration
type Config struct {
	Kafka      KafkaConfig
	ClickHouse ClickHouseConfig
	Batch      BatchConfig
	Server     ServerConfig
}

// KafkaConfig holds Kafka-related configuration
type KafkaConfig struct {
	Brokers []string
	Topic   string
	GroupID string
}

// ClickHouseConfig holds ClickHouse-related configuration
type ClickHouseConfig struct {
	DSN string
}

// BatchConfig holds batch processing configuration
type BatchConfig struct {
	Size              int
	Timeout           time.Duration
	Workers           int
	ChannelBufferSize int
}

// ServerConfig holds HTTP server configuration
type ServerConfig struct {
	Port string
}

// Load loads configuration from environment variables
func Load() *Config {
	return &Config{
		Kafka: KafkaConfig{
			Brokers: strings.Split(getEnv("KAFKA_BROKERS", "localhost:9092"), ","),
			Topic:   getEnv("KAFKA_TOPIC", "code_logs"),
			GroupID: getEnv("KAFKA_GROUP_ID", "log-consumer-group"),
		},
		ClickHouse: ClickHouseConfig{
			DSN: getEnv("CH_DSN", "clickhouse://localhost:9000/default"),
		},
		Batch: BatchConfig{
			Size:              getEnvAsInt("BATCH_SIZE", 5000),
			Timeout:           getEnvAsDuration("BATCH_TIMEOUT", 2*time.Second),
			Workers:           getEnvAsInt("BATCH_WORKERS", 16),
			ChannelBufferSize: getEnvAsInt("CHANNEL_BUFFER_SIZE", 50000),
		},
		Server: ServerConfig{
			Port: getEnv("SERVER_PORT", "8080"),
		},
	}
}

// getEnv gets an environment variable or returns a default value
func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

// getEnvAsInt gets an environment variable as int or returns a default value
func getEnvAsInt(key string, defaultValue int) int {
	valueStr := getEnv(key, "")
	if value, err := strconv.Atoi(valueStr); err == nil {
		return value
	}
	return defaultValue
}

// getEnvAsDuration gets an environment variable as duration or returns a default value
func getEnvAsDuration(key string, defaultValue time.Duration) time.Duration {
	valueStr := getEnv(key, "")
	if value, err := time.ParseDuration(valueStr); err == nil {
		return value
	}
	return defaultValue
}
