package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"time"

	"github.com/IBM/sarama"
	"github.com/sipun/mochapot/models"
)

var (
	services = []string{"auth-service", "api-gateway", "user-service", "payment-service", "notification-service"}
	levels   = []string{"INFO", "WARN", "ERROR", "DEBUG"}
	messages = []string{
		"Request processed successfully",
		"Database connection established",
		"User authentication failed",
		"Payment transaction completed",
		"Cache miss for key",
		"API rate limit exceeded",
		"Service health check passed",
		"Configuration reloaded",
		"Error connecting to external service",
		"Background job completed",
	}
	hosts = []string{"host-1", "host-2", "host-3"}
)

func main() {
	brokers := []string{"localhost:9092"}
	topic := "code_logs"

	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = 5

	producer, err := sarama.NewSyncProducer(brokers, config)
	if err != nil {
		log.Fatalf("Failed to create producer: %v", err)
	}
	defer producer.Close()

	log.Println("Starting to produce test logs...")

	// Generate and send 10 test logs
	for i := 0; i < 10; i++ {
		logEntry := generateRandomLog()
		
		logJSON, err := json.Marshal(logEntry)
		if err != nil {
			log.Printf("Error marshaling log: %v", err)
			continue
		}

		msg := &sarama.ProducerMessage{
			Topic: topic,
			Value: sarama.ByteEncoder(logJSON),
		}

		partition, offset, err := producer.SendMessage(msg)
		if err != nil {
			log.Printf("Failed to send message: %v", err)
		} else {
			log.Printf("Message sent to partition %d at offset %d: %s", partition, offset, logEntry.Message)
		}

		time.Sleep(100 * time.Millisecond)
	}

	log.Println("Finished producing test logs")
}

func generateRandomLog() models.Log {
	rand.Seed(time.Now().UnixNano())
	
	return models.Log{
		Timestamp: time.Now(),
		Level:     levels[rand.Intn(len(levels))],
		Service:   services[rand.Intn(len(services))],
		Message:   messages[rand.Intn(len(messages))],
		TraceID:   fmt.Sprintf("trace-%d", rand.Intn(1000)),
		Host:      hosts[rand.Intn(len(hosts))],
		Metadata: map[string]interface{}{
			"request_id": fmt.Sprintf("req-%d", rand.Intn(10000)),
			"duration":   rand.Intn(1000),
		},
	}
}
