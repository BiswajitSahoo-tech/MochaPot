package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/sipun/mochapot/api"
	chclient "github.com/sipun/mochapot/clickhouse"
	"github.com/sipun/mochapot/config"
	"github.com/sipun/mochapot/consumer"
	"github.com/sipun/mochapot/models"
	"github.com/sipun/mochapot/processor"
)

func main() {
	log.Println("Starting Log Service...")

	// Load configuration
	cfg := config.Load()
	log.Printf("Configuration loaded: Kafka=%v, CH=%v", cfg.Kafka.Brokers, cfg.ClickHouse.DSN)

	// Create context for graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Initialize ClickHouse client
	store, err := chclient.NewClient(cfg.ClickHouse.DSN)
	if err != nil {
		log.Fatalf("Failed to create ClickHouse client: %v", err)
	}
	log.Println("ClickHouse client initialized")

	// Create log channels for communication between consumer and processor
	normalChan := make(chan models.Log, cfg.Batch.ChannelBufferSize)
	priorityChan := make(chan models.Log, cfg.Batch.ChannelBufferSize/4) // Smaller buffer for priority

	// Initialize Kafka consumer
	kafkaConsumer, err := consumer.NewKafkaConsumer(
		cfg.Kafka.Brokers,
		cfg.Kafka.GroupID,
		cfg.Kafka.Topic,
		normalChan,
		priorityChan,
	)
	if err != nil {
		log.Fatalf("Failed to create Kafka consumer: %v", err)
	}
	defer kafkaConsumer.Close()

	// Start Kafka consumer
	if err := kafkaConsumer.Start(ctx); err != nil {
		log.Fatalf("Failed to start Kafka consumer: %v", err)
	}
	log.Println("Kafka consumer started")

	// Initialize and start batch processor
	batchProcessor := processor.NewBatchProcessor(
		store,
		normalChan,
		priorityChan,
		cfg.Batch.Size,
		cfg.Batch.Timeout,
		cfg.Batch.Workers,
	)
	go batchProcessor.Start(ctx)
	log.Println("Batch processor started")

	// Setup HTTP server
	handler := api.NewHandler(store, cfg.Kafka.Brokers)
	router := api.SetupRouter(handler)

	server := &http.Server{
		Addr:         ":" + cfg.Server.Port,
		Handler:      router,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// Start HTTP server in a goroutine
	go func() {
		log.Printf("HTTP server starting on port %s", cfg.Server.Port)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	log.Println("Log Service is running...")

	// Wait for interrupt signal for graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	<-sigChan

	log.Println("Shutting down gracefully...")

	// Cancel context to stop consumer and processor
	cancel()

	// Shutdown HTTP server
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP server shutdown error: %v", err)
	}

	log.Println("Log Service stopped")
}

