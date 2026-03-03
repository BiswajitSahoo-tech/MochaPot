package consumer

import (
	"context"
	"log"
	"time"

	"github.com/IBM/sarama"
	"github.com/sipun/mochapot/models"
	"github.com/sipun/mochapot/proto/logpb"
	"google.golang.org/protobuf/proto"
)

// KafkaConsumer wraps the Kafka consumer
type KafkaConsumer struct {
	consumer     sarama.ConsumerGroup
	topic        string
	normalChan   chan models.Log
	priorityChan chan models.Log
}

// NewKafkaConsumer creates a new Kafka consumer
func NewKafkaConsumer(brokers []string, groupID, topic string, normalChan, priorityChan chan models.Log) (*KafkaConsumer, error) {
	config := sarama.NewConfig()
	config.Version = sarama.V3_6_0_0
	config.Consumer.Group.Rebalance.Strategy = sarama.NewBalanceStrategyRoundRobin()
	config.Consumer.Offsets.Initial = sarama.OffsetNewest
	config.Consumer.Return.Errors = true
	// Throughput tuning
	config.ChannelBufferSize = 4096
	config.Consumer.Fetch.Min = 10 * 1024        // 10KB min fetch
	config.Consumer.Fetch.Default = 1024 * 1024   // 1MB default fetch
	config.Consumer.MaxWaitTime = 500 * time.Millisecond

	consumer, err := sarama.NewConsumerGroup(brokers, groupID, config)
	if err != nil {
		return nil, err
	}

	return &KafkaConsumer{
		consumer:     consumer,
		topic:        topic,
		normalChan:   normalChan,
		priorityChan: priorityChan,
	}, nil
}

// Start starts consuming messages from Kafka
func (kc *KafkaConsumer) Start(ctx context.Context) error {
	handler := &consumerGroupHandler{
		normalChan:   kc.normalChan,
		priorityChan: kc.priorityChan,
	}

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case err := <-kc.consumer.Errors():
				log.Printf("Kafka consumer error: %v", err)
			default:
				if err := kc.consumer.Consume(ctx, []string{kc.topic}, handler); err != nil {
					log.Printf("Error from consumer: %v", err)
				}
			}
		}
	}()

	log.Printf("Kafka consumer started for topic: %s", kc.topic)
	return nil
}

// Close closes the Kafka consumer
func (kc *KafkaConsumer) Close() error {
	return kc.consumer.Close()
}

// consumerGroupHandler implements sarama.ConsumerGroupHandler
type consumerGroupHandler struct {
	normalChan   chan models.Log
	priorityChan chan models.Log
}

func (h *consumerGroupHandler) Setup(sarama.ConsumerGroupSession) error {
	return nil
}

func (h *consumerGroupHandler) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

func (h *consumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for message := range claim.Messages() {
		var pbEntry logpb.LogEntry
		if err := proto.Unmarshal(message.Value, &pbEntry); err != nil {
			log.Printf("Error unmarshaling protobuf log: %v", err)
			session.MarkMessage(message, "")
			continue
		}

		logEntry := models.ProtoToLog(&pbEntry)

		// Route based on level
		targetChan := h.normalChan
		if logEntry.Level == "ERROR" || logEntry.Level == "FATAL" {
			targetChan = h.priorityChan
		}

		// Send log to appropriate channel
		select {
		case targetChan <- logEntry:
			session.MarkMessage(message, "")
		case <-session.Context().Done():
			return nil
		}
	}
	return nil
}

// Ping checks if Kafka is reachable
func Ping(brokers []string) error {
	config := sarama.NewConfig()
	config.Version = sarama.V3_6_0_0

	client, err := sarama.NewClient(brokers, config)
	if err != nil {
		return err
	}
	defer client.Close()

	return nil
}
