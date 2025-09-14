package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/Shopify/sarama"
)

/*
Kafka Go Example - Producer and Consumer

Installation:
go mod init kafka-go-example
go get github.com/Shopify/sarama
*/

// Configuration constants
const (
	topicName     = "go-demo-topic"
	consumerGroup = "go-demo-group"
)

var (
	brokers = []string{"localhost:9092", "localhost:9093", "localhost:9094"}
)

// Message represents our message structure
type Message struct {
	ID        int    `json:"id"`
	Message   string `json:"message"`
	Timestamp string `json:"timestamp"`
	Source    string `json:"source"`
}

// Producer handles message production
type Producer struct {
	producer sarama.SyncProducer
}

// NewProducer creates a new producer instance
func NewProducer() (*Producer, error) {
	config := sarama.NewConfig()
	
	// Producer settings for reliability
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = 3
	config.Producer.Return.Successes = true
	config.Producer.Idempotent = true
	config.Net.MaxOpenRequests = 1
	
	// Performance settings
	config.Producer.Compression = sarama.CompressionSnappy
	config.Producer.Flush.Frequency = 500 * time.Millisecond
	config.Producer.Flush.Messages = 100
	
	producer, err := sarama.NewSyncProducer(brokers, config)
	if err != nil {
		return nil, fmt.Errorf("failed to create producer: %w", err)
	}
	
	return &Producer{producer: producer}, nil
}

// SendMessage sends a message to Kafka
func (p *Producer) SendMessage(key string, message Message) error {
	messageJSON, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("failed to marshal message: %w", err)
	}
	
	msg := &sarama.ProducerMessage{
		Topic:     topicName,
		Key:       sarama.StringEncoder(key),
		Value:     sarama.StringEncoder(messageJSON),
		Timestamp: time.Now(),
	}
	
	partition, offset, err := p.producer.SendMessage(msg)
	if err != nil {
		return fmt.Errorf("failed to send message: %w", err)
	}
	
	fmt.Printf("Sent message %d:\n", message.ID)
	fmt.Printf("  Key: %s\n", key)
	fmt.Printf("  Value: %s\n", message.Message)
	fmt.Printf("  Topic: %s\n", topicName)
	fmt.Printf("  Partition: %d\n", partition)
	fmt.Printf("  Offset: %d\n", offset)
	fmt.Println()
	
	return nil
}

// Close closes the producer
func (p *Producer) Close() error {
	return p.producer.Close()
}

// Consumer handles message consumption
type Consumer struct {
	ready chan bool
}

// NewConsumer creates a new consumer instance
func NewConsumer() *Consumer {
	return &Consumer{
		ready: make(chan bool),
	}
}

// Setup is run at the beginning of a new session, before ConsumeClaim
func (c *Consumer) Setup(sarama.ConsumerGroupSession) error {
	close(c.ready)
	return nil
}

// Cleanup is run at the end of a session, once all ConsumeClaim goroutines have exited
func (c *Consumer) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

// ConsumeClaim must start a consumer loop of ConsumerGroupClaim's Messages()
func (c *Consumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case message := <-claim.Messages():
			if message == nil {
				return nil
			}
			
			fmt.Println("Received message:")
			fmt.Printf("  Key: %s\n", string(message.Key))
			fmt.Printf("  Value: %s\n", string(message.Value))
			fmt.Printf("  Topic: %s\n", message.Topic)
			fmt.Printf("  Partition: %d\n", message.Partition)
			fmt.Printf("  Offset: %d\n", message.Offset)
			fmt.Printf("  Timestamp: %s\n", message.Timestamp.Format(time.RFC3339))
			fmt.Println(string('-') + string('-') + string('-') + string('-') + string('-') + 
				string('-') + string('-') + string('-') + string('-') + string('-') +
				string('-') + string('-') + string('-') + string('-') + string('-') +
				string('-') + string('-') + string('-') + string('-') + string('-') +
				string('-') + string('-') + string('-') + string('-') + string('-') +
				string('-') + string('-') + string('-') + string('-') + string('-') +
				string('-') + string('-') + string('-') + string('-') + string('-') +
				string('-') + string('-') + string('-') + string('-') + string('-') +
				string('-') + string('-') + string('-') + string('-') + string('-') +
				string('-') + string('-') + string('-') + string('-') + string('-'))
			
			session.MarkMessage(message, "")
			
		case <-session.Context().Done():
			return nil
		}
	}
}

// RunConsumer starts the consumer
func RunConsumer(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	
	config := sarama.NewConfig()
	config.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin
	config.Consumer.Offsets.Initial = sarama.OffsetOldest
	config.Consumer.Group.Session.Timeout = 30 * time.Second
	config.Consumer.Group.Heartbeat.Interval = 3 * time.Second
	
	consumerGroup, err := sarama.NewConsumerGroup(brokers, consumerGroup, config)
	if err != nil {
		log.Printf("Error creating consumer group: %v", err)
		return
	}
	defer consumerGroup.Close()
	
	consumer := NewConsumer()
	
	fmt.Println("Starting consumer (waiting for messages)...")
	fmt.Println("Press Ctrl+C to stop\n")
	
	// Start consuming
	go func() {
		for {
			if err := consumerGroup.Consume(ctx, []string{topicName}, consumer); err != nil {
				log.Printf("Error from consumer: %v", err)
				return
			}
			
			if ctx.Err() != nil {
				return
			}
			
			consumer.ready = make(chan bool)
		}
	}()
	
	<-consumer.ready
	fmt.Println("Consumer ready")
	
	<-ctx.Done()
	fmt.Println("Consumer terminating")
}

// RunProducer starts the producer
func RunProducer(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	
	producer, err := NewProducer()
	if err != nil {
		log.Printf("Error creating producer: %v", err)
		return
	}
	defer producer.Close()
	
	fmt.Println("Starting producer...\n")
	
	for i := 0; i < 10; i++ {
		select {
		case <-ctx.Done():
			fmt.Println("Producer terminating")
			return
		default:
		}
		
		key := fmt.Sprintf("key-%d", i)
		message := Message{
			ID:        i,
			Message:   fmt.Sprintf("Hello from Go producer! Message #%d", i),
			Timestamp: time.Now().Format(time.RFC3339),
			Source:    "go-producer",
		}
		
		if err := producer.SendMessage(key, message); err != nil {
			log.Printf("Error sending message %d: %v", i, err)
			continue
		}
		
		time.Sleep(2 * time.Second)
	}
	
	fmt.Println("Producer finished")
}

func main() {
	fmt.Println("Kafka Go Demo")
	fmt.Println("=============")
	fmt.Printf("Topic: %s\n", topicName)
	fmt.Printf("Servers: %v\n", brokers)
	fmt.Println("=============\n")
	
	// Create context for graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	
	// Handle interrupt signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	
	var wg sync.WaitGroup
	
	// Start consumer
	wg.Add(1)
	go RunConsumer(ctx, &wg)
	
	// Wait for consumer to initialize
	time.Sleep(3 * time.Second)
	
	// Start producer
	wg.Add(1)
	go RunProducer(ctx, &wg)
	
	// Wait for interrupt signal or completion
	select {
	case <-sigChan:
		fmt.Println("\nReceived interrupt signal, shutting down gracefully...")
		cancel()
	case <-time.After(35 * time.Second):
		fmt.Println("\nDemo completed, shutting down...")
		cancel()
	}
	
	// Wait for all goroutines to finish
	wg.Wait()
	fmt.Println("All goroutines finished, exiting...")
}
