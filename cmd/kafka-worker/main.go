package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/IBM/sarama"
)

// AppConfig holds the application configuration loaded from the config file.
type AppConfig struct {
	Brokers      string `json:"brokers"`
	Stream       string `json:"stream"`
	GroupID      string `json:"group_id"`
	BatchSize    int    `json:"batch_size"`
	Acks         string `json:"acks"`
	LingerMs     int    `json:"linger_ms"`
	PollTimeout  int    `json:"poll_timeout_ms"`
	MaxPollBatch int    `json:"max_poll_batch"`
}

func loadConfig(path string) (*AppConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading config: %w", err)
	}
	cfg := &AppConfig{}
	if err := json.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("parsing config: %w", err)
	}
	return cfg, nil
}

func main() {
	mode := flag.String("mode", "", "Operation mode: producer or consumer")
	configPath := flag.String("config", "/etc/app/config.json", "Path to application config")
	flag.Parse()

	if *mode == "" {
		log.Fatal("--mode is required (producer or consumer)")
	}

	cfg, err := loadConfig(*configPath)
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	if cfg.Brokers == "" {
		log.Fatal("config: brokers is required")
	}
	if cfg.Stream == "" {
		log.Fatal("config: stream is required")
	}

	brokerList := strings.Split(cfg.Brokers, ",")

	switch *mode {
	case "producer":
		runProducer(brokerList, cfg)
	case "consumer":
		if cfg.GroupID == "" {
			log.Fatal("config: group_id is required for consumer mode")
		}
		runConsumer(brokerList, cfg)
	default:
		log.Fatalf("unknown mode: %s", *mode)
	}
}

type Order struct {
	OrderID   string `json:"order_id"`
	Amount    int    `json:"amount"`
	Items     int    `json:"items"`
	Timestamp string `json:"timestamp"`
}

func runProducer(brokers []string, cfg *AppConfig) {
	saramaCfg := sarama.NewConfig()
	saramaCfg.Producer.Return.Successes = true
	saramaCfg.Producer.RequiredAcks = sarama.WaitForLocal
	saramaCfg.Producer.Retry.Max = 5

	fmt.Println("Starting order ingestion service...")
	fmt.Printf("Kafka bootstrap: %s\n", strings.Join(brokers, ","))

	var producer sarama.SyncProducer
	var err error

	for i := 0; i < 30; i++ {
		producer, err = sarama.NewSyncProducer(brokers, saramaCfg)
		if err == nil {
			break
		}
		time.Sleep(3 * time.Second)
	}
	if err != nil {
		log.Fatalf("Failed to connect to Kafka: %v", err)
	}
	defer producer.Close()

	fmt.Println("Service ready - processing incoming orders")

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)

	interval := 2
	if cfg.LingerMs > 0 {
		interval = cfg.LingerMs / 1000
		if interval < 1 {
			interval = 1
		}
	}

	sequence := 0
	for {
		select {
		case <-sigCh:
			fmt.Println("Shutting down producer...")
			return
		default:
		}

		sequence++
		now := time.Now().UTC().Format(time.RFC3339)

		order := Order{
			OrderID:   fmt.Sprintf("ORD-%d", sequence),
			Amount:    rand.IntN(500) + 10,
			Items:     rand.IntN(5) + 1,
			Timestamp: now,
		}

		payload, _ := json.Marshal(order)

		msg := &sarama.ProducerMessage{
			Topic: cfg.Stream,
			Value: sarama.ByteEncoder(payload),
		}

		_, _, err := producer.SendMessage(msg)
		if err != nil {
			fmt.Printf("[%s] Failed to publish order %s: %v\n", now, order.OrderID, err)
		} else {
			fmt.Printf("[%s] Published order %s\n", now, order.OrderID)
		}

		time.Sleep(time.Duration(interval) * time.Second)
	}
}

func runConsumer(brokers []string, cfg *AppConfig) {
	saramaCfg := sarama.NewConfig()
	saramaCfg.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategyRoundRobin()}
	saramaCfg.Consumer.Offsets.Initial = sarama.OffsetOldest

	fmt.Println("Starting order fulfillment service...")
	fmt.Printf("Kafka bootstrap: %s\n", strings.Join(brokers, ","))
	fmt.Printf("Consumer group: %s\n", cfg.GroupID)

	var cg sarama.ConsumerGroup
	var err error

	for i := 0; i < 30; i++ {
		cg, err = sarama.NewConsumerGroup(brokers, cfg.GroupID, saramaCfg)
		if err == nil {
			break
		}
		time.Sleep(3 * time.Second)
	}
	if err != nil {
		log.Fatalf("Failed to connect to Kafka: %v", err)
	}
	defer cg.Close()

	fmt.Println("Service ready - listening for orders")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	handler := &consumerHandler{}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)

	go func() {
		for {
			if err := cg.Consume(ctx, []string{cfg.Stream}, handler); err != nil {
				fmt.Printf("Consumer error: %v\n", err)
				time.Sleep(5 * time.Second)
			}
			if ctx.Err() != nil {
				return
			}
		}
	}()

	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				now := time.Now().UTC().Format(time.RFC3339)
				fmt.Printf("[%s] Poll cycle complete\n", now)
			case <-ctx.Done():
				return
			}
		}
	}()

	<-sigCh
	fmt.Println("Shutting down consumer...")
	cancel()
}

type consumerHandler struct{}

func (h *consumerHandler) Setup(_ sarama.ConsumerGroupSession) error   { return nil }
func (h *consumerHandler) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

func (h *consumerHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		now := time.Now().UTC().Format(time.RFC3339)
		fmt.Printf("[%s] Processed order from partition %d offset %d\n", now, msg.Partition, msg.Offset)
		session.MarkMessage(msg, "")
	}
	return nil
}
