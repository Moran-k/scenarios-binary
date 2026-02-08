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

func main() {
	mode := flag.String("mode", "", "Operation mode: producer or consumer")
	brokers := flag.String("brokers", "", "Kafka bootstrap servers (comma-separated)")
	topic := flag.String("topic", "", "Kafka topic name")
	topicFile := flag.String("topic-file", "", "Read topic name from file")
	group := flag.String("group", "", "Consumer group ID (consumer mode only)")
	interval := flag.Int("interval", 2, "Seconds between produce cycles (producer mode only)")
	flag.Parse()

	if *mode == "" {
		log.Fatal("--mode is required (producer or consumer)")
	}
	if *brokers == "" {
		log.Fatal("--brokers is required")
	}

	resolvedTopic := resolveTopic(*topic, *topicFile)
	if resolvedTopic == "" {
		log.Fatal("--topic or --topic-file is required")
	}

	brokerList := strings.Split(*brokers, ",")

	switch *mode {
	case "producer":
		runProducer(brokerList, resolvedTopic, *interval)
	case "consumer":
		if *group == "" {
			log.Fatal("--group is required for consumer mode")
		}
		runConsumer(brokerList, resolvedTopic, *group)
	default:
		log.Fatalf("unknown mode: %s", *mode)
	}
}

func resolveTopic(topic, topicFile string) string {
	if topicFile != "" {
		data, err := os.ReadFile(topicFile)
		if err == nil {
			t := strings.TrimSpace(string(data))
			if t != "" {
				return t
			}
		}
	}
	return topic
}

type Order struct {
	OrderID   string `json:"order_id"`
	Amount    int    `json:"amount"`
	Items     int    `json:"items"`
	Timestamp string `json:"timestamp"`
}

func runProducer(brokers []string, topic string, interval int) {
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Producer.RequiredAcks = sarama.WaitForLocal
	config.Producer.Retry.Max = 5

	fmt.Println("Starting order ingestion service...")
	fmt.Printf("Kafka bootstrap: %s\n", strings.Join(brokers, ","))

	var producer sarama.SyncProducer
	var err error

	for i := 0; i < 30; i++ {
		producer, err = sarama.NewSyncProducer(brokers, config)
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
			Topic: topic,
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

func runConsumer(brokers []string, topic, group string) {
	config := sarama.NewConfig()
	config.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategyRoundRobin()}
	config.Consumer.Offsets.Initial = sarama.OffsetOldest

	fmt.Println("Starting order fulfillment service...")
	fmt.Printf("Kafka bootstrap: %s\n", strings.Join(brokers, ","))
	fmt.Printf("Consumer group: %s\n", group)

	var cg sarama.ConsumerGroup
	var err error

	for i := 0; i < 30; i++ {
		cg, err = sarama.NewConsumerGroup(brokers, group, config)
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
			if err := cg.Consume(ctx, []string{topic}, handler); err != nil {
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
