package main

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func envOrDefault(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}

	return fallback
}

func resolvePath(candidates ...string) string {
	for _, candidate := range candidates {
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
	}

	return filepath.Clean(candidates[0])
}

func main() {
	bootstrapServers := envOrDefault("BOOTSTRAP_SERVERS", "localhost:9093,localhost:9094,localhost:9095")
	topic := envOrDefault("TOPIC", "topic-1")
	groupID := envOrDefault("GROUP_ID", "consumer-group")
	caLocation := envOrDefault("KAFKA_CA_LOCATION", resolvePath("certs/ca/ca.crt", "../certs/ca/ca.crt"))
	certLocation := envOrDefault("KAFKA_CERT_LOCATION", resolvePath("certs/clients/consumer-app/consumer-app.crt", "../certs/clients/consumer-app/consumer-app.crt"))
	keyLocation := envOrDefault("KAFKA_KEY_LOCATION", resolvePath("certs/clients/consumer-app/consumer-app.key", "../certs/clients/consumer-app/consumer-app.key"))

	config := &kafka.ConfigMap{
		"enable.auto.commit":                  false,
		"bootstrap.servers":                   bootstrapServers,
		"security.protocol":                   "SSL",
		"ssl.ca.location":                     caLocation,
		"ssl.certificate.location":            certLocation,
		"ssl.key.location":                    keyLocation,
		"enable.ssl.certificate.verification": true,
		"group.id":                            groupID,
		"auto.offset.reset":                   "earliest",
	}

	consumer, err := kafka.NewConsumer(config)
	if err != nil {
		fmt.Printf("failed to create consumer: %s\n", err)
		os.Exit(1)
	}
	defer consumer.Close()

	if err = consumer.SubscribeTopics([]string{topic}, nil); err != nil {
		fmt.Printf("failed to subscribe to %s: %s\n", topic, err)
		os.Exit(1)
	}

	fmt.Printf("consumer subscribed to %s\n", topic)

	for {
		event := consumer.Poll(5000)
		if event == nil {
			fmt.Println("poll timeout without new events")
			continue
		}
		if _, e := consumer.Commit(); e != nil {
			fmt.Printf("failed to commit event: %s\n", e)
			continue
		}

		switch value := event.(type) {
		case *kafka.Message:
			fmt.Printf("received message: %s\n", string(value.Value))
			return
		case kafka.Error:
			fmt.Printf("kafka error: %v\n", value)
			if value.IsFatal() || value.Code() == kafka.ErrTopicAuthorizationFailed || value.Code() == kafka.ErrGroupAuthorizationFailed {
				os.Exit(1)
			}
		default:
		}
	}
}
