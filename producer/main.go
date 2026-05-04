package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type User struct {
	Name           string `json:"name"`
	FavoriteNumber int64  `json:"favorite_number"`
	FavoriteColor  string `json:"favorite_color"`
}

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
	caLocation := envOrDefault("KAFKA_CA_LOCATION", resolvePath("certs/ca/ca.crt", "../certs/ca/ca.crt"))
	certLocation := envOrDefault("KAFKA_CERT_LOCATION", resolvePath("certs/clients/producer-app/producer-app.crt", "../certs/clients/producer-app/producer-app.crt"))
	keyLocation := envOrDefault("KAFKA_KEY_LOCATION", resolvePath("certs/clients/producer-app/producer-app.key", "../certs/clients/producer-app/producer-app.key"))

	config := &kafka.ConfigMap{
		"bootstrap.servers":               bootstrapServers,
		"security.protocol":               "SSL",
		"ssl.ca.location":                 caLocation,
		"ssl.certificate.location":        certLocation,
		"ssl.key.location":                keyLocation,
		"enable.ssl.certificate.verification": true,
		"acks":                            "all",
		"message.timeout.ms":              10000,
	}

	producer, err := kafka.NewProducer(config)
	if err != nil {
		fmt.Printf("failed to create producer: %s\n", err)
		os.Exit(1)
	}
	defer producer.Close()

	value := User{
		Name:           "First user",
		FavoriteNumber: 42,
		FavoriteColor:  "blue",
	}

	payload, err := json.Marshal(value)
	if err != nil {
		fmt.Printf("failed to serialize payload: %s\n", err)
		os.Exit(1)
	}

	deliveryChan := make(chan kafka.Event, 1)

	err = producer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
		Value:          payload,
		Headers:        []kafka.Header{{Key: "myTestHeader", Value: []byte("header values are binary")}},
	}, deliveryChan)
	if err != nil {
		fmt.Printf("produce failed: %v\n", err)
		os.Exit(1)
	}

	event := <-deliveryChan
	message := event.(*kafka.Message)
	if message.TopicPartition.Error != nil {
		fmt.Printf("delivery failed: %v\n", message.TopicPartition.Error)
		os.Exit(1)
	}

	fmt.Printf("delivered message to topic %s [%d] at offset %v\n", *message.TopicPartition.Topic, message.TopicPartition.Partition, message.TopicPartition.Offset)
}
