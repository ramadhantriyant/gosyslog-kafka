package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	"git.ramadhantriyant.id/ramadhantriyant/go-kafkaconsumer/consumer"
)

func main() {
	var kafkaBrokers, kafkaTopic, kafkaGroupID string

	flag.StringVar(&kafkaBrokers, "kafka-brokers", "", "Define kafka brokers separated by comma")
	flag.StringVar(&kafkaTopic, "topic", "", "Define kafka topic")
	flag.StringVar(&kafkaGroupID, "group-id", "go-kafkaconsumer", "Define kafka group id")
	flag.Parse()

	if kafkaBrokers == "" || kafkaTopic == "" {
		log.Fatal("Kafka brokers and topic must be defined")
	}

	brokers := strings.Split(kafkaBrokers, ",")

	client, err := consumer.NewClient(brokers, kafkaGroupID, kafkaTopic)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	c := consumer.NewConsumer()

	ctx, cancel := context.WithCancel(context.Background())
	wg := &sync.WaitGroup{}

	wg.Go(func() {
		c.Run(ctx, client)
	})

	log.Println("Waiting for consumer to be ready...")
	<-c.SendReady()
	log.Println("Consumer is ready")

	sigterm := make(chan os.Signal, 1)
	signal.Notify(sigterm, syscall.SIGINT, syscall.SIGTERM)

	<-sigterm // Wait for SIGINT or SIGTERM
	log.Println("Terminating: via signal")

	cancel()
	wg.Wait()

	log.Println("Consumer stopped")
}
