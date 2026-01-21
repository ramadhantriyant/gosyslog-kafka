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
	"github.com/IBM/sarama"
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

	config := sarama.NewConfig()
	config.Version = sarama.V4_1_0_0
	config.Consumer.Offsets.Initial = sarama.OffsetOldest
	config.Consumer.Return.Errors = true

	consumerGroup, err := sarama.NewConsumerGroup(brokers, kafkaGroupID, config)
	if err != nil {
		log.Fatal(err)
	}
	defer consumerGroup.Close()

	c := consumer.NewConsumer()

	ctx, cancel := context.WithCancel(context.Background())
	wg := &sync.WaitGroup{}

	wg.Go(func() {
		for {
			if err := consumerGroup.Consume(ctx, []string{kafkaTopic}, c); err != nil {
				log.Fatal(err)
			}

			if ctx.Err() != nil {
				return
			}

			c.ReceiveReady()
		}
	})

	log.Println("Waiting for consumer to be ready...")
	<-c.SendReady()
	log.Println("Consumer is ready")

	go func() {
		for err := range consumerGroup.Errors() {
			log.Printf("Consumer error: %v", err)
		}
	}()

	sigterm := make(chan os.Signal, 1)
	signal.Notify(sigterm, syscall.SIGINT, syscall.SIGTERM)

	<-sigterm // Wait for SIGINT or SIGTERM
	log.Println("Terminating: via signal")

	cancel()
	wg.Wait()

	log.Println("Consumer stopped")
}
