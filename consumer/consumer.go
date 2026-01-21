package consumer

import (
	"fmt"
	"log"
	"time"

	"github.com/IBM/sarama"
)

func (c *Consumer) Setup(sarama.ConsumerGroupSession) error {
	log.Println("Setting up session...")
	close(c.ready)
	return nil
}

func (c *Consumer) Cleanup(session sarama.ConsumerGroupSession) error {
	log.Println("Cleaning up session...")
	return nil
}

func (c *Consumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case message := <-claim.Messages():
			if message == nil {
				return nil
			}

			processMessage(message)

			session.MarkMessage(message, "")
		case <-session.Context().Done():
			return nil
		}
	}
}

func (c *Consumer) ReceiveReady() {
	c.ready <- struct{}{}
}

func (c *Consumer) SendReady() chan struct{} {
	return c.ready
}

func processMessage(message *sarama.ConsumerMessage) {
	fmt.Println(string(message.Value))
	time.Sleep(time.Millisecond * 250)
}
