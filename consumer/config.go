package consumer

import "github.com/IBM/sarama"

func NewConfig() *sarama.Config {
	config := sarama.NewConfig()
	config.Version = sarama.V4_1_0_0
	config.Consumer.Offsets.Initial = sarama.OffsetOldest
	config.Consumer.Return.Errors = true

	return config
}

func NewConsumerGroup(brokers []string, kafkaGroupID string, config *sarama.Config) (sarama.ConsumerGroup, error) {
	consumerGroup, err := sarama.NewConsumerGroup(brokers, kafkaGroupID, config)
	if err != nil {
		return nil, err
	}

	return consumerGroup, nil
}
