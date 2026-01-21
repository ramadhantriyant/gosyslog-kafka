package consumer

type Consumer struct {
	ready chan struct{}
}

func NewConsumer() *Consumer {
	return &Consumer{
		ready: make(chan struct{}),
	}
}
