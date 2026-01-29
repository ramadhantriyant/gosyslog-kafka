package consumer

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func (c *Consumer) Run(ctx context.Context, client *kgo.Client) {
	close(c.ready)

	for {
		fetches := client.PollFetches(ctx)

		if ctx.Err() != nil {
			return
		}

		if errs := fetches.Errors(); len(errs) > 0 {
			for _, err := range errs {
				log.Printf("Consumer error: topic=%s partition=%d err=%v", err.Topic, err.Partition, err.Err)
			}
		}

		fetches.EachRecord(func(r *kgo.Record) {
			processMessage(r)
			client.MarkCommitRecords(r)
		})
	}
}

func (c *Consumer) SendReady() chan struct{} {
	return c.ready
}

func processMessage(record *kgo.Record) {
	fmt.Println(string(record.Value))
	time.Sleep(time.Millisecond * 250)
}
