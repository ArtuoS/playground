package consumer

import (
	"context"
	"log"
	"password/container"

	"github.com/segmentio/kafka-go"
)

const (
	brokerAddress = "172.19.234.142:9092"
	topic         = "document-scan-events"
	groupID       = "password-service-v1"
)

type Consumer struct {
	r *kafka.Reader
}

func NewConsumer() *Consumer {
	return &Consumer{
		r: kafka.NewReader(kafka.ReaderConfig{
			Brokers:  []string{brokerAddress},
			GroupID:  groupID,
			Topic:    topic,
			MinBytes: 10e3,
			MaxBytes: 10e6,
		}),
	}
}

func (c *Consumer) Stop() {
	c.r.Close()
}

func (c *Consumer) ReadMessages(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
			msg, err := c.r.ReadMessage(ctx)
			if err != nil {
				log.Printf("error reading message: %v", err)
				continue
			}

			log.Printf("[PASSWORD | %s] [RECEBENDO] Key: %s | Message: %s", c.r.Config().Topic, string(msg.Key), string(msg.Value))

			container.GetProducer().ProduceMessage(context.Background(), kafka.Message{
				Key:   msg.Key,
				Value: []byte("Processo de criação de senha concluído."),
			})
		}
	}
}
