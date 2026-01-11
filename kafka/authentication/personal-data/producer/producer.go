package producer

import (
	"context"
	"log"

	"github.com/segmentio/kafka-go"
)

const (
	brokerAddress = "172.19.234.142:9092"
	topic         = "personal-data-events"
	groupID       = "personal-data-service-v1"
)

type Producer struct {
	w *kafka.Writer
}

func NewProducer() *Producer {
	return &Producer{
		w: &kafka.Writer{
			Addr:     kafka.TCP(brokerAddress),
			Topic:    topic,
			Balancer: &kafka.LeastBytes{},
		},
	}
}

func (p *Producer) Stop() {
	p.w.Close()
}

func (p *Producer) ProduceMessage(ctx context.Context, msg kafka.Message) error {
	if err := p.w.WriteMessages(ctx, msg); err != nil {
		log.Printf("failed to write message: %v", err)
		return err
	}

	log.Printf("[PERSONAL-DATA] Key: %s | Message: %s", string(msg.Key), string(msg.Value))

	return nil
}
