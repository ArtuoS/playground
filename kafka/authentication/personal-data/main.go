package main

import (
	"context"
	"personal-data/container"
	"personal-data/producer"

	"github.com/segmentio/kafka-go"
)

func main() {
	producer := producer.NewProducer()
	container.NewContainer(producer)

	producer.ProduceMessage(context.Background(), kafka.Message{
		Key:   []byte("1"),
		Value: []byte("Processo de dados pessoais concluído."),
	})

	producer.ProduceMessage(context.Background(), kafka.Message{
		Key:   []byte("2"),
		Value: []byte("Processo de dados pessoais concluído."),
	})

	producer.ProduceMessage(context.Background(), kafka.Message{
		Key:   []byte("3"),
		Value: []byte("Processo de dados pessoais concluído."),
	})
}
