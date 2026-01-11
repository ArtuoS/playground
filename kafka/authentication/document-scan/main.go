package main

import (
	"context"
	"document-scan/consumer"
	"document-scan/container"
	"document-scan/producer"
)

func main() {
	producer := producer.NewProducer()
	consumer := consumer.NewConsumer()
	container.NewContainer(producer)

	consumer.ReadMessages(context.Background())
}
