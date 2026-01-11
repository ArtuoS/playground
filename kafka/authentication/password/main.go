package main

import (
	"context"
	"password/consumer"
	"password/container"
	"password/producer"
)

func main() {
	producer := producer.NewProducer()
	container.NewContainer(producer)

	documentScanConsumer := consumer.NewConsumer()
	documentScanConsumer.ReadMessages(context.Background())
}
