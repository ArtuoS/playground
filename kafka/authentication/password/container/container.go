package container

import (
	"password/producer"
)

var container Container

type Container struct {
	Producer *producer.Producer
}

func NewContainer(producer *producer.Producer) {
	container = Container{
		Producer: producer,
	}
}

func GetProducer() *producer.Producer {
	return container.Producer
}
