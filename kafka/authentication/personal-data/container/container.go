package container

import "personal-data/producer"

var container Container

type Container struct {
	Producer *producer.Producer
}

func NewContainer(producer *producer.Producer) {
	container = Container{
		Producer: producer,
	}
}
