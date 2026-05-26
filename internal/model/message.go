package model

import "time"

type DestType uint8

const (
	DestQueue DestType = iota + 1
	DestTopic
)

type Message struct {
	ID              string
	Destination     string
	DestType        DestType
	Payload         []byte
	Headers         map[string]string
	PublishedAt     time.Time
	DeliveryAttempt int32
}
