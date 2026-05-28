package broker

import (
	"errors"
	"sync/atomic"
	"time"

	"github.com/pavel-polunin/message-broker/internal/model"
	"github.com/pavel-polunin/message-broker/internal/pubsub"
	"github.com/pavel-polunin/message-broker/internal/queue"
	"github.com/pavel-polunin/message-broker/internal/storage"
)

var ErrUnknownDestType = errors.New("unknown destination type")

type Stats struct {
	TotalPublished    int64
	TotalAcked        int64
	ActiveConnections int32
	StartedAt         time.Time
}

type Broker struct {
	Queues  *queue.Manager
	Topics  *pubsub.Manager
	wal     *storage.WAL

	published   atomic.Int64
	acked       atomic.Int64
	connections atomic.Int32
	startedAt   time.Time
}

func New(wal *storage.WAL) (*Broker, error) {
	b := &Broker{
		Queues:    queue.NewManager(wal),
		Topics:    pubsub.NewManager(wal),
		wal:       wal,
		startedAt: time.Now(),
	}
	restored, err := wal.Recover()
	if err != nil {
		return nil, err
	}
	if len(restored) > 0 {
		b.Queues.Restore(restored)
	}
	return b, nil
}

func (b *Broker) CreateQueue(name string) error { return b.Queues.Create(name) }
func (b *Broker) CreateTopic(name string) error { return b.Topics.Create(name) }

func (b *Broker) Publish(dest string, destType model.DestType, payload []byte, headers map[string]string) (string, error) {
	var (
		msgID string
		err   error
	)
	switch destType {
	case model.DestQueue:
		msgID, err = b.Queues.Publish(dest, payload, headers)
	case model.DestTopic:
		msgID, err = b.Topics.Publish(dest, payload, headers)
	default:
		return "", ErrUnknownDestType
	}
	if err == nil {
		b.published.Add(1)
	}
	return msgID, err
}

func (b *Broker) Subscribe(dest string, destType model.DestType) (chan *model.Message, func(), error) {
	switch destType {
	case model.DestQueue:
		return b.Queues.Subscribe(dest)
	case model.DestTopic:
		return b.Topics.Subscribe(dest)
	}
	return nil, nil, ErrUnknownDestType
}

func (b *Broker) Acknowledge(msgID string) error {
	err := b.Queues.Acknowledge(msgID)
	if err == nil {
		b.acked.Add(1)
	}
	return err
}

func (b *Broker) TrackConnection(delta int32) { b.connections.Add(delta) }

func (b *Broker) GetStats() Stats {
	return Stats{
		TotalPublished:    b.published.Load(),
		TotalAcked:        b.acked.Load(),
		ActiveConnections: b.connections.Load(),
		StartedAt:         b.startedAt,
	}
}

