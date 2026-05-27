package queue

import (
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/pavel-polunin/message-broker/internal/model"
	"github.com/pavel-polunin/message-broker/internal/storage"
)

const defaultAckTimeout = 30 * time.Second

var (
	ErrQueueNotFound   = errors.New("queue not found")
	ErrNoConsumers     = errors.New("no active consumers")
	ErrMessageNotFound = errors.New("message not found in unacked")
)

type unackedEntry struct {
	msg       *model.Message
	deliverAt time.Time
	timer     *time.Timer
}

type consumer struct {
	ch chan *model.Message
}

// Queue — именованная очередь point-to-point.
type Queue struct {
	name       string
	wal        *storage.WAL
	mu         sync.Mutex
	pending    []*model.Message
	unacked    map[string]*unackedEntry
	consumers  []*consumer
	nextIdx    int
	ackTimeout time.Duration
}

func newQueue(name string, wal *storage.WAL) *Queue {
	return &Queue{
		name:       name,
		wal:        wal,
		unacked:    make(map[string]*unackedEntry),
		ackTimeout: defaultAckTimeout,
	}
}

// Enqueue добавляет сообщение в очередь и пытается немедленно доставить его.
func (q *Queue) Enqueue(msg *model.Message) error {
	if err := q.wal.WritePublish(msg.ID, msg.Destination, msg.Payload, msg.Headers, msg.PublishedAt); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.pending = append(q.pending, msg)
	q.dispatch()
	return nil
}

// Subscribe регистрирует потребителя и возвращает канал для получения сообщений.
func (q *Queue) Subscribe() chan *model.Message {
	ch := make(chan *model.Message, 64)
	q.mu.Lock()
	q.consumers = append(q.consumers, &consumer{ch: ch})
	q.dispatch()
	q.mu.Unlock()
	return ch
}

// Unsubscribe удаляет потребителя (при разрыве соединения).
func (q *Queue) Unsubscribe(ch chan *model.Message) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for i, c := range q.consumers {
		if c.ch == ch {
			q.consumers = append(q.consumers[:i], q.consumers[i+1:]...)
			if q.nextIdx >= len(q.consumers) {
				q.nextIdx = 0
			}
			close(ch)
			return
		}
	}
}

// Acknowledge подтверждает доставку сообщения.
func (q *Queue) Acknowledge(msgID string) error {
	q.mu.Lock()
	entry, ok := q.unacked[msgID]
	if !ok {
		q.mu.Unlock()
		return ErrMessageNotFound
	}
	entry.timer.Stop()
	delete(q.unacked, msgID)
	q.mu.Unlock()

	return q.wal.WriteAck(msgID)
}

// dispatch пытается отправить pending-сообщения потребителям по round-robin.
// Должна вызываться под q.mu.
func (q *Queue) dispatch() {
	for len(q.pending) > 0 && len(q.consumers) > 0 {
		msg := q.pending[0]
		q.pending = q.pending[1:]

		c := q.consumers[q.nextIdx%len(q.consumers)]
		q.nextIdx = (q.nextIdx + 1) % len(q.consumers)

		// Отправляем копию — потребитель владеет своим экземпляром,
		// оригинал остаётся в unacked для возможного retry.
		delivered := *msg
		delivered.DeliveryAttempt++
		select {
		case c.ch <- &delivered:
			q.scheduleRetry(msg)
		default:
			q.pending = append([]*model.Message{msg}, q.pending...)
			return
		}
	}
}

// scheduleRetry запускает таймер повторной доставки. Должна вызываться под q.mu.
func (q *Queue) scheduleRetry(msg *model.Message) {
	entry := &unackedEntry{
		msg:       msg,
		deliverAt: time.Now().Add(q.ackTimeout),
	}
	entry.timer = time.AfterFunc(q.ackTimeout, func() {
		q.mu.Lock()
		defer q.mu.Unlock()
		if _, stillUnacked := q.unacked[msg.ID]; !stillUnacked {
			return
		}
		delete(q.unacked, msg.ID)
		msg.DeliveryAttempt++ // фиксируем число прошедших попыток в оригинале
		q.pending = append([]*model.Message{msg}, q.pending...)
		q.dispatch()
	})
	q.unacked[msg.ID] = entry
}

// Stats возвращает метрики очереди.
func (q *Queue) Stats() (pending, unacked, consumers int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.pending), len(q.unacked), len(q.consumers)
}

// ── Manager ────────────────────────────────────────────────────────────────────

// Manager управляет набором именованных очередей.
type Manager struct {
	mu     sync.RWMutex
	queues map[string]*Queue
	wal    *storage.WAL
}

func NewManager(wal *storage.WAL) *Manager {
	return &Manager{
		queues: make(map[string]*Queue),
		wal:    wal,
	}
}

// SetAckTimeout задаёт таймаут подтверждения для конкретной очереди.
// Используется в тестах для ускорения проверки retry-логики.
func (m *Manager) SetAckTimeout(name string, d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	q, ok := m.queues[name]
	if !ok {
		q = newQueue(name, m.wal)
		m.queues[name] = q
	}
	q.ackTimeout = d
}

func (m *Manager) Create(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.queues[name]; exists {
		return nil // идемпотентно
	}
	m.queues[name] = newQueue(name, m.wal)
	return nil
}

func (m *Manager) Publish(destination string, payload []byte, headers map[string]string) (string, error) {
	m.mu.RLock()
	q, ok := m.queues[destination]
	m.mu.RUnlock()
	if !ok {
		return "", ErrQueueNotFound
	}

	msg := &model.Message{
		ID:          uuid.NewString(),
		Destination: destination,
		DestType:    model.DestQueue,
		Payload:     payload,
		Headers:     headers,
		PublishedAt: time.Now(),
	}
	return msg.ID, q.Enqueue(msg)
}

func (m *Manager) Subscribe(name string) (chan *model.Message, func(), error) {
	m.mu.RLock()
	q, ok := m.queues[name]
	m.mu.RUnlock()
	if !ok {
		return nil, nil, ErrQueueNotFound
	}
	ch := q.Subscribe()
	return ch, func() { q.Unsubscribe(ch) }, nil
}

func (m *Manager) Acknowledge(msgID string) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, q := range m.queues {
		if err := q.Acknowledge(msgID); err == nil {
			return nil
		}
	}
	return ErrMessageNotFound
}

// Restore загружает неподтверждённые сообщения из WAL при старте.
func (m *Manager) Restore(msgs []storage.RestoredMessage) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, rm := range msgs {
		q, ok := m.queues[rm.Destination]
		if !ok {
			q = newQueue(rm.Destination, m.wal)
			m.queues[rm.Destination] = q
		}
		msg := &model.Message{
			ID:          rm.MessageID,
			Destination: rm.Destination,
			DestType:    model.DestQueue,
			Payload:     rm.Payload,
			Headers:     rm.Headers,
			PublishedAt: rm.PublishedAt,
		}
		q.pending = append(q.pending, msg)
	}
}

type QueueInfo struct {
	Name      string
	Pending   int
	Unacked   int
	Consumers int
}

func (m *Manager) List() []QueueInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]QueueInfo, 0, len(m.queues))
	for name, q := range m.queues {
		p, u, c := q.Stats()
		out = append(out, QueueInfo{Name: name, Pending: p, Unacked: u, Consumers: c})
	}
	return out
}
