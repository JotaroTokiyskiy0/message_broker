package pubsub

import (
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/pavel-polunin/message-broker/internal/model"
	"github.com/pavel-polunin/message-broker/internal/storage"
)

var ErrTopicNotFound = errors.New("topic not found")

type subscriber struct {
	id string
	ch chan *model.Message
}

// Topic — именованный топик pub/sub.
type Topic struct {
	name string
	mu   sync.RWMutex
	subs []*subscriber
}

func newTopic(name string) *Topic {
	return &Topic{name: name}
}

func (t *Topic) subscribe() (chan *model.Message, func()) {
	sub := &subscriber{
		id: uuid.NewString(),
		ch: make(chan *model.Message, 64),
	}
	t.mu.Lock()
	t.subs = append(t.subs, sub)
	t.mu.Unlock()

	return sub.ch, func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		for i, s := range t.subs {
			if s.id == sub.id {
				t.subs = append(t.subs[:i], t.subs[i+1:]...)
				close(s.ch)
				return
			}
		}
	}
}

// publish рассылает копию сообщения всем подписчикам (fanout).
func (t *Topic) publish(msg *model.Message) {
	t.mu.RLock()
	subs := make([]*subscriber, len(t.subs))
	copy(subs, t.subs)
	t.mu.RUnlock()

	for _, s := range subs {
		delivered := *msg
		delivered.DeliveryAttempt = 1
		select {
		case s.ch <- &delivered:
		default:
		}
	}
}

func (t *Topic) subscriberCount() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.subs)
}

// ── Manager ────────────────────────────────────────────────────────────────────

type Manager struct {
	mu     sync.RWMutex
	topics map[string]*Topic
	wal    *storage.WAL
}

func NewManager(wal *storage.WAL) *Manager {
	return &Manager{
		topics: make(map[string]*Topic),
		wal:    wal,
	}
}

func (m *Manager) Create(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.topics[name]; !exists {
		m.topics[name] = newTopic(name)
	}
	return nil
}

func (m *Manager) Publish(destination string, payload []byte, headers map[string]string) (string, error) {
	m.mu.RLock()
	matched := m.matchTopics(destination)
	m.mu.RUnlock()

	if len(matched) == 0 {
		return "", ErrTopicNotFound
	}

	msgID := uuid.NewString()
	if err := m.wal.WritePublish(msgID, destination, payload, headers, time.Now()); err != nil {
		return "", err
	}
	_ = m.wal.WriteAck(msgID)

	msg := &model.Message{
		ID:          msgID,
		Destination: destination,
		DestType:    model.DestTopic,
		Payload:     payload,
		Headers:     headers,
		PublishedAt: time.Now(),
	}
	for _, t := range matched {
		t.publish(msg)
	}
	return msgID, nil
}

func (m *Manager) Subscribe(pattern string) (chan *model.Message, func(), error) {
	m.mu.RLock()
	t, ok := m.topics[pattern]
	m.mu.RUnlock()
	if !ok {
		m.mu.Lock()
		t, ok = m.topics[pattern]
		if !ok {
			t = newTopic(pattern)
			m.topics[pattern] = t
		}
		m.mu.Unlock()
	}
	ch, unsub := t.subscribe()
	return ch, unsub, nil
}

type TopicInfo struct {
	Name        string
	Subscribers int
}

func (m *Manager) List() []TopicInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]TopicInfo, 0, len(m.topics))
	for name, t := range m.topics {
		out = append(out, TopicInfo{Name: name, Subscribers: t.subscriberCount()})
	}
	return out
}

// matchTopics возвращает топики, чьё имя совпадает с destination.
// Поддерживаются wildcard-символы: * (один сегмент), # (любое количество сегментов).
func (m *Manager) matchTopics(destination string) []*Topic {
	var matched []*Topic
	for name, t := range m.topics {
		if topicMatches(name, destination) {
			matched = append(matched, t)
		}
	}
	return matched
}

// topicMatches проверяет совпадение destination с паттерном топика.
func topicMatches(pattern, destination string) bool {
	pp := strings.Split(pattern, ".")
	dp := strings.Split(destination, ".")
	return matchSegments(pp, dp)
}

func matchSegments(pattern, dest []string) bool {
	if len(pattern) == 0 {
		return len(dest) == 0
	}
	if pattern[0] == "#" {
		for i := 0; i <= len(dest); i++ {
			if matchSegments(pattern[1:], dest[i:]) {
				return true
			}
		}
		return false
	}
	if len(dest) == 0 {
		return false
	}
	if pattern[0] == "*" || pattern[0] == dest[0] {
		return matchSegments(pattern[1:], dest[1:])
	}
	return false
}
