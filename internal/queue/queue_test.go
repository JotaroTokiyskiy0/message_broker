package queue_test

import (
	"os"
	"testing"
	"time"

	"github.com/pavel-polunin/message-broker/internal/queue"
	"github.com/pavel-polunin/message-broker/internal/storage"
)

func newTestManager(t *testing.T) (*queue.Manager, func()) {
	t.Helper()
	f, _ := os.CreateTemp("", "queue_test_*.log")
	path := f.Name()
	f.Close()
	wal, err := storage.Open(path)
	if err != nil {
		t.Fatalf("Open WAL: %v", err)
	}
	return queue.NewManager(wal), func() {
		wal.Close()
		os.Remove(path)
	}
}

func TestQueue_PublishSubscribeAck(t *testing.T) {
	m, cleanup := newTestManager(t)
	defer cleanup()

	if err := m.Create("tasks"); err != nil {
		t.Fatalf("Create: %v", err)
	}

	ch, unsub, err := m.Subscribe("tasks")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer unsub()

	msgID, err := m.Publish("tasks", []byte("hello"), nil)
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	select {
	case msg := <-ch:
		if msg.ID != msgID {
			t.Errorf("expected msgID %s, got %s", msgID, msg.ID)
		}
		if string(msg.Payload) != "hello" {
			t.Errorf("unexpected payload: %s", msg.Payload)
		}
		if msg.DeliveryAttempt != 1 {
			t.Errorf("expected attempt 1, got %d", msg.DeliveryAttempt)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for message")
	}

	if err := m.Acknowledge(msgID); err != nil {
		t.Fatalf("Ack: %v", err)
	}
}

func TestQueue_RoundRobin(t *testing.T) {
	m, cleanup := newTestManager(t)
	defer cleanup()
	_ = m.Create("rr")

	ch1, unsub1, _ := m.Subscribe("rr")
	ch2, unsub2, _ := m.Subscribe("rr")
	defer unsub1()
	defer unsub2()

	for i := 0; i < 4; i++ {
		if _, err := m.Publish("rr", []byte("msg"), nil); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}

	count1, count2 := 0, 0
	deadline := time.After(500 * time.Millisecond)
	total := 0
	for total < 4 {
		select {
		case <-ch1:
			count1++
			total++
		case <-ch2:
			count2++
			total++
		case <-deadline:
			t.Fatalf("timeout: received only %d/4 messages", total)
		}
	}

	if count1 != 2 || count2 != 2 {
		t.Errorf("expected 2/2 round-robin distribution, got %d/%d", count1, count2)
	}
}

func TestQueue_PublishNoConsumers_ThenSubscribe(t *testing.T) {
	m, cleanup := newTestManager(t)
	defer cleanup()
	_ = m.Create("delayed")

	msgID, _ := m.Publish("delayed", []byte("buffered"), nil)

	ch, unsub, _ := m.Subscribe("delayed")
	defer unsub()

	select {
	case msg := <-ch:
		if msg.ID != msgID {
			t.Errorf("expected %s, got %s", msgID, msg.ID)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout: buffered message not delivered after subscribe")
	}
}

func TestQueue_NotFound(t *testing.T) {
	m, cleanup := newTestManager(t)
	defer cleanup()

	_, err := m.Publish("nonexistent", []byte("x"), nil)
	if err != queue.ErrQueueNotFound {
		t.Errorf("expected ErrQueueNotFound, got %v", err)
	}
}
