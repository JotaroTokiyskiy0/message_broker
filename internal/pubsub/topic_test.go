package pubsub_test

import (
	"os"
	"testing"
	"time"

	"github.com/pavel-polunin/message-broker/internal/pubsub"
	"github.com/pavel-polunin/message-broker/internal/storage"
)

func newTestManager(t *testing.T) (*pubsub.Manager, func()) {
	t.Helper()
	f, _ := os.CreateTemp("", "pubsub_test_*.log")
	path := f.Name()
	f.Close()
	wal, _ := storage.Open(path)
	return pubsub.NewManager(wal), func() {
		wal.Close()
		os.Remove(path)
	}
}

func TestTopic_Fanout(t *testing.T) {
	m, cleanup := newTestManager(t)
	defer cleanup()
	_ = m.Create("events")

	ch1, unsub1, _ := m.Subscribe("events")
	ch2, unsub2, _ := m.Subscribe("events")
	defer unsub1()
	defer unsub2()

	if _, err := m.Publish("events", []byte("tick"), nil); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	got1, got2 := false, false
	deadline := time.After(500 * time.Millisecond)
	for !got1 || !got2 {
		select {
		case <-ch1:
			got1 = true
		case <-ch2:
			got2 = true
		case <-deadline:
			t.Fatalf("fanout incomplete: ch1=%v ch2=%v", got1, got2)
		}
	}
}

func TestTopic_WildcardStar(t *testing.T) {
	m, cleanup := newTestManager(t)
	defer cleanup()
	_ = m.Create("orders.*.created")

	ch, unsub, _ := m.Subscribe("orders.*.created")
	defer unsub()

	if _, err := m.Publish("orders.123.created", []byte("order"), nil); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	select {
	case msg := <-ch:
		if string(msg.Payload) != "order" {
			t.Errorf("unexpected payload: %s", msg.Payload)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timeout on wildcard * match")
	}
}

func TestTopic_WildcardHash(t *testing.T) {
	m, cleanup := newTestManager(t)
	defer cleanup()
	_ = m.Create("logs.#")

	ch, unsub, _ := m.Subscribe("logs.#")
	defer unsub()

	destinations := []string{"logs.info", "logs.error.db", "logs.warn.http.timeout"}
	for _, dest := range destinations {
		if _, err := m.Publish(dest, []byte(dest), nil); err != nil {
			t.Fatalf("Publish %s: %v", dest, err)
		}
	}

	received := 0
	deadline := time.After(500 * time.Millisecond)
	for received < 3 {
		select {
		case <-ch:
			received++
		case <-deadline:
			t.Fatalf("expected 3 messages, got %d", received)
		}
	}
}

func TestTopic_NoMatch(t *testing.T) {
	m, cleanup := newTestManager(t)
	defer cleanup()
	_ = m.Create("payments")

	_, err := m.Publish("invoices", []byte("x"), nil)
	if err != pubsub.ErrTopicNotFound {
		t.Errorf("expected ErrTopicNotFound, got %v", err)
	}
}
