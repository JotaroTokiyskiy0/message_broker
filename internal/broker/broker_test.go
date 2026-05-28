package broker_test

import (
	"os"
	"testing"
	"time"

	"github.com/pavel-polunin/message-broker/internal/broker"
	"github.com/pavel-polunin/message-broker/internal/model"
	"github.com/pavel-polunin/message-broker/internal/storage"
)

func newBroker(t *testing.T) (*broker.Broker, func()) {
	t.Helper()
	f, _ := os.CreateTemp("", "broker_test_*.wal")
	path := f.Name()
	f.Close()
	wal, err := storage.Open(path)
	if err != nil {
		t.Fatalf("WAL: %v", err)
	}
	b, err := broker.New(wal)
	if err != nil {
		t.Fatalf("broker.New: %v", err)
	}
	return b, func() { wal.Close(); os.Remove(path) }
}

func TestBroker_QueuePublishSubscribeAck(t *testing.T) {
	b, cleanup := newBroker(t)
	defer cleanup()

	if err := b.CreateQueue("orders"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}

	ch, unsub, err := b.Subscribe("orders", model.DestQueue)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer unsub()

	msgID, err := b.Publish("orders", model.DestQueue, []byte("buy"), nil)
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	select {
	case msg := <-ch:
		if msg.ID != msgID {
			t.Errorf("got msg %s, want %s", msg.ID, msgID)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}

	if err := b.Acknowledge(msgID); err != nil {
		t.Fatalf("Acknowledge: %v", err)
	}

	st := b.GetStats()
	if st.TotalPublished != 1 {
		t.Errorf("TotalPublished want 1, got %d", st.TotalPublished)
	}
	if st.TotalAcked != 1 {
		t.Errorf("TotalAcked want 1, got %d", st.TotalAcked)
	}
}

func TestBroker_TopicPublishSubscribe(t *testing.T) {
	b, cleanup := newBroker(t)
	defer cleanup()

	if err := b.CreateTopic("alerts"); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	ch, unsub, err := b.Subscribe("alerts", model.DestTopic)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer unsub()

	if _, err := b.Publish("alerts", model.DestTopic, []byte("fire!"), nil); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	select {
	case msg := <-ch:
		if string(msg.Payload) != "fire!" {
			t.Errorf("unexpected payload: %s", msg.Payload)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}

func TestBroker_UnknownDestType(t *testing.T) {
	b, cleanup := newBroker(t)
	defer cleanup()

	_, err := b.Publish("x", model.DestType(99), []byte("x"), nil)
	if err != broker.ErrUnknownDestType {
		t.Errorf("expected ErrUnknownDestType, got %v", err)
	}

	_, _, err = b.Subscribe("x", model.DestType(99))
	if err != broker.ErrUnknownDestType {
		t.Errorf("Subscribe: expected ErrUnknownDestType, got %v", err)
	}
}

func TestBroker_TrackConnections(t *testing.T) {
	b, cleanup := newBroker(t)
	defer cleanup()

	b.TrackConnection(+1)
	b.TrackConnection(+1)
	b.TrackConnection(-1)

	if b.GetStats().ActiveConnections != 1 {
		t.Errorf("expected 1 connection, got %d", b.GetStats().ActiveConnections)
	}
}

func TestBroker_RecoveryFromWAL(t *testing.T) {
	f, _ := os.CreateTemp("", "broker_recovery_*.wal")
	path := f.Name()
	f.Close()
	defer os.Remove(path)

	// Публикуем, не подтверждаем
	func() {
		wal, _ := storage.Open(path)
		defer wal.Close()
		b, _ := broker.New(wal)
		_ = b.CreateQueue("jobs")
		if _, err := b.Publish("jobs", model.DestQueue, []byte("task"), nil); err != nil {
			t.Fatalf("first run Publish: %v", err)
		}
	}()

	// Перезапускаем — сообщение должно восстановиться
	wal2, _ := storage.Open(path)
	defer wal2.Close()
	b2, err := broker.New(wal2)
	if err != nil {
		t.Fatalf("second broker.New: %v", err)
	}

	ch, unsub, err := b2.Subscribe("jobs", model.DestQueue)
	if err != nil {
		t.Fatalf("Subscribe after recovery: %v", err)
	}
	defer unsub()

	select {
	case msg := <-ch:
		if string(msg.Payload) != "task" {
			t.Errorf("unexpected payload after recovery: %s", msg.Payload)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout: WAL recovery failed")
	}
}
