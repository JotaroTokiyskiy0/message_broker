package queue_test

import (
	"os"
	"testing"
	"time"

	"github.com/pavel-polunin/message-broker/internal/queue"
	"github.com/pavel-polunin/message-broker/internal/storage"
)

// newTestManagerWithTimeout создаёт Manager с заданным ACK-таймаутом.
// Используем внутренний хак — SetAckTimeout через reflect недоступен,
// поэтому тестируем retry через публичный интерфейс с реальным ожиданием.
func TestQueue_RetryOnAckTimeout(t *testing.T) {
	if testing.Short() {
		t.Skip("пропускаем в -short: ждёт реального таймаута")
	}

	f, _ := os.CreateTemp("", "retry_test_*.log")
	path := f.Name()
	f.Close()
	defer os.Remove(path)

	wal, _ := storage.Open(path)
	defer wal.Close()

	m := queue.NewManager(wal)
	m.SetAckTimeout("retry-q", 200*time.Millisecond)
	_ = m.Create("retry-q")

	ch, unsub, _ := m.Subscribe("retry-q")
	defer unsub()

	msgID, _ := m.Publish("retry-q", []byte("hello"), nil)

	// Получаем первую доставку
	var first *struct{ ID string; Attempt int32 }
	select {
	case msg := <-ch:
		first = &struct{ ID string; Attempt int32 }{msg.ID, msg.DeliveryAttempt}
	case <-time.After(time.Second):
		t.Fatal("timeout: first delivery")
	}

	if first.ID != msgID {
		t.Fatalf("unexpected msgID: %s", first.ID)
	}
	if first.Attempt != 1 {
		t.Errorf("expected attempt 1, got %d", first.Attempt)
	}

	// НЕ подтверждаем — ждём retry
	select {
	case msg := <-ch:
		if msg.ID != msgID {
			t.Fatalf("retry: unexpected msgID: %s", msg.ID)
		}
		if msg.DeliveryAttempt != 2 {
			t.Errorf("expected attempt 2, got %d", msg.DeliveryAttempt)
		}
		// Теперь подтверждаем
		if err := m.Acknowledge(msgID); err != nil {
			t.Fatalf("Ack after retry: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout: retry not delivered")
	}
}
