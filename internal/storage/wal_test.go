package storage_test

import (
	"os"
	"testing"
	"time"

	"github.com/pavel-polunin/message-broker/internal/storage"
)

func TestWAL_WriteAndRecover(t *testing.T) {
	f, _ := os.CreateTemp("", "wal_test_*.log")
	path := f.Name()
	f.Close()
	defer os.Remove(path)

	wal, err := storage.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	_ = wal.WritePublish("msg-1", "orders", []byte(`{"item":"book"}`), nil, now)
	_ = wal.WritePublish("msg-2", "orders", []byte(`{"item":"pen"}`), nil, now)
	_ = wal.WriteAck("msg-1")
	wal.Close()

	// Повторно открываем и восстанавливаем
	wal2, err := storage.Open(path)
	if err != nil {
		t.Fatalf("Open again: %v", err)
	}
	defer wal2.Close()

	restored, err := wal2.Recover()
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}

	if len(restored) != 1 {
		t.Fatalf("expected 1 restored message, got %d", len(restored))
	}
	if restored[0].MessageID != "msg-2" {
		t.Errorf("expected msg-2, got %s", restored[0].MessageID)
	}
	if restored[0].Destination != "orders" {
		t.Errorf("expected destination 'orders', got %s", restored[0].Destination)
	}
}

func TestWAL_EmptyRecover(t *testing.T) {
	f, _ := os.CreateTemp("", "wal_empty_*.log")
	path := f.Name()
	f.Close()
	defer os.Remove(path)

	wal, _ := storage.Open(path)
	defer wal.Close()

	restored, err := wal.Recover()
	if err != nil {
		t.Fatalf("Recover on empty: %v", err)
	}
	if len(restored) != 0 {
		t.Errorf("expected 0, got %d", len(restored))
	}
}

func TestWAL_AllAcked(t *testing.T) {
	f, _ := os.CreateTemp("", "wal_allacked_*.log")
	path := f.Name()
	f.Close()
	defer os.Remove(path)

	wal, _ := storage.Open(path)
	now := time.Now()
	for _, id := range []string{"a", "b", "c"} {
		_ = wal.WritePublish(id, "q", []byte("x"), nil, now)
		_ = wal.WriteAck(id)
	}
	wal.Close()

	wal2, _ := storage.Open(path)
	defer wal2.Close()
	restored, _ := wal2.Recover()
	if len(restored) != 0 {
		t.Errorf("all acked, expected 0, got %d", len(restored))
	}
}
