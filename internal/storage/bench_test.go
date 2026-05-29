package storage_test

import (
	"os"
	"testing"
	"time"

	"github.com/pavel-polunin/message-broker/internal/storage"
)

// BenchmarkWritePublish измеряет пропускную способность записи в WAL.
func BenchmarkWritePublish(b *testing.B) {
	f, _ := os.CreateTemp("", "bench_wal_*.log")
	path := f.Name()
	f.Close()
	defer os.Remove(path)

	wal, err := storage.Open(path)
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer wal.Close()

	payload := []byte("benchmark-payload")
	now := time.Now()
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := wal.WritePublish("msg-id", "dest", payload, nil, now); err != nil {
			b.Fatalf("WritePublish: %v", err)
		}
	}
}
