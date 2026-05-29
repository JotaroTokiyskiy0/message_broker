package queue_test

import (
	"os"
	"testing"

	"github.com/pavel-polunin/message-broker/internal/queue"
	"github.com/pavel-polunin/message-broker/internal/storage"
)

func benchManager(b *testing.B) (*queue.Manager, func()) {
	b.Helper()
	f, _ := os.CreateTemp("", "bench_q_*.wal")
	path := f.Name()
	f.Close()
	wal, err := storage.Open(path)
	if err != nil {
		b.Fatalf("WAL: %v", err)
	}
	m := queue.NewManager(wal)
	return m, func() { wal.Close(); os.Remove(path) }
}

// BenchmarkPublish измеряет пропускную способность публикации в очередь
// с одним активным потребителем (сквозной путь: WAL + dispatch + доставка).
func BenchmarkPublish(b *testing.B) {
	m, cleanup := benchManager(b)
	defer cleanup()
	_ = m.Create("bench")

	ch, unsub, _ := m.Subscribe("bench")
	defer unsub()

	// Потребитель, освобождающий канал, чтобы dispatch не упирался в буфер.
	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-ch:
			case <-done:
				return
			}
		}
	}()

	payload := []byte("benchmark-payload")
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := m.Publish("bench", payload, nil); err != nil {
			b.Fatalf("Publish: %v", err)
		}
	}
	b.StopTimer()
	close(done)
}

// BenchmarkPublishParallel измеряет публикацию из нескольких горутин,
// моделируя конкурентную нагрузку от множества клиентов.
func BenchmarkPublishParallel(b *testing.B) {
	m, cleanup := benchManager(b)
	defer cleanup()
	_ = m.Create("bench")

	ch, unsub, _ := m.Subscribe("bench")
	defer unsub()

	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-ch:
			case <-done:
				return
			}
		}
	}()

	payload := []byte("benchmark-payload")
	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = m.Publish("bench", payload, nil)
		}
	})
	b.StopTimer()
	close(done)
}

// BenchmarkEnqueueNoConsumer измеряет чистую стоимость постановки в очередь
// без потребителя (WAL-запись + добавление в pending).
func BenchmarkEnqueueNoConsumer(b *testing.B) {
	m, cleanup := benchManager(b)
	defer cleanup()
	_ = m.Create("bench")

	payload := []byte("benchmark-payload")
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := m.Publish("bench", payload, nil); err != nil {
			b.Fatalf("Publish: %v", err)
		}
	}
}
