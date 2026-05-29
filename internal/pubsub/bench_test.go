package pubsub_test

import (
	"os"
	"testing"

	"github.com/pavel-polunin/message-broker/internal/pubsub"
	"github.com/pavel-polunin/message-broker/internal/storage"
)

func benchManager(b *testing.B) (*pubsub.Manager, func()) {
	b.Helper()
	f, _ := os.CreateTemp("", "bench_t_*.wal")
	path := f.Name()
	f.Close()
	wal, err := storage.Open(path)
	if err != nil {
		b.Fatalf("WAL: %v", err)
	}
	m := pubsub.NewManager(wal)
	return m, func() { wal.Close(); os.Remove(path) }
}

// BenchmarkFanout1 измеряет публикацию в топик с одним подписчиком.
func BenchmarkFanout1(b *testing.B) { benchFanout(b, 1) }

// BenchmarkFanout10 — fanout на 10 подписчиков (10 копий на сообщение).
func BenchmarkFanout10(b *testing.B) { benchFanout(b, 10) }

// BenchmarkFanout100 — fanout на 100 подписчиков.
func BenchmarkFanout100(b *testing.B) { benchFanout(b, 100) }

func benchFanout(b *testing.B, n int) {
	m, cleanup := benchManager(b)
	defer cleanup()
	_ = m.Create("bench")

	done := make(chan struct{})
	for i := 0; i < n; i++ {
		ch, _, _ := m.Subscribe("bench")
		go func() {
			for {
				select {
				case <-ch:
				case <-done:
					return
				}
			}
		}()
	}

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

// BenchmarkWildcardMatch измеряет стоимость wildcard-сопоставления при публикации
// в топик с многосегментным паттерном.
func BenchmarkWildcardMatch(b *testing.B) {
	m, cleanup := benchManager(b)
	defer cleanup()
	_ = m.Create("logs.#")

	ch, _, _ := m.Subscribe("logs.#")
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
		_, _ = m.Publish("logs.db.query.slow", payload, nil)
	}
	b.StopTimer()
	close(done)
}
