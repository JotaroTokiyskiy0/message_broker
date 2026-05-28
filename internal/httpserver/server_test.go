package httpserver_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/pavel-polunin/message-broker/internal/broker"
	"github.com/pavel-polunin/message-broker/internal/httpserver"
	"github.com/pavel-polunin/message-broker/internal/model"
	"github.com/pavel-polunin/message-broker/internal/storage"
)

func newServer(t *testing.T) (*httpserver.Server, func()) {
	t.Helper()
	f, _ := os.CreateTemp("", "http_test_*.wal")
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
	return httpserver.New(b), func() { wal.Close(); os.Remove(path) }
}

func get(t *testing.T, handler http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	return rr
}

func TestHealth(t *testing.T) {
	srv, cleanup := newServer(t)
	defer cleanup()

	rr := get(t, srv.Handler(), "/health")
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d", rr.Code)
	}
	var resp map[string]string
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp["status"] != "ok" {
		t.Errorf("status field = %q, want ok", resp["status"])
	}
	if _, ok := resp["uptime"]; !ok {
		t.Error("missing uptime field")
	}
}

func TestMetrics(t *testing.T) {
	srv, cleanup := newServer(t)
	defer cleanup()

	rr := get(t, srv.Handler(), "/metrics")
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d", rr.Code)
	}
	var resp map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	for _, key := range []string{"total_published", "total_acked", "active_connections", "throughput_per_sec", "uptime_seconds"} {
		if _, ok := resp[key]; !ok {
			t.Errorf("missing field %q", key)
		}
	}
}

func TestQueues(t *testing.T) {
	f, _ := os.CreateTemp("", "http_queues_*.wal")
	path := f.Name()
	f.Close()
	defer os.Remove(path)

	wal, _ := storage.Open(path)
	defer wal.Close()
	b, _ := broker.New(wal)
	_ = b.CreateQueue("alpha")

	srv := httpserver.New(b)
	rr := get(t, srv.Handler(), "/queues")
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d", rr.Code)
	}
	var resp []map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(resp) != 1 {
		t.Fatalf("expected 1 queue, got %d", len(resp))
	}
	if resp[0]["Name"] != "alpha" {
		t.Errorf("queue name = %v, want alpha", resp[0]["Name"])
	}
}

func TestTopics(t *testing.T) {
	f, _ := os.CreateTemp("", "http_topics_*.wal")
	path := f.Name()
	f.Close()
	defer os.Remove(path)

	wal, _ := storage.Open(path)
	defer wal.Close()
	b, _ := broker.New(wal)
	_ = b.CreateTopic("events")

	srv := httpserver.New(b)
	rr := get(t, srv.Handler(), "/topics")
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d", rr.Code)
	}
	var resp []map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(resp) != 1 {
		t.Fatalf("expected 1 topic, got %d", len(resp))
	}
	if resp[0]["Name"] != "events" {
		t.Errorf("topic name = %v, want events", resp[0]["Name"])
	}
}

func TestMetricsAfterPublish(t *testing.T) {
	f, _ := os.CreateTemp("", "http_metrics_*.wal")
	path := f.Name()
	f.Close()
	defer os.Remove(path)

	wal, _ := storage.Open(path)
	defer wal.Close()
	b, _ := broker.New(wal)
	_ = b.CreateQueue("q")

	ch, unsub, _ := b.Subscribe("q", model.DestQueue)
	defer unsub()

	msgID, _ := b.Publish("q", model.DestQueue, []byte("x"), nil)
	<-ch
	_ = b.Acknowledge(msgID)

	srv := httpserver.New(b)
	rr := get(t, srv.Handler(), "/metrics")
	var resp map[string]any
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)

	if resp["total_published"].(float64) != 1 {
		t.Errorf("total_published = %v, want 1", resp["total_published"])
	}
	if resp["total_acked"].(float64) != 1 {
		t.Errorf("total_acked = %v, want 1", resp["total_acked"])
	}
}
