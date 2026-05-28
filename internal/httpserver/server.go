package httpserver

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/pavel-polunin/message-broker/internal/broker"
)

type Server struct {
	b    *broker.Broker
	mux  *http.ServeMux
}

func New(b *broker.Broker) *Server {
	s := &Server{b: b, mux: http.NewServeMux()}
	s.mux.HandleFunc("/health", s.health)
	s.mux.HandleFunc("/metrics", s.metrics)
	s.mux.HandleFunc("/queues", s.queues)
	s.mux.HandleFunc("/topics", s.topics)
	s.mux.Handle("/", http.FileServer(http.Dir("web/static")))
	return s
}

func (s *Server) Handler() http.Handler { return s.mux }

type healthResponse struct {
	Status string `json:"status"`
	Uptime string `json:"uptime"`
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	st := s.b.GetStats()
	writeJSON(w, healthResponse{
		Status: "ok",
		Uptime: time.Since(st.StartedAt).Round(time.Second).String(),
	})
}

type metricsResponse struct {
	TotalPublished    int64   `json:"total_published"`
	TotalAcked        int64   `json:"total_acked"`
	ActiveConnections int32   `json:"active_connections"`
	ThroughputPerSec  float64 `json:"throughput_per_sec"`
	UptimeSeconds     float64 `json:"uptime_seconds"`
}

func (s *Server) metrics(w http.ResponseWriter, _ *http.Request) {
	st := s.b.GetStats()
	uptime := time.Since(st.StartedAt).Seconds()
	var throughput float64
	if uptime > 0 {
		throughput = float64(st.TotalPublished) / uptime
	}
	writeJSON(w, metricsResponse{
		TotalPublished:    st.TotalPublished,
		TotalAcked:        st.TotalAcked,
		ActiveConnections: st.ActiveConnections,
		ThroughputPerSec:  throughput,
		UptimeSeconds:     uptime,
	})
}

func (s *Server) queues(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, s.b.Queues.List())
}

func (s *Server) topics(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, s.b.Topics.List())
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
