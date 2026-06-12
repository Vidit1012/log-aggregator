package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/segmentio/kafka-go"
)

type LogEntry struct {
	ID          string    `json:"id"`
	ServiceName string    `json:"service_name"`
	Level       string    `json:"level"`
	Message     string    `json:"message"`
	Timestamp   time.Time `json:"timestamp"`
}

type store struct {
	mu      sync.RWMutex
	entries []LogEntry
}

func (s *store) add(e LogEntry) {
	s.mu.Lock()
	s.entries = append(s.entries, e)
	s.mu.Unlock()
}

func (s *store) query(service, level string) []LogEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]LogEntry, 0)
	for _, e := range s.entries {
		if service != "" && !strings.EqualFold(e.ServiceName, service) {
			continue
		}
		if level != "" && !strings.EqualFold(e.Level, level) {
			continue
		}
		out = append(out, e)
	}
	return out
}

func (s *store) count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.entries)
}

var (
	logsReceived = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "log_api_logs_received_total",
		Help: "Total log entries received from Kafka.",
	}, []string{"service", "level"})

	processingLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "log_api_processing_duration_seconds",
		Help:    "Kafka message processing latency.",
		Buckets: prometheus.DefBuckets,
	})

	logsInStore = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "log_api_logs_in_store",
		Help: "Current log count in memory.",
	})

	httpRequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "log_api_http_request_duration_seconds",
		Help:    "HTTP request latency.",
		Buckets: prometheus.DefBuckets,
	}, []string{"path"})
)

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func withMetrics(path string, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		h(w, r)
		httpRequestDuration.WithLabelValues(path).Observe(time.Since(start).Seconds())
	}
}

func main() {
	kafkaBroker := getEnv("KAFKA_BROKER", "localhost:9092")
	kafkaTopic := getEnv("KAFKA_TOPIC", "logs")
	kafkaGroup := getEnv("KAFKA_GROUP", "log-api")
	apiPort := getEnv("API_PORT", "8080")

	s := &store{entries: make([]LogEntry, 0, 1024)}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{kafkaBroker},
		Topic:          kafkaTopic,
		GroupID:        kafkaGroup,
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: time.Second,
		StartOffset:    kafka.FirstOffset,
	})

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	go func() {
		defer reader.Close()
		for {
			msg, err := reader.FetchMessage(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("kafka fetch error: %v", err)
				continue
			}
			start := time.Now()
			var entry LogEntry
			if err := json.Unmarshal(msg.Value, &entry); err == nil {
				s.add(entry)
				logsReceived.WithLabelValues(entry.ServiceName, entry.Level).Inc()
				logsInStore.Set(float64(s.count()))
				processingLatency.Observe(time.Since(start).Seconds())
			}
			_ = reader.CommitMessages(ctx, msg)
		}
	}()

	mux := http.NewServeMux()

	mux.HandleFunc("/logs", withMetrics("/logs", func(w http.ResponseWriter, r *http.Request) {
		service := r.URL.Query().Get("service")
		level := r.URL.Query().Get("level")
		entries := s.query(service, level)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(entries)
	}))

	mux.Handle("/metrics", promhttp.Handler())

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	srv := &http.Server{Addr: ":" + apiPort, Handler: mux}

	go func() {
		<-ctx.Done()
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutCancel()
		_ = srv.Shutdown(shutCtx)
	}()

	log.Printf("REST API listening on :%s (/logs, /metrics, /health)", apiPort)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("HTTP server error: %v", err)
	}
}
