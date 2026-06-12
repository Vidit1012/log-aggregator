package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/segmentio/kafka-go"
)

var globalStore = NewStore()

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func handleLogs(w http.ResponseWriter, r *http.Request) {
	service := r.URL.Query().Get("service")
	level := r.URL.Query().Get("level")
	entries := globalStore.Query(service, level)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(entries)
}

func main() {
	kafkaBroker := getEnv("KAFKA_BROKER", "localhost:9092")
	kafkaTopic := getEnv("KAFKA_TOPIC", "logs")
	kafkaGroup := getEnv("KAFKA_GROUP", "log-consumer")
	metricsPort := getEnv("METRICS_PORT", "2112")
	apiPort := getEnv("API_PORT", "8080")

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{kafkaBroker},
		Topic:          kafkaTopic,
		GroupID:        kafkaGroup,
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: time.Second,
		StartOffset:    kafka.FirstOffset,
	})
	defer reader.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("/logs", handleLogs)
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	go func() {
		log.Printf("HTTP server on :%s (/logs, /metrics, /health)", apiPort)
		if err := http.ListenAndServe(":"+apiPort, mux); err != nil {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	// separate metrics-only port for Prometheus scrape (optional)
	if metricsPort != apiPort {
		metricsMux := http.NewServeMux()
		metricsMux.Handle("/metrics", promhttp.Handler())
		go func() {
			log.Printf("metrics-only endpoint on :%s/metrics", metricsPort)
			_ = http.ListenAndServe(":"+metricsPort, metricsMux)
		}()
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	log.Printf("consumer started (broker: %s, topic: %s, group: %s)", kafkaBroker, kafkaTopic, kafkaGroup)

	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			log.Printf("fetch error: %v", err)
			continue
		}

		start := time.Now()

		var entry LogEntry
		if err := json.Unmarshal(msg.Value, &entry); err != nil {
			log.Printf("unmarshal error: %v", err)
			_ = reader.CommitMessages(ctx, msg)
			continue
		}

		globalStore.Add(entry)
		logsReceivedTotal.WithLabelValues(entry.ServiceName, entry.Level).Inc()
		logsInStore.Set(float64(globalStore.Count()))
		processingDuration.Observe(time.Since(start).Seconds())

		if err := reader.CommitMessages(ctx, msg); err != nil {
			log.Printf("commit error: %v", err)
		}
	}

	log.Println("consumer stopped")
}
