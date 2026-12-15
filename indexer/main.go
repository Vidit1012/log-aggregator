package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/segmentio/kafka-go"
)

// LogEntry mirrors the log record shape produced by the gRPC server and
// consumed by the consumer/api services. It doubles as the Elasticsearch
// document body.
type LogEntry struct {
	ID          string    `json:"id"`
	ServiceName string    `json:"service_name"`
	Level       string    `json:"level"`
	Message     string    `json:"message"`
	Timestamp   time.Time `json:"timestamp"`
}

const (
	bulkTimeout     = 30 * time.Second // per write attempt, so a hung Elasticsearch also triggers a retry
	maxRetryBackoff = 10 * time.Second
)

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func getEnvDuration(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return fallback
}

func main() {
	kafkaBroker := getEnv("KAFKA_BROKER", "localhost:9092")
	kafkaTopic := getEnv("KAFKA_TOPIC", "logs")
	kafkaGroup := getEnv("KAFKA_GROUP", "log-indexer")
	esAddresses := strings.Split(getEnv("ES_ADDRESSES", "http://localhost:9200"), ",")
	esIndex := getEnv("ES_INDEX", "logs")
	apiPort := getEnv("API_PORT", "8082")
	batchSize := getEnvInt("INDEXER_BATCH_SIZE", 200)
	flushInterval := getEnvDuration("INDEXER_FLUSH_INTERVAL", 2*time.Second)

	es, err := newESClient(esAddresses)
	if err != nil {
		log.Fatalf("failed to create elasticsearch client: %v", err)
	}

	initCtx, initCancel := context.WithTimeout(context.Background(), 60*time.Second)
	for {
		if err := ensureIndex(initCtx, es, esIndex); err != nil {
			log.Printf("waiting for elasticsearch (%s): %v", esIndex, err)
			select {
			case <-initCtx.Done():
				log.Fatalf("elasticsearch not ready: %v", err)
			case <-time.After(2 * time.Second):
				continue
			}
		}
		break
	}
	initCancel()
	log.Printf("elasticsearch index %q ready (addresses: %v)", esIndex, esAddresses)

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{kafkaBroker},
		Topic:          kafkaTopic,
		GroupID:        kafkaGroup,
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: 0, // manual commits, tied to successful bulk indexing
		StartOffset:    kafka.FirstOffset,
	})

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	mux := http.NewServeMux()
	mux.HandleFunc("/search", withSearchMetrics(searchHandler(es, esIndex)))
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	srv := &http.Server{Addr: ":" + apiPort, Handler: mux}
	go func() {
		log.Printf("HTTP server on :%s (/search, /metrics, /health)", apiPort)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	go func() {
		<-ctx.Done()
		reader.Close()
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutCancel()
		_ = srv.Shutdown(shutCtx)
	}()

	log.Printf("indexer started (broker: %s, topic: %s, group: %s, es: %v, index: %s, batch: %d, flush: %s)",
		kafkaBroker, kafkaTopic, kafkaGroup, esAddresses, esIndex, batchSize, flushInterval)

	runIndexLoop(ctx, reader, es, esIndex, batchSize, flushInterval)

	log.Println("indexer stopped")
}

// runIndexLoop consumes from Kafka, batching entries until batchSize is
// reached or flushInterval elapses, then bulk-indexes the batch into
// Elasticsearch and commits the corresponding Kafka offsets. A failed write is
// retried until it succeeds, so offsets never move past unindexed logs.
func runIndexLoop(ctx context.Context, reader *kafka.Reader, es *elasticsearch.Client, indexName string, batchSize int, flushInterval time.Duration) {
	batch := make([]LogEntry, 0, batchSize)
	batchMsgs := make([]kafka.Message, 0, batchSize)

	flush := func() {
		if len(batch) == 0 {
			return
		}
		for backoff := time.Second; ; backoff = min(backoff*2, maxRetryBackoff) {
			start := time.Now()
			bulkCtx, bulkCancel := context.WithTimeout(ctx, bulkTimeout)
			indexed, failed, err := bulkIndex(bulkCtx, es, indexName, batch)
			bulkCancel()
			indexingLatency.Observe(time.Since(start).Seconds())
			bulkBatchSize.Observe(float64(len(batch)))
			if err == nil {
				docsIndexedTotal.Add(float64(indexed))
				docsFailedTotal.Add(float64(failed))
				break
			}
			if ctx.Err() != nil {
				return // shutting down: offsets stay uncommitted, so the batch is re-read on restart
			}
			log.Printf("bulk index failed, retrying %d logs in %s: %v", len(batch), backoff, err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
		}

		if err := reader.CommitMessages(ctx, batchMsgs...); err != nil {
			log.Printf("commit error: %v", err)
		}

		batch = batch[:0]
		batchMsgs = batchMsgs[:0]
	}

	ticker := time.NewTicker(flushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			flush()
			return
		case <-ticker.C:
			flush()
		default:
		}

		fetchCtx, fetchCancel := context.WithTimeout(ctx, 500*time.Millisecond)
		msg, err := reader.FetchMessage(fetchCtx)
		fetchCancel()
		if err != nil {
			if ctx.Err() != nil {
				flush()
				return
			}
			continue
		}

		var entry LogEntry
		if err := json.Unmarshal(msg.Value, &entry); err != nil {
			log.Printf("unmarshal error: %v", err)
			_ = reader.CommitMessages(ctx, msg)
			continue
		}

		batch = append(batch, entry)
		batchMsgs = append(batchMsgs, msg)

		if len(batch) >= batchSize {
			flush()
		}
	}
}

func withSearchMetrics(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		h(w, r)
		searchLatency.Observe(time.Since(start).Seconds())
	}
}

func searchHandler(es *elasticsearch.Client, indexName string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()

		params := SearchParams{
			Query:   q.Get("q"),
			Service: q.Get("service"),
			Level:   q.Get("level"),
			Limit:   getIntParam(q.Get("limit"), 100),
		}

		if from := q.Get("from"); from != "" {
			t, err := time.Parse(time.RFC3339, from)
			if err != nil {
				searchRequestsTotal.WithLabelValues("bad_request").Inc()
				http.Error(w, "invalid from: use RFC3339", http.StatusBadRequest)
				return
			}
			params.From = t
		}
		if to := q.Get("to"); to != "" {
			t, err := time.Parse(time.RFC3339, to)
			if err != nil {
				searchRequestsTotal.WithLabelValues("bad_request").Inc()
				http.Error(w, "invalid to: use RFC3339", http.StatusBadRequest)
				return
			}
			params.To = t
		}

		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()

		total, hits, err := searchLogs(ctx, es, indexName, params)
		if err != nil {
			searchRequestsTotal.WithLabelValues("error").Inc()
			log.Printf("search error: %v", err)
			http.Error(w, "search failed", http.StatusInternalServerError)
			return
		}

		searchRequestsTotal.WithLabelValues("ok").Inc()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"total": total,
			"hits":  hits,
		})
	}
}

func getIntParam(v string, fallback int) int {
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}
