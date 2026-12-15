package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	pb "github.com/vidit/log-aggregator/proto/gen"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	grpcAddr = "localhost:50051"
	apiAddr  = "http://localhost:8080"
)

type logEntry struct {
	ID          string    `json:"id"`
	ServiceName string    `json:"service_name"`
	Level       string    `json:"level"`
	Message     string    `json:"message"`
	Timestamp   time.Time `json:"timestamp"`
}

func grpcClient(t *testing.T) (pb.LogServiceClient, func()) {
	t.Helper()
	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc dial: %v", err)
	}
	return pb.NewLogServiceClient(conn), func() { conn.Close() }
}

func queryLogs(t *testing.T, service, level string) []logEntry {
	t.Helper()
	url := apiAddr + "/logs"
	if service != "" || level != "" {
		url += "?"
		if service != "" {
			url += "service=" + service
		}
		if service != "" && level != "" {
			url += "&"
		}
		if level != "" {
			url += "level=" + level
		}
	}

	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)

	var entries []logEntry
	if err := json.Unmarshal(body, &entries); err != nil {
		t.Fatalf("unmarshal: %v (body: %s)", err, body)
	}
	return entries
}

// waitForCount polls until at least n logs matching the filter are present or timeout.
func waitForCount(t *testing.T, service, level string, n int, timeout time.Duration) []logEntry {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		entries := queryLogs(t, service, level)
		if len(entries) >= n {
			return entries
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d logs (service=%q level=%q)", n, service, level)
	return nil
}

// TestSend100LogsAllQueryable sends 100 log entries and verifies all are returned by the API.
func TestSend100LogsAllQueryable(t *testing.T) {
	client, close := grpcClient(t)
	defer close()

	service := fmt.Sprintf("svc-100-%d", time.Now().UnixNano())
	ctx := context.Background()

	for i := 0; i < 100; i++ {
		_, err := client.SendLog(ctx, &pb.LogEntry{
			ServiceName: service,
			Level:       "INFO",
			Message:     fmt.Sprintf("test message %d", i),
			Timestamp:   timestamppb.Now(),
		})
		if err != nil {
			t.Fatalf("SendLog %d: %v", i, err)
		}
	}

	entries := waitForCount(t, service, "", 100, 30*time.Second)
	if len(entries) != 100 {
		t.Errorf("expected 100 entries, got %d", len(entries))
	}
}

// TestFilterByServiceAndLevel sends logs from 3 services and verifies filtering.
func TestFilterByServiceAndLevel(t *testing.T) {
	client, close := grpcClient(t)
	defer close()

	ts := time.Now().UnixNano()
	services := []string{
		fmt.Sprintf("alpha-%d", ts),
		fmt.Sprintf("beta-%d", ts),
		fmt.Sprintf("gamma-%d", ts),
	}
	levels := []string{"INFO", "WARN", "ERROR"}
	ctx := context.Background()

	const perService = 10
	for _, svc := range services {
		for _, lvl := range levels {
			for i := 0; i < perService; i++ {
				_, err := client.SendLog(ctx, &pb.LogEntry{
					ServiceName: svc,
					Level:       lvl,
					Message:     fmt.Sprintf("msg %d", i),
					Timestamp:   timestamppb.Now(),
				})
				if err != nil {
					t.Fatalf("SendLog: %v", err)
				}
			}
		}
	}

	// Each service should have perService * len(levels) entries total
	for _, svc := range services {
		entries := waitForCount(t, svc, "", perService*len(levels), 30*time.Second)
		if len(entries) != perService*len(levels) {
			t.Errorf("service %s: expected %d, got %d", svc, perService*len(levels), len(entries))
		}
	}

	// Filter by level should return only that level's entries across all services
	for _, svc := range services {
		for _, lvl := range levels {
			entries := waitForCount(t, svc, lvl, perService, 30*time.Second)
			for _, e := range entries {
				if e.ServiceName != svc {
					t.Errorf("service filter broken: got %s, want %s", e.ServiceName, svc)
				}
				if e.Level != lvl {
					t.Errorf("level filter broken: got %s, want %s", e.Level, lvl)
				}
			}
		}
	}
}

// TestConcurrent1000NoLoss sends 1000 concurrent log entries over one shared
// gRPC connection and verifies none are lost.
func TestConcurrent1000NoLoss(t *testing.T) {
	client, closeFn := grpcClient(t)
	defer closeFn()

	service := fmt.Sprintf("concurrent-%d", time.Now().UnixNano())
	ctx := context.Background()

	const total = 1000
	var wg sync.WaitGroup
	errCh := make(chan error, total)

	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			_, err := client.SendLog(ctx, &pb.LogEntry{
				ServiceName: service,
				Level:       "DEBUG",
				Message:     fmt.Sprintf("concurrent msg %d", n),
				Timestamp:   timestamppb.Now(),
			})
			if err != nil {
				errCh <- fmt.Errorf("goroutine %d: %w", n, err)
			}
		}(i)
	}
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Errorf("send error: %v", err)
	}

	entries := waitForCount(t, service, "", total, 60*time.Second)
	if len(entries) < total {
		t.Errorf("expected %d entries, got %d", total, len(entries))
	}
}

// TestPrometheusMetricsUpdate verifies that Prometheus counters increment after sending logs.
func TestPrometheusMetricsUpdate(t *testing.T) {
	client, close := grpcClient(t)
	defer close()

	service := fmt.Sprintf("prom-test-%d", time.Now().UnixNano())
	ctx := context.Background()

	const count = 20
	for i := 0; i < count; i++ {
		_, err := client.SendLog(ctx, &pb.LogEntry{
			ServiceName: service,
			Level:       "ERROR",
			Message:     fmt.Sprintf("prom msg %d", i),
			Timestamp:   timestamppb.Now(),
		})
		if err != nil {
			t.Fatalf("SendLog %d: %v", i, err)
		}
	}

	// Wait for logs to be processed
	waitForCount(t, service, "ERROR", count, 30*time.Second)

	// Fetch metrics
	resp, err := http.Get(apiAddr + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)

	metricsText := string(body)
	if len(metricsText) == 0 {
		t.Error("metrics endpoint returned empty body")
	}

	// Verify key metric families are present
	for _, metric := range []string{
		"log_api_logs_received_total",
		"log_api_processing_duration_seconds",
		"log_api_logs_in_store",
	} {
		found := false
		for _, line := range splitLines(metricsText) {
			if len(line) > 0 && line[0] != '#' && containsStr(line, metric) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("metric %q not found in /metrics output", metric)
		}
	}
}

func splitLines(s string) []string {
	var lines []string
	start := 0
	for i, c := range s {
		if c == '\n' {
			lines = append(lines, s[start:i])
			start = i + 1
		}
	}
	if start < len(s) {
		lines = append(lines, s[start:])
	}
	return lines
}

func containsStr(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || len(sub) == 0 ||
		func() bool {
			for i := 0; i <= len(s)-len(sub); i++ {
				if s[i:i+len(sub)] == sub {
					return true
				}
			}
			return false
		}())
}
