package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"testing"
	"time"

	pb "github.com/vidit/log-aggregator/proto/gen"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const indexerAddr = "http://localhost:8082"

type searchHit struct {
	ID          string    `json:"id"`
	ServiceName string    `json:"service_name"`
	Level       string    `json:"level"`
	Message     string    `json:"message"`
	Timestamp   time.Time `json:"timestamp"`
}

type searchResponse struct {
	Total int         `json:"total"`
	Hits  []searchHit `json:"hits"`
}

func searchIndex(t *testing.T, params url.Values) searchResponse {
	t.Helper()
	reqURL := indexerAddr + "/search"
	if len(params) > 0 {
		reqURL += "?" + params.Encode()
	}

	resp, err := http.Get(reqURL)
	if err != nil {
		t.Fatalf("GET %s: %v", reqURL, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s: status %d, body %s", reqURL, resp.StatusCode, body)
	}

	var sr searchResponse
	if err := json.Unmarshal(body, &sr); err != nil {
		t.Fatalf("unmarshal search response: %v (body: %s)", err, body)
	}
	return sr
}

// waitForSearch polls the search API until at least n hits match, or fails after timeout.
func waitForSearch(t *testing.T, params url.Values, n int, timeout time.Duration) searchResponse {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last searchResponse
	for time.Now().Before(deadline) {
		last = searchIndex(t, params)
		if len(last.Hits) >= n {
			return last
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d search hits (params: %v, got %d)", n, params, len(last.Hits))
	return last
}

// TestIndexedLogsAreFullTextSearchable sends logs with a distinctive message
// token via gRPC and verifies the indexer makes them findable by full-text
// search against the message field.
func TestIndexedLogsAreFullTextSearchable(t *testing.T) {
	client, closeFn := grpcClient(t)
	defer closeFn()

	service := fmt.Sprintf("es-fulltext-%d", time.Now().UnixNano())
	token := fmt.Sprintf("kraken%d", time.Now().UnixNano())
	ctx := context.Background()

	_, err := client.SendLog(ctx, &pb.LogEntry{
		ServiceName: service,
		Level:       "ERROR",
		Message:     fmt.Sprintf("connection reset by peer while talking to %s", token),
		Timestamp:   timestamppb.Now(),
	})
	if err != nil {
		t.Fatalf("SendLog: %v", err)
	}

	params := url.Values{"q": {token}}
	sr := waitForSearch(t, params, 1, 30*time.Second)

	found := false
	for _, h := range sr.Hits {
		if h.ServiceName == service {
			found = true
			if h.Level != "ERROR" {
				t.Errorf("expected level ERROR, got %s", h.Level)
			}
		}
	}
	if !found {
		t.Errorf("full-text search for %q did not return the indexed log from service %s", token, service)
	}
}

// TestSearchFiltersByServiceLevelAndTimeRange verifies that the search API's
// service, level, and time-range filters correctly narrow indexed results.
func TestSearchFiltersByServiceLevelAndTimeRange(t *testing.T) {
	client, closeFn := grpcClient(t)
	defer closeFn()

	ts := time.Now().UnixNano()
	serviceA := fmt.Sprintf("es-svc-a-%d", ts)
	serviceB := fmt.Sprintf("es-svc-b-%d", ts)
	ctx := context.Background()

	before := time.Now().Add(-1 * time.Minute)

	entries := []struct {
		service string
		level   string
	}{
		{serviceA, "INFO"},
		{serviceA, "ERROR"},
		{serviceB, "ERROR"},
	}
	for _, e := range entries {
		_, err := client.SendLog(ctx, &pb.LogEntry{
			ServiceName: e.service,
			Level:       e.level,
			Message:     "filter test message",
			Timestamp:   timestamppb.Now(),
		})
		if err != nil {
			t.Fatalf("SendLog: %v", err)
		}
	}

	after := time.Now().Add(1 * time.Minute)

	// Filter by service alone should return both levels for serviceA.
	waitForSearch(t, url.Values{"service": {serviceA}}, 2, 30*time.Second)

	// Filter by service + level should return exactly the matching subset.
	sr := waitForSearch(t, url.Values{"service": {serviceA}, "level": {"ERROR"}}, 1, 30*time.Second)
	for _, h := range sr.Hits {
		if h.ServiceName != serviceA || h.Level != "ERROR" {
			t.Errorf("service+level filter broken: got service=%s level=%s", h.ServiceName, h.Level)
		}
	}

	// serviceB should not appear when filtering strictly on serviceA.
	for _, h := range sr.Hits {
		if h.ServiceName == serviceB {
			t.Errorf("service filter leaked results from %s", serviceB)
		}
	}

	// Time-range filter spanning the send window should include the entries.
	rangeParams := url.Values{
		"service": {serviceA},
		"from":    {before.Format(time.RFC3339)},
		"to":      {after.Format(time.RFC3339)},
	}
	rangeResp := waitForSearch(t, rangeParams, 2, 30*time.Second)
	if len(rangeResp.Hits) < 2 {
		t.Errorf("time-range filter: expected at least 2 hits, got %d", len(rangeResp.Hits))
	}

	// A time range entirely before the entries were created should exclude them.
	narrowParams := url.Values{
		"service": {serviceA},
		"from":    {before.Add(-1 * time.Hour).Format(time.RFC3339)},
		"to":      {before.Format(time.RFC3339)},
	}
	narrowResp := searchIndex(t, narrowParams)
	for _, h := range narrowResp.Hits {
		if h.ServiceName == serviceA {
			t.Errorf("time-range filter did not exclude entry outside range: %+v", h)
		}
	}
}

// TestIndexerMetricsExposed verifies the indexer's /metrics endpoint reports
// indexing and search latency histograms after activity.
func TestIndexerMetricsExposed(t *testing.T) {
	client, closeFn := grpcClient(t)
	defer closeFn()

	service := fmt.Sprintf("es-metrics-%d", time.Now().UnixNano())
	ctx := context.Background()

	_, err := client.SendLog(ctx, &pb.LogEntry{
		ServiceName: service,
		Level:       "INFO",
		Message:     "metrics probe message",
		Timestamp:   timestamppb.Now(),
	})
	if err != nil {
		t.Fatalf("SendLog: %v", err)
	}

	waitForSearch(t, url.Values{"service": {service}}, 1, 30*time.Second)
	// Trigger at least one recorded search latency observation beyond the polling above.
	searchIndex(t, url.Values{"service": {service}})

	resp, err := http.Get(indexerAddr + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	metricsText := string(body)

	for _, metric := range []string{
		"log_indexer_indexing_duration_seconds",
		"log_indexer_search_duration_seconds",
		"log_indexer_docs_indexed_total",
	} {
		found := false
		for _, line := range splitLines(metricsText) {
			if len(line) > 0 && line[0] != '#' && containsStr(line, metric) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("metric %q not found in indexer /metrics output", metric)
		}
	}
}
