package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"strings"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esapi"
)

const indexMapping = `{
  "mappings": {
    "properties": {
      "id":           { "type": "keyword" },
      "service_name": { "type": "keyword" },
      "level":        { "type": "keyword" },
      "message": {
        "type": "text",
        "fields": {
          "keyword": { "type": "keyword", "ignore_above": 512 }
        }
      },
      "timestamp": { "type": "date" }
    }
  }
}`

func newESClient(addresses []string) (*elasticsearch.Client, error) {
	return elasticsearch.NewClient(elasticsearch.Config{Addresses: addresses})
}

// ensureIndex creates indexName with the log mapping if it does not already exist.
func ensureIndex(ctx context.Context, es *elasticsearch.Client, indexName string) error {
	existsResp, err := es.Indices.Exists([]string{indexName}, es.Indices.Exists.WithContext(ctx))
	if err != nil {
		return fmt.Errorf("check index exists: %w", err)
	}
	defer existsResp.Body.Close()

	if existsResp.StatusCode == 200 {
		return nil
	}

	createResp, err := es.Indices.Create(
		indexName,
		es.Indices.Create.WithContext(ctx),
		es.Indices.Create.WithBody(strings.NewReader(indexMapping)),
	)
	if err != nil {
		return fmt.Errorf("create index: %w", err)
	}
	defer createResp.Body.Close()

	if createResp.IsError() {
		body, _ := io.ReadAll(createResp.Body)
		return fmt.Errorf("create index %s: %s", indexName, body)
	}
	return nil
}

// bulkIndex sends a batch of log entries to Elasticsearch using the _bulk API.
// It returns the number of documents indexed and the number permanently rejected.
// A non-nil error means the batch should be retried; that is safe because the log
// ID is the document ID.
func bulkIndex(ctx context.Context, es *elasticsearch.Client, indexName string, entries []LogEntry) (indexed, failed int, err error) {
	if len(entries) == 0 {
		return 0, 0, nil
	}

	var buf bytes.Buffer
	for _, e := range entries {
		meta := map[string]any{
			"index": map[string]any{
				"_index": indexName,
				"_id":    e.ID,
			},
		}
		metaLine, mErr := json.Marshal(meta)
		if mErr != nil {
			return 0, 0, fmt.Errorf("marshal bulk meta: %w", mErr)
		}
		docLine, dErr := json.Marshal(e)
		if dErr != nil {
			return 0, 0, fmt.Errorf("marshal bulk doc: %w", dErr)
		}
		buf.Write(metaLine)
		buf.WriteByte('\n')
		buf.Write(docLine)
		buf.WriteByte('\n')
	}

	req := esapi.BulkRequest{
		Index: indexName,
		Body:  bytes.NewReader(buf.Bytes()),
	}

	resp, err := req.Do(ctx, es)
	if err != nil {
		return 0, len(entries), fmt.Errorf("bulk request: %w", err)
	}
	defer resp.Body.Close()

	if resp.IsError() {
		body, _ := io.ReadAll(resp.Body)
		return 0, len(entries), fmt.Errorf("bulk request failed: %s", body)
	}

	var result struct {
		Errors bool `json:"errors"`
		Items  []struct {
			Index struct {
				Status int             `json:"status"`
				Error  json.RawMessage `json:"error"`
			} `json:"index"`
		} `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return 0, len(entries), fmt.Errorf("decode bulk response: %w", err)
	}

	for _, item := range result.Items {
		status := item.Index.Status
		switch {
		case status >= 200 && status < 300:
			indexed++
		case status == 429 || status >= 500: // overloaded or unavailable: worth retrying
			return 0, len(entries), fmt.Errorf("bulk item failed with status %d: %s", status, item.Index.Error)
		default: // bad document: retrying cannot help and would block every later log
			failed++
			log.Printf("document rejected with status %d: %s", status, item.Index.Error)
		}
	}
	return indexed, failed, nil
}

// SearchParams holds the supported full-text and filter query parameters.
type SearchParams struct {
	Query   string
	Service string
	Level   string
	From    time.Time
	To      time.Time
	Limit   int
}

// searchLogs runs a full-text + filtered search against the log index.
func searchLogs(ctx context.Context, es *elasticsearch.Client, indexName string, p SearchParams) (total int, hits []LogEntry, err error) {
	must := []map[string]any{}

	if p.Query != "" {
		must = append(must, map[string]any{
			"match": map[string]any{
				"message": p.Query,
			},
		})
	}
	if p.Service != "" {
		must = append(must, map[string]any{
			"term": map[string]any{"service_name": p.Service},
		})
	}
	if p.Level != "" {
		must = append(must, map[string]any{
			"term": map[string]any{"level": p.Level},
		})
	}
	if !p.From.IsZero() || !p.To.IsZero() {
		rangeClause := map[string]any{}
		if !p.From.IsZero() {
			rangeClause["gte"] = p.From.Format(time.RFC3339Nano)
		}
		if !p.To.IsZero() {
			rangeClause["lte"] = p.To.Format(time.RFC3339Nano)
		}
		must = append(must, map[string]any{
			"range": map[string]any{"timestamp": rangeClause},
		})
	}

	query := map[string]any{"match_all": map[string]any{}}
	if len(must) > 0 {
		query = map[string]any{"bool": map[string]any{"must": must}}
	}

	limit := p.Limit
	if limit <= 0 || limit > 1000 {
		limit = 100
	}

	body, err := json.Marshal(map[string]any{
		"query": query,
		"size":  limit,
		"sort": []map[string]any{
			{"timestamp": map[string]any{"order": "desc"}},
		},
	})
	if err != nil {
		return 0, nil, fmt.Errorf("marshal search body: %w", err)
	}

	resp, err := es.Search(
		es.Search.WithContext(ctx),
		es.Search.WithIndex(indexName),
		es.Search.WithBody(bytes.NewReader(body)),
	)
	if err != nil {
		return 0, nil, fmt.Errorf("search request: %w", err)
	}
	defer resp.Body.Close()

	if resp.IsError() {
		respBody, _ := io.ReadAll(resp.Body)
		return 0, nil, fmt.Errorf("search failed: %s", respBody)
	}

	var result struct {
		Hits struct {
			Total struct {
				Value int `json:"value"`
			} `json:"total"`
			Hits []struct {
				Source LogEntry `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return 0, nil, fmt.Errorf("decode search response: %w", err)
	}

	hits = make([]LogEntry, 0, len(result.Hits.Hits))
	for _, h := range result.Hits.Hits {
		hits = append(hits, h.Source)
	}
	return result.Hits.Total.Value, hits, nil
}
