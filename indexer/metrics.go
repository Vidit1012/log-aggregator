package main

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	indexingLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "log_indexer_indexing_duration_seconds",
		Help:    "Latency of bulk-indexing a batch of log entries into Elasticsearch.",
		Buckets: prometheus.DefBuckets,
	})

	searchLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "log_indexer_search_duration_seconds",
		Help:    "Latency of Elasticsearch search queries.",
		Buckets: prometheus.DefBuckets,
	})

	docsIndexedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "log_indexer_docs_indexed_total",
		Help: "Total number of log documents successfully indexed into Elasticsearch.",
	})

	docsFailedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "log_indexer_docs_failed_total",
		Help: "Total number of log documents that failed to index into Elasticsearch.",
	})

	bulkBatchSize = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "log_indexer_bulk_batch_size",
		Help:    "Number of documents per bulk-index request.",
		Buckets: []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000},
	})

	searchRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "log_indexer_search_requests_total",
		Help: "Total number of search requests handled, labelled by outcome.",
	}, []string{"outcome"})
)
