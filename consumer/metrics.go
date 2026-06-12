package main

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	logsReceivedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "log_aggregator_logs_received_total",
		Help: "Total number of log entries received.",
	}, []string{"service", "level"})

	processingDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "log_aggregator_processing_duration_seconds",
		Help:    "Log processing latency in seconds.",
		Buckets: prometheus.DefBuckets,
	})

	logsInStore = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "log_aggregator_logs_in_store",
		Help: "Current number of log entries in memory.",
	})
)
