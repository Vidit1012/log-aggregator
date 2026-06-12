package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/vidit/log-aggregator/proto/gen"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type Result struct {
	TotalRequests  int     `json:"total_requests"`
	Successful     int     `json:"successful"`
	Failed         int     `json:"failed"`
	DurationSec    float64 `json:"duration_seconds"`
	ThroughputRPS  float64 `json:"throughput_rps"`
	MeanLatencyMs  float64 `json:"mean_latency_ms"`
	P50LatencyMs   float64 `json:"p50_latency_ms"`
	P95LatencyMs   float64 `json:"p95_latency_ms"`
	P99LatencyMs   float64 `json:"p99_latency_ms"`
	MinLatencyMs   float64 `json:"min_latency_ms"`
	MaxLatencyMs   float64 `json:"max_latency_ms"`
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p/100.0*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func main() {
	addr := flag.String("addr", "localhost:50051", "gRPC server address")
	total := flag.Int("total", 10000, "total log entries to send")
	concurrency := flag.Int("concurrency", 50, "concurrent clients")
	output := flag.String("output", "benchmark_results.json", "output file")
	flag.Parse()

	jobs := make(chan int, *total)
	for i := 0; i < *total; i++ {
		jobs <- i
	}
	close(jobs)

	latencies := make([]float64, 0, *total)
	var mu sync.Mutex
	var success, failed atomic.Int64

	start := time.Now()
	var wg sync.WaitGroup

	for w := 0; w < *concurrency; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()

			conn, err := grpc.NewClient(*addr,
				grpc.WithTransportCredentials(insecure.NewCredentials()),
			)
			if err != nil {
				log.Printf("worker %d dial error: %v", workerID, err)
				return
			}
			defer conn.Close()
			client := pb.NewLogServiceClient(conn)

			for n := range jobs {
				reqStart := time.Now()
				_, err := client.SendLog(context.Background(), &pb.LogEntry{
					ServiceName: fmt.Sprintf("bench-svc-%d", workerID%5),
					Level:       []string{"INFO", "WARN", "ERROR", "DEBUG"}[n%4],
					Message:     fmt.Sprintf("benchmark message %d from worker %d", n, workerID),
					Timestamp:   timestamppb.Now(),
				})
				latency := time.Since(reqStart).Seconds() * 1000 // ms

				if err != nil {
					failed.Add(1)
					log.Printf("worker %d req %d error: %v", workerID, n, err)
				} else {
					success.Add(1)
					mu.Lock()
					latencies = append(latencies, latency)
					mu.Unlock()
				}
			}
		}(w)
	}

	wg.Wait()
	elapsed := time.Since(start)

	sort.Float64s(latencies)

	var sum float64
	for _, l := range latencies {
		sum += l
	}
	mean := 0.0
	if len(latencies) > 0 {
		mean = sum / float64(len(latencies))
	}

	result := Result{
		TotalRequests: *total,
		Successful:    int(success.Load()),
		Failed:        int(failed.Load()),
		DurationSec:   elapsed.Seconds(),
		ThroughputRPS: float64(success.Load()) / elapsed.Seconds(),
		MeanLatencyMs: mean,
		P50LatencyMs:  percentile(latencies, 50),
		P95LatencyMs:  percentile(latencies, 95),
		P99LatencyMs:  percentile(latencies, 99),
	}
	if len(latencies) > 0 {
		result.MinLatencyMs = latencies[0]
		result.MaxLatencyMs = latencies[len(latencies)-1]
	}

	fmt.Printf("\n=== Benchmark Results ===\n")
	fmt.Printf("Total:       %d requests\n", result.TotalRequests)
	fmt.Printf("Success:     %d\n", result.Successful)
	fmt.Printf("Failed:      %d\n", result.Failed)
	fmt.Printf("Duration:    %.2fs\n", result.DurationSec)
	fmt.Printf("Throughput:  %.0f req/s\n", result.ThroughputRPS)
	fmt.Printf("Latency mean: %.2f ms\n", result.MeanLatencyMs)
	fmt.Printf("Latency p50:  %.2f ms\n", result.P50LatencyMs)
	fmt.Printf("Latency p95:  %.2f ms\n", result.P95LatencyMs)
	fmt.Printf("Latency p99:  %.2f ms\n", result.P99LatencyMs)
	fmt.Printf("Latency min:  %.2f ms\n", result.MinLatencyMs)
	fmt.Printf("Latency max:  %.2f ms\n", result.MaxLatencyMs)

	data, _ := json.MarshalIndent(result, "", "  ")
	if err := os.WriteFile(*output, data, 0644); err != nil {
		log.Fatalf("write output: %v", err)
	}
	fmt.Printf("\nResults saved to %s\n", *output)
}
