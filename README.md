# Log Aggregator

## Project Overview

Distributed log ingestion and query service. Clients push structured log entries over gRPC; the server publishes them to Kafka. Two independent consumers read from Kafka — one maintains an in-memory store with a Prometheus metrics endpoint, the other exposes a REST query API. Built to explore high-throughput log pipelines with Go, gRPC, and Kafka.

## Architecture

```
gRPC clients
     │
     ▼
┌─────────────┐      ┌───────┐
│ gRPC Server │─────▶│ Kafka │
└─────────────┘      └───┬───┘
                         │
            ┌────────────┴────────────┐
            ▼                         ▼
    ┌──────────────┐         ┌──────────────┐
    │   Consumer   │         │   REST API   │
    │  in-memory   │         │  /logs query │
    │  store +     │         │  /metrics    │
    │  /metrics    │         └──────────────┘
    └──────────────┘
```

- **gRPC Server** — accepts `LogEntry` messages (service name, level, message, timestamp), produces to Kafka topic `logs`. Supports both unary (`SendLog`) and client-streaming (`SendLogStream`) RPCs.
- **Kafka** — decouples ingestion from processing. Single topic, configurable partitions.
- **Consumer** — reads from Kafka, stores entries in a thread-safe in-memory slice. Exposes `GET /logs` with service/level filters and Prometheus metrics on a separate port.
- **REST API** — independent binary with its own Kafka consumer group. Provides the same `GET /logs` query interface plus `/metrics`. Horizontally scalable; each replica builds its own in-memory view.
- **Prometheus** — scrapes `/metrics` from both the consumer and API. Tracks `logs_received_total`, `processing_duration_seconds` (p50/p95/p99), and `logs_in_store`.

## Tech Stack

| Component | Technology |
|-----------|-----------|
| Language | Go 1.25 |
| Transport | gRPC / Protocol Buffers |
| Message broker | Apache Kafka (Confluent) |
| Metrics | Prometheus + `prometheus/client_golang` |
| Containers | Docker / docker-compose |
| Orchestration | Kubernetes (minikube) |

## Getting Started

### Local — docker-compose

```sh
docker-compose up --build
```

| Service | Host port | Path |
|---------|-----------|------|
| gRPC server | 50051 | — |
| REST API | 8080 | `/logs`, `/metrics`, `/health` |
| Consumer REST | 8081 | `/logs`, `/health` |
| Consumer metrics | 2112 | `/metrics` |
| Prometheus | 9090 | — |

Query logs:
```sh
curl "http://localhost:8080/logs?service=auth&level=ERROR"
```

### Kubernetes — minikube

```sh
# Point Docker CLI at minikube's daemon
eval $(minikube docker-env)

# Build images
docker build -f Dockerfile.server  -t log-aggregator/server:latest  .
docker build -f Dockerfile.consumer -t log-aggregator/consumer:latest .
docker build -f Dockerfile.api     -t log-aggregator/api:latest     .

# Deploy
kubectl apply -f k8s/

# Get REST API URL
minikube service api -n log-aggregator --url
```

Prometheus UI available at `minikube service prometheus -n log-aggregator --url`.

## API Reference

### gRPC — `LogService` (port 50051)

Defined in [`proto/logs.proto`](proto/logs.proto).

**`SendLog`** — unary RPC

```protobuf
rpc SendLog(LogEntry) returns (LogResponse);
```

**`SendLogStream`** — client-streaming RPC

```protobuf
rpc SendLogStream(stream LogEntry) returns (LogResponse);
```

**`LogEntry` fields:**

| Field | Type | Description |
|-------|------|-------------|
| `service_name` | string | Originating service identifier |
| `level` | string | `DEBUG`, `INFO`, `WARN`, `ERROR` |
| `message` | string | Log message body |
| `timestamp` | Timestamp | Event time (defaults to server receive time if omitted) |

**`LogResponse` fields:** `success` (bool), `id` (string — nanosecond-precision unique ID)

---

### REST — `GET /logs`

```
GET /logs?service=<name>&level=<level>
```

Both parameters are optional and case-insensitive. Returns a JSON array of log entries.

```sh
# All logs
curl http://localhost:8080/logs

# Filter by service
curl "http://localhost:8080/logs?service=payments"

# Filter by service and level
curl "http://localhost:8080/logs?service=payments&level=ERROR"
```

**Response:**
```json
[
  {
    "id": "1718144412000000001",
    "service_name": "payments",
    "level": "ERROR",
    "message": "connection timeout",
    "timestamp": "2026-06-11T22:00:12Z"
  }
]
```

### Prometheus — `GET /metrics`

Key metrics:

| Metric | Type | Description |
|--------|------|-------------|
| `log_api_logs_received_total` | Counter | Logs received, labelled by `service` and `level` |
| `log_api_processing_duration_seconds` | Histogram | Kafka → store latency (p50/p95/p99) |
| `log_api_logs_in_store` | Gauge | Current in-memory entry count |
| `log_api_http_request_duration_seconds` | Histogram | HTTP handler latency by path |

## Benchmark Results

10,000 log entries sent via gRPC with 50 concurrent clients against a local docker-compose stack.

| Metric | Value |
|--------|-------|
| Total requests | 10,000 |
| Concurrency | 50 |
| Errors | 0 |
| Throughput | **3,178 req/s** |
| Mean latency | 15.67 ms |
| p50 | 14.19 ms |
| p95 | 16.75 ms |
| p99 | 54.13 ms |
| Min | 6.82 ms |
| Max | 293.66 ms |

Run the benchmark yourself:
```sh
go run ./benchmark/ -addr localhost:50051 -total 10000 -concurrency 50 -output benchmark_results.json
```

## Running Tests

End-to-end tests require all services running (docker-compose or local processes).

```sh
go test ./tests/ -v -timeout 120s
```

| Test | What it verifies |
|------|-----------------|
| `TestSend100LogsAllQueryable` | 100 logs sent → all 100 returned by REST API |
| `TestFilterByServiceAndLevel` | Logs from 3 services → service and level filters return correct subsets |
| `TestConcurrent1000NoLoss` | 1,000 concurrent sends → zero entries dropped |
| `TestPrometheusMetricsUpdate` | After load, `/metrics` contains expected metric families with non-zero values |

## MCP Server (query logs from AI agents)

[`mcp_server/`](mcp_server/) is a small Python [MCP](https://modelcontextprotocol.io) server that lets AI coding agents such as Claude Code query the logs in Elasticsearch. It uses the official `mcp` Python SDK (`MCPServer`, called FastMCP before v2) and the official Elasticsearch client, and talks to the agent over stdio.

| Tool | What it does |
|------|--------------|
| `search_logs` | Filter by service, level, time range and message text. Default 50 results, max 500. Default window is the last 24h |
| `get_log_stats` | Log counts per service and level over a window. Default window is the last 1h |
| `recent_errors` | Latest ERROR logs for one service. Default 10, max 50 |

**Setup** (Python 3.11+; Elasticsearch must be running and fed by the indexer):

```sh
docker-compose up -d elasticsearch indexer
cd mcp_server
python -m venv .venv
.venv/bin/pip install -r requirements.txt        # Windows: .venv\Scripts\pip
```

**Register with Claude Code** (use absolute paths):

```sh
claude mcp add log-aggregator -e ES_URL=http://localhost:9200 -- \
  /path/to/log-aggregator/mcp_server/.venv/bin/python /path/to/log-aggregator/mcp_server/server.py
```

On Windows, use `.venv\Scripts\python.exe`. Run `claude mcp list` to check that it connected.

**Example prompts**
- "Which services logged the most errors in the last hour?"
- "Show me the latest errors from payments."
- "Search auth logs for 'token' between 09:00 and 10:00 UTC today."

**Test:** with Elasticsearch running, `python smoke_test.py` starts the server the same way Claude Code does. It checks each tool's happy path, rejection of bad input, a clear error when Elasticsearch is down, and a 5s timeout when Elasticsearch hangs. It uses its own throwaway index.

**Design decisions**
- **Read only.** The tools only run searches; there is no code path that writes or deletes. An agent reading logs while debugging should not be able to change the evidence. Each tool also carries the MCP `readOnlyHint` annotation, so clients know it is safe to call.
- **Validation.** The limits, level values and required fields are part of each tool's input schema. The agent sees them before calling, and the SDK rejects bad values before any query runs. Time ranges must be ISO 8601 with a timezone, in order, not in the future, and at most 30 days long. Error messages say what to send instead.
- **Timeouts.** Every Elasticsearch call has a 5s timeout and no retries, so a hung backend can't stall the agent. If Elasticsearch is down or slow, the tool returns an error message and the server keeps running.
- **Limits.** Result caps (500 for search, 50 for errors) keep responses small enough for an agent's context window. `search_logs` also returns the total match count and a `truncated` flag, so the agent knows to narrow its query.
- **Observability.** Each call writes one line to stderr with the tool name, duration and outcome. Stderr is used because stdout carries the MCP protocol.

Built with [Claude Code](https://claude.com/claude-code) assistance.

## Project Structure

```
log-aggregator/
├── server/               # gRPC server + Kafka producer
│   └── main.go
├── consumer/             # Kafka consumer, in-memory store, metrics
│   ├── main.go
│   ├── store.go
│   └── metrics.go
├── api/                  # REST query API + Kafka consumer
│   └── main.go
├── proto/
│   ├── logs.proto
│   └── gen/              # Generated Go code (do not edit)
│       ├── logs.pb.go
│       └── logs_grpc.pb.go
├── k8s/
│   ├── kafka.yml         # Zookeeper + Kafka deployments
│   ├── grpc-server.yml
│   ├── consumer.yml
│   ├── api.yml
│   └── prometheus.yml
├── tests/
│   └── e2e_test.go
├── benchmark/
│   └── main.go
├── mcp_server/           # Python MCP server: log query tools for AI agents
│   ├── server.py
│   ├── smoke_test.py
│   └── requirements.txt
├── Dockerfile.server
├── Dockerfile.consumer
├── Dockerfile.api
├── docker-compose.yml
└── prometheus.yml        # Prometheus scrape config for docker-compose
```
