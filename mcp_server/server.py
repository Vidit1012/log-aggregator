"""MCP server that lets AI coding agents query the log store (Elasticsearch).

Runs over stdio: Claude Code starts it as a subprocess. All tools are read only.
"""

import logging
import os
import sys
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Annotated, Literal

from elasticsearch import ApiError, ConnectionError, ConnectionTimeout, Elasticsearch
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import Field

# stdout carries the MCP protocol, so our logs must go to stderr.
logging.basicConfig(stream=sys.stderr, level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("log-mcp")

ES_URL = os.getenv("ES_URL", "http://localhost:9200")
ES_INDEX = os.getenv("ES_INDEX", "logs")
TIMEOUT_SECONDS = 5
MAX_WINDOW = timedelta(days=30)

# Creating the client does not connect, so the server starts even if ES is down.
# max_retries=0 keeps each call inside the 5 second budget.
es = Elasticsearch(ES_URL, request_timeout=TIMEOUT_SECONDS, max_retries=0)
server = MCPServer("log-aggregator")
READ_ONLY = ToolAnnotations(read_only_hint=True, open_world_hint=False)

# Shared argument types. The constraints end up in the JSON schema the agent
# reads, and the SDK rejects bad values before our code runs.
Service = Annotated[str, Field(min_length=1, max_length=200, description="Exact service name, case-sensitive, e.g. payments")]
Level = Literal["DEBUG", "INFO", "WARN", "ERROR"]
Time = Annotated[str, Field(description="ISO 8601 time with timezone, e.g. 2026-12-15T09:00:00Z")]


@contextmanager
def logged(tool: str):
    """Log one line per tool call: name, duration, success or failure."""
    start = time.perf_counter()
    try:
        yield
    except Exception as e:
        log.warning("tool=%s ok=false duration_ms=%d error=%r", tool, (time.perf_counter() - start) * 1000, str(e))
        raise
    log.info("tool=%s ok=true duration_ms=%d", tool, (time.perf_counter() - start) * 1000)


def parse_time(value: str, name: str) -> datetime:
    try:
        t = datetime.fromisoformat(value)
    except ValueError:
        raise ToolError(f"{name} {value!r} is not ISO 8601; example: 2026-12-15T09:00:00Z")
    if t.tzinfo is None:
        raise ToolError(f"{name} {value!r} has no timezone; add Z for UTC, e.g. 2026-12-15T09:00:00Z")
    return t


def time_window(start: str | None, end: str | None, default: timedelta) -> tuple[datetime, datetime]:
    """Missing end means now; missing start means `default` before end."""
    now = datetime.now(timezone.utc)
    end_t = parse_time(end, "end") if end else now
    start_t = parse_time(start, "start") if start else end_t - default
    if start_t > end_t:
        raise ToolError(f"start ({start_t.isoformat()}) is after end ({end_t.isoformat()})")
    if end_t - start_t > MAX_WINDOW:
        raise ToolError(f"time range is {(end_t - start_t).days} days; max is 30")
    if start_t > now:
        raise ToolError(f"start ({start_t.isoformat()}) is in the future")
    return start_t, end_t


def build_query(service=None, level=None, text=None, start=None, end=None) -> dict:
    """Exact filters go in 'filter' (no scoring); the free-text match goes in 'must'."""
    filters = []
    if service:
        filters.append({"term": {"service_name": service}})
    if level:
        filters.append({"term": {"level": level}})
    if start or end:
        filters.append({"range": {"timestamp": {"gte": start.isoformat(), "lte": end.isoformat()}}})
    must = [{"match": {"message": text}}] if text else []
    return {"bool": {"filter": filters, "must": must}}


def search_es(**body) -> dict:
    """Run one search, turning backend failures into messages the agent can act on."""
    try:
        return es.search(index=ES_INDEX, track_total_hits=True, **body).body
    except ConnectionTimeout:
        raise ToolError(f"Elasticsearch did not answer within {TIMEOUT_SECONDS}s; retry, or narrow the time range")
    except ConnectionError:
        raise ToolError(f"Elasticsearch is unreachable at {ES_URL}; start it with: docker-compose up -d elasticsearch indexer")
    except ApiError as e:
        raise ToolError(f"Elasticsearch returned {e.status_code}: {e.error}")


def to_logs(resp: dict) -> list[dict]:
    return [hit["_source"] for hit in resp["hits"]["hits"]]


@server.tool(annotations=READ_ONLY)
def search_logs(
    service: Service | None = None,
    level: Level | None = None,
    query: Annotated[str | None, Field(max_length=500, description="Full-text match on the log message")] = None,
    start: Time | None = None,
    end: Time | None = None,
    limit: Annotated[int, Field(ge=1, le=500)] = 50,
) -> dict:
    """Search logs, newest first, by service, level, time range (default last 24h, max 30 days) and message text. Returns up to `limit` logs plus the total match count."""
    with logged("search_logs"):
        start_t, end_t = time_window(start, end, timedelta(hours=24))
        resp = search_es(
            query=build_query(service, level, query, start_t, end_t),
            size=limit,
            sort=[{"timestamp": "desc"}],
        )
        logs = to_logs(resp)
        total = resp["hits"]["total"]["value"]
        return {"total": total, "returned": len(logs), "truncated": total > len(logs), "logs": logs}


@server.tool(annotations=READ_ONLY)
def get_log_stats(service: Service | None = None, start: Time | None = None, end: Time | None = None) -> dict:
    """Count logs per service and level over a time window (default last 1h, max 30 days). Use it to find noisy or failing services before searching."""
    with logged("get_log_stats"):
        start_t, end_t = time_window(start, end, timedelta(hours=1))
        resp = search_es(
            query=build_query(service, start=start_t, end=end_t),
            size=0,  # counts only, no documents
            aggs={"services": {
                "terms": {"field": "service_name", "size": 100},
                "aggs": {"levels": {"terms": {"field": "level", "size": 10}}},
            }},
        )
        buckets = resp["aggregations"]["services"]["buckets"]
        return {
            "start": start_t.isoformat(),
            "end": end_t.isoformat(),
            "total": resp["hits"]["total"]["value"],
            "services": [
                {"service": b["key"], "total": b["doc_count"],
                 "by_level": {lv["key"]: lv["doc_count"] for lv in b["levels"]["buckets"]}}
                for b in buckets
            ],
        }


@server.tool(annotations=READ_ONLY)
def recent_errors(service: Service, limit: Annotated[int, Field(ge=1, le=50)] = 10) -> dict:
    """Latest ERROR logs for one service, newest first (default 10, max 50)."""
    with logged("recent_errors"):
        resp = search_es(query=build_query(service, "ERROR"), size=limit, sort=[{"timestamp": "desc"}])
        return {"service": service, "logs": to_logs(resp)}


if __name__ == "__main__":
    log.info("starting log-aggregator MCP server (stdio), es=%s index=%s", ES_URL, ES_INDEX)
    server.run("stdio")
