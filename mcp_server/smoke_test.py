"""End-to-end check: start server.py over stdio and call every tool.

Needs Elasticsearch on localhost:9200 (docker-compose up -d elasticsearch).
Uses its own throwaway index, so real logs are never touched.
Run: python smoke_test.py
"""

import asyncio
import json
import os
import socket
import sys
import time
from datetime import datetime, timedelta, timezone

from elasticsearch import Elasticsearch
from mcp import ClientSession, StdioServerParameters, stdio_client

ES_URL = "http://localhost:9200"
INDEX = "mcp-smoke-test"
MAPPING = {"properties": {  # same mapping the Go indexer creates
    "id": {"type": "keyword"}, "service_name": {"type": "keyword"}, "level": {"type": "keyword"},
    "message": {"type": "text"}, "timestamp": {"type": "date"},
}}


def seed(es: Elasticsearch) -> None:
    es.options(ignore_status=404).indices.delete(index=INDEX)
    es.indices.create(index=INDEX, mappings=MAPPING)
    now = datetime.now(timezone.utc)
    rows = [("payments", "ERROR", "card declined: timeout talking to bank"),
            ("payments", "ERROR", "db connection refused"),
            ("payments", "INFO", "charge ok"),
            ("auth", "WARN", "slow token refresh"),
            ("auth", "INFO", "login ok")]
    for i, (svc, lvl, msg) in enumerate(rows):
        ts = (now - timedelta(minutes=i)).isoformat()
        es.index(index=INDEX, id=str(i), document={"id": str(i), "service_name": svc, "level": lvl, "message": msg, "timestamp": ts})
    es.indices.refresh(index=INDEX)


async def call(es_url: str, tool: str, args: dict):
    env = {**os.environ, "ES_URL": es_url, "ES_INDEX": INDEX}
    params = StdioServerParameters(command=sys.executable, args=["server.py"], env=env)
    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            start = time.perf_counter()
            result = await session.call_tool(tool, args)
            return result, time.perf_counter() - start


def check(name: str, ok: bool, detail="") -> None:
    print(f"{'PASS' if ok else 'FAIL'}  {name}  {detail}")
    if not ok:
        sys.exit(1)


async def main() -> None:
    es = Elasticsearch(ES_URL)
    seed(es)
    try:
        r, _ = await call(ES_URL, "search_logs", {"service": "payments", "query": "timeout"})
        s = json.loads(r.content[0].text)
        check("search_logs happy path", not r.is_error and s["total"] == 1 and "bank" in s["logs"][0]["message"], s)

        r, _ = await call(ES_URL, "get_log_stats", {})
        s = json.loads(r.content[0].text)
        pay = next(x for x in s["services"] if x["service"] == "payments")
        check("get_log_stats happy path", s["total"] == 5 and pay["by_level"] == {"ERROR": 2, "INFO": 1}, s["services"])

        r, _ = await call(ES_URL, "recent_errors", {"service": "payments", "limit": 1})
        s = json.loads(r.content[0].text)
        check("recent_errors happy path", len(s["logs"]) == 1 and s["logs"][0]["message"].startswith("card"), s)

        for args in ({"level": "FATAL"}, {"limit": 900}, {"start": "yesterday"},
                     {"start": "2026-01-01T00:00:00Z", "end": "2026-06-01T00:00:00Z"}):
            r, _ = await call(ES_URL, "search_logs", args)
            check(f"rejects {args}", r.is_error, r.content[0].text[:120])

        r, _ = await call(ES_URL, "recent_errors", {})
        check("recent_errors requires service", r.is_error, r.content[0].text[:120])

        r, _ = await call("http://127.0.0.1:1", "recent_errors", {"service": "payments"})
        check("ES down -> clear error", r.is_error and "unreachable" in r.content[0].text, r.content[0].text)

        # A socket that accepts connections but never replies simulates a hung backend.
        silent = socket.socket()
        silent.bind(("127.0.0.1", 0))
        silent.listen()
        r, took = await call(f"http://127.0.0.1:{silent.getsockname()[1]}", "get_log_stats", {})
        silent.close()
        check("hung ES -> timeout after ~5s", r.is_error and "5s" in r.content[0].text and took < 8, f"{took:.1f}s {r.content[0].text}")
    finally:
        es.indices.delete(index=INDEX)


if __name__ == "__main__":
    asyncio.run(main())
