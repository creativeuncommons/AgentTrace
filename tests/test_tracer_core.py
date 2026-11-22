#!/usr/bin/env python3
"""
AgentTrace Core Tracer & Hierarchy Tests
========================================
Verifies span lifecycle, W3C traceparent formatting/parsing, and nested parent-child correlation.
"""

import os
import sys
import sqlite3
import unittest
import shutil
import tempfile
import threading

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PY_DIR = os.path.join(PROJECT_ROOT, "agenttrace-py")

if PY_DIR not in sys.path:
    sys.path.insert(0, PY_DIR)

from agenttrace import (
    AgentTracer,
    TraceStorage,
    TelemetryStore,
    SpanKind,
    SpanStatus,
    generate_trace_id,
    generate_span_id,
    format_traceparent,
    parse_traceparent
)


class TestAgentTracer(unittest.TestCase):
    def setUp(self):
        self.test_dir = tempfile.mkdtemp(prefix="agenttrace_test_")
        self.tracer = AgentTracer(service_name="test-agent", storage_dir=self.test_dir)

    def tearDown(self):
        if hasattr(self, "tracer") and self.tracer is not None:
            self.tracer.close()
        if hasattr(self, "test_dir") and os.path.exists(self.test_dir):
            try:
                shutil.rmtree(self.test_dir)
            except Exception:
                pass

    def test_w3c_traceparent(self):
        t_id = generate_trace_id()
        s_id = generate_span_id()
        header = format_traceparent(t_id, s_id, sampled=True)
        self.assertTrue(header.startswith("00-"))
        self.assertTrue(header.endswith("-01"))

        parsed = parse_traceparent(header)
        self.assertIsNotNone(parsed)
        ver, pt_id, ps_id, flags = parsed
        self.assertEqual(ver, "00")
        self.assertEqual(pt_id, t_id)
        self.assertEqual(ps_id, s_id)
        self.assertEqual(flags, "01")

    def test_nested_span_hierarchy(self):
        trace_id = generate_trace_id()

        with self.tracer.span("agent.research_task", kind=SpanKind.AGENT, trace_id=trace_id) as root:
            root.set_attribute("agent.goal", "Analyze dataset")

            with self.tracer.span("router.classify", kind=SpanKind.ROUTER) as router_span:
                router_span.set_attribute("tier", "TIER_1_FAST")

            with self.tracer.span("tool.execute_query", kind=SpanKind.TOOL) as tool_span:
                tool_span.set_attribute("tool.name", "sql_query")
                tool_span.add_event("query.executed", {"rows": 42})

        # Fetch persisted spans from storage
        spans = self.tracer.storage.get_trace_spans(trace_id)
        self.assertEqual(len(spans), 3)

        # Map by name
        by_name = {s["name"]: s for s in spans}
        root = by_name["agent.research_task"]
        router = by_name["router.classify"]
        tool = by_name["tool.execute_query"]

        # Check hierarchy
        self.assertIsNone(root["parent_span_id"])
        self.assertEqual(router["parent_span_id"], root["span_id"])
        self.assertEqual(tool["parent_span_id"], root["span_id"])
        self.assertEqual(root["attributes"]["agent.goal"], "Analyze dataset")
        self.assertEqual(len(tool["events"]), 1)
        self.assertEqual(tool["events"][0]["name"], "query.executed")

    def test_exception_span_capture(self):
        trace_id = generate_trace_id()

        try:
            with self.tracer.span("tool.failing_api", kind=SpanKind.TOOL, trace_id=trace_id) as s:
                raise ValueError("Connection timeout")
        except ValueError:
            pass

        spans = self.tracer.storage.get_trace_spans(trace_id)
        self.assertEqual(len(spans), 1)
        failing = spans[0]
        self.assertEqual(failing["status"], "ERROR")
        self.assertIn("Connection timeout", failing["status_message"])

    def test_circuit_breaker_fail_closed_event(self):
        trace_id = generate_trace_id()
        with self.tracer.span("router.check_budget", kind=SpanKind.ROUTER, trace_id=trace_id) as s:
            self.tracer.record_circuit_breaker_trip(
                span=s,
                budget_limit_usd=0.50,
                rolling_cost_usd=0.502,
                reason="Budget ceiling exceeded"
            )

        spans = self.tracer.storage.get_trace_spans(trace_id)
        self.assertEqual(len(spans), 1)
        cb_span = spans[0]
        self.assertEqual(cb_span["status"], "ERROR")
        self.assertTrue(cb_span["attributes"]["circuit_tripped"])
        self.assertEqual(cb_span["attributes"]["status_code"], 429)
        self.assertEqual(cb_span["events"][0]["name"], "circuit_breaker.tripped")

    def test_header_propagation_injection_extraction(self):
        with self.tracer.span("agent.root_task", kind=SpanKind.AGENT) as root:
            headers = self.tracer.inject_trace_headers()
            self.assertIn("traceparent", headers)
            self.assertIn("x-hypergate-trace-id", headers)

            extracted_trace, extracted_span = self.tracer.extract_trace_headers(headers)
            self.assertEqual(extracted_trace, root.trace_id)
            self.assertEqual(extracted_span, root.span_id)

    def test_async_batching_and_stats(self):
        """Asserts single-writer async batching commits all spans cleanly across few transactions."""
        tid = generate_trace_id()
        for i in range(60):
            with self.tracer.span(f"batch.op.{i}", kind=SpanKind.INTERNAL, trace_id=tid) as s:
                s.set_attribute("idx", i)

        self.assertTrue(self.tracer.flush(timeout=5.0))
        stats = self.tracer.storage.stats
        self.assertEqual(stats["enqueued_spans"], 60)
        self.assertEqual(stats["committed_spans"], 60)
        self.assertEqual(stats["dropped_spans"], 0)
        self.assertEqual(stats["sqlite_errors"], 0)
        self.assertGreaterEqual(stats["batches_committed"], 1)
        self.assertLess(stats["batches_committed"], 60)

        spans = self.tracer.storage.get_trace_spans(tid)
        self.assertEqual(len(spans), 60)

    def test_concurrent_readers_and_writers(self):
        """Validates concurrent threads writing spans while readers execute lock-free snapshots."""
        errors = []
        stop_reading = threading.Event()
        tid = generate_trace_id()

        def reader():
            try:
                while not stop_reading.is_set():
                    self.tracer.storage.list_traces(limit=20)
                    self.tracer.storage.get_trace_spans(tid)
            except Exception as e:
                errors.append(f"Reader error: {e}")

        def writer(wid: int):
            try:
                for j in range(30):
                    with self.tracer.span(f"w{wid}.op{j}", kind=SpanKind.TOOL, trace_id=tid):
                        pass
            except Exception as e:
                errors.append(f"Writer {wid} error: {e}")

        r_thread = threading.Thread(target=reader)
        w_threads = [threading.Thread(target=writer, args=(w,)) for w in range(4)]
        r_thread.start()
        for wt in w_threads:
            wt.start()
        for wt in w_threads:
            wt.join(timeout=5.0)
        stop_reading.set()
        r_thread.join(timeout=5.0)

        self.assertEqual(errors, [])
        spans = self.tracer.storage.get_trace_spans(tid)
        self.assertEqual(len(spans), 120)

    def test_pid_sharding_and_multishard_aggregation(self):
        """Verifies shard_by_pid creates PID-scoped DB files and aggregates across shards on read."""
        shard_dir = tempfile.mkdtemp(prefix="agenttrace_shard_")
        sharded_tracer = AgentTracer(service_name="shard-agent", storage_dir=shard_dir, shard_by_pid=True)
        try:
            expected_db = os.path.join(shard_dir, f"agenttrace_pid_{os.getpid()}.db")
            self.assertEqual(os.path.abspath(sharded_tracer.storage.db_path), os.path.abspath(expected_db))

            t1 = generate_trace_id()
            with sharded_tracer.span("shard1.root", kind=SpanKind.AGENT, trace_id=t1):
                pass
            sharded_tracer.flush()
            self.assertTrue(os.path.exists(expected_db))

            # Simulate a second worker PID shard DB sharing the exact same trace_id
            peer_db = os.path.join(shard_dir, "agenttrace_pid_999999.db")
            conn = sqlite3.connect(peer_db)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS spans (
                    span_id TEXT PRIMARY KEY, trace_id TEXT NOT NULL, parent_span_id TEXT,
                    name TEXT NOT NULL, kind TEXT NOT NULL, start_time_ns INTEGER NOT NULL,
                    end_time_ns INTEGER, duration_ms REAL, status TEXT NOT NULL,
                    status_message TEXT, attributes_json TEXT, events_json TEXT
                );
            """)
            conn.execute(
                "INSERT INTO spans VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    generate_span_id(), t1, None, "shard2.child", "TOOL",
                    2000, 3000, 1.0, "OK", None, "{}", "[]"
                ),
            )
            conn.commit()
            conn.close()

            spans = sharded_tracer.storage.get_trace_spans(t1)
            self.assertEqual(len(spans), 2)
            traces = sharded_tracer.storage.list_traces(limit=10)
            self.assertEqual(len(traces), 1)
            self.assertEqual(traces[0]["total_spans"], 2)
        finally:
            sharded_tracer.close()
            shutil.rmtree(shard_dir, ignore_errors=True)

    def test_telemetry_store_protocol_and_custom_injection(self):
        """Verifies TraceStorage conforms to TelemetryStore Protocol and AgentTracer accepts custom stores."""
        self.assertIsInstance(self.tracer.storage, TelemetryStore)

        class InMemoryStore:
            def __init__(self):
                self.spans = []
            def record_span(self, span):
                self.spans.append(span.to_dict())
            def get_trace_spans(self, trace_id: str):
                return [s for s in self.spans if s["trace_id"] == trace_id]
            def list_traces(self, limit: int = 50):
                return []
            def flush(self, timeout: float = 5.0) -> bool:
                return True
            def close(self):
                pass

        mem = InMemoryStore()
        self.assertIsInstance(mem, TelemetryStore)
        custom_tracer = AgentTracer(service_name="custom", storage=mem)
        tid = generate_trace_id()
        with custom_tracer.span("custom.op", trace_id=tid):
            pass
        custom_tracer.flush()
        self.assertEqual(len(mem.get_trace_spans(tid)), 1)


if __name__ == "__main__":
    unittest.main()
