"""
AgentTrace Core Engine
======================
Zero-external-dependency, production-grade distributed tracing and telemetry
framework for autonomous AI agents, tool invocation graphs, and MCP IPC servers.

Standardized on W3C Distributed Trace Context and OpenTelemetry GenAI Semantic Conventions.
Pure Python standard library (json, sqlite3, dataclasses, time, uuid, threading).
"""

import os
import re
import sys
import json
import time
import uuid
import queue
import atexit
import random
import shutil
import weakref
import pathlib
import sqlite3
import datetime
import tempfile
import threading
import contextlib
import contextvars
import urllib.request
import urllib.error
import urllib.parse
from enum import Enum
from dataclasses import dataclass, field, asdict
from typing import Dict, Any, List, Optional, Tuple, Callable, Protocol, Union, runtime_checkable

ENV_SHARD_BY_PID = "AGENTTRACE_SHARD_BY_PID"
ENV_ASYNC_BATCHING = "AGENTTRACE_ASYNC_BATCHING"


# -----------------------------------------------------------------------------
# W3C Distributed Trace Context (RFC 00-traceparent)
# -----------------------------------------------------------------------------

def generate_trace_id() -> str:
    """Generates a 32-character hexadecimal W3C Trace ID (128-bit)."""
    return uuid.uuid4().hex


def generate_span_id() -> str:
    """Generates a 16-character hexadecimal W3C Span ID (64-bit)."""
    return uuid.uuid4().hex[:16]


def format_traceparent(trace_id: str, span_id: str, sampled: bool = True) -> str:
    """Formats canonical W3C traceparent header: 00-{trace_id}-{span_id}-{flags}"""
    flags = "01" if sampled else "00"
    return f"00-{trace_id.lower():0>32}-{span_id.lower():0>16}-{flags}"


_VERSION_FLAGS_HEX_RE = re.compile(r"^[0-9a-f]{2}$")
_TRACE_HEX_RE = re.compile(r"^[0-9a-f]{32}$")
_SPAN_HEX_RE = re.compile(r"^[0-9a-f]{16}$")
_ZERO_TRACE_ID = "0" * 32
_ZERO_SPAN_ID = "0" * 16
_SAFE_TRACE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


def _sanitize_trace_value(
    val: Any,
    *,
    _depth: int = 0,
    _seen: Optional[set] = None,
    _max_depth: int = 16,
    _max_str: int = 65536,
) -> Any:
    """Normalizes span attributes/events safely with depth & cycle guards so unserializable values never drop spans."""
    if val is None or isinstance(val, (bool, int)):
        return val
    if isinstance(val, float):
        return val if (val == val and abs(val) != float("inf")) else str(val)
    if isinstance(val, str):
        return val if len(val) <= _max_str else val[:_max_str] + "...[truncated]"
    if _depth >= _max_depth:
        return "[MAX_DEPTH]"
    seen = set() if _seen is None else _seen
    if isinstance(val, dict):
        oid = id(val)
        if oid in seen:
            return "[CIRCULAR_REF]"
        next_seen = seen | {oid}
        return {
            str(k)[:512]: _sanitize_trace_value(v, _depth=_depth + 1, _seen=next_seen, _max_depth=_max_depth, _max_str=_max_str)
            for k, v in list(val.items())[:256]
        }
    if isinstance(val, (list, tuple)):
        oid = id(val)
        if oid in seen:
            return "[CIRCULAR_REF]"
        next_seen = seen | {oid}
        return [
            _sanitize_trace_value(item, _depth=_depth + 1, _seen=next_seen, _max_depth=_max_depth, _max_str=_max_str)
            for item in list(val)[:512]
        ]
    try:
        s = str(val)
    except Exception:
        return "[UNREPRESENTABLE]"
    return s if len(s) <= _max_str else s[:_max_str] + "...[truncated]"


def take_bounded_slice(data: Any, max_len: int = 100_000) -> Any:
    """Bounded stream slice preventing memory exhaustion from unbounded telemetry frames."""
    if isinstance(data, (str, list, bytes)):
        return data[:max_len]
    return data


def parse_traceparent(header: str) -> Optional[Tuple[str, str, str, str]]:
    """Parses strict RFC W3C traceparent header into (version, trace_id, parent_span_id, flags)."""
    if not header or not isinstance(header, str) or len(header) > 128 or "\r" in header or "\n" in header:
        return None
    parts = header.strip().split("-")
    if len(parts) != 4:
        return None
    ver, tid, sid, flags = (p.lower() for p in parts)
    if not _VERSION_FLAGS_HEX_RE.fullmatch(ver) or ver == "ff":
        return None
    if not _VERSION_FLAGS_HEX_RE.fullmatch(flags):
        return None
    if not _TRACE_HEX_RE.fullmatch(tid) or tid == _ZERO_TRACE_ID:
        return None
    if not _SPAN_HEX_RE.fullmatch(sid) or sid == _ZERO_SPAN_ID:
        return None
    return ver, tid, sid, flags


class SpanKind(str, Enum):
    AGENT = "AGENT"           # Multi-turn autonomous agent session / loop
    ROUTER = "ROUTER"         # Inference router, cascade dispatch, budget check
    TOOL = "TOOL"             # Tool execution (stdio, MCP, API, bash)
    LLM = "LLM"               # Upstream LLM completion
    INTERNAL = "INTERNAL"     # Internal function or pipeline step


class SpanStatus(str, Enum):
    UNSET = "UNSET"
    OK = "OK"
    ERROR = "ERROR"


@dataclass
class SpanEvent:
    name: str
    timestamp_ns: int = field(default_factory=time.time_ns)
    attributes: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "timestamp_ns": self.timestamp_ns,
            "timestamp_iso": datetime.datetime.fromtimestamp(
                self.timestamp_ns / 1_000_000_000.0, datetime.timezone.utc
            ).isoformat(),
            "attributes": self.attributes
        }


@dataclass
class AgentSpan:
    name: str
    trace_id: str
    span_id: str = field(default_factory=generate_span_id)
    parent_span_id: Optional[str] = None
    kind: SpanKind = SpanKind.INTERNAL
    start_time_ns: int = field(default_factory=time.time_ns)
    end_time_ns: Optional[int] = None
    duration_ms: Optional[float] = None
    status: SpanStatus = SpanStatus.UNSET
    status_message: Optional[str] = None
    attributes: Dict[str, Any] = field(default_factory=dict)
    events: List[SpanEvent] = field(default_factory=list)

    def finish(self, status: SpanStatus = SpanStatus.OK, message: Optional[str] = None):
        if self.end_time_ns is None:
            self.end_time_ns = time.time_ns()
            self.duration_ms = (self.end_time_ns - self.start_time_ns) / 1_000_000.0
        if self.status == SpanStatus.UNSET:
            self.status = status
        elif status == SpanStatus.ERROR:
            self.status = SpanStatus.ERROR
        if message:
            self.status_message = message

    def add_event(self, name: str, attributes: Optional[Dict[str, Any]] = None):
        self.events.append(SpanEvent(name=name, attributes=dict(attributes) if attributes else {}))

    def set_attribute(self, key: str, value: Any):
        self.attributes[key] = value

    def to_dict(self) -> Dict[str, Any]:
        start_iso = datetime.datetime.fromtimestamp(
            self.start_time_ns / 1_000_000_000.0, datetime.timezone.utc
        ).isoformat()
        end_iso = (
            datetime.datetime.fromtimestamp(
                self.end_time_ns / 1_000_000_000.0, datetime.timezone.utc
            ).isoformat()
            if self.end_time_ns else None
        )
        return {
            "name": self.name,
            "trace_id": self.trace_id,
            "span_id": self.span_id,
            "parent_span_id": self.parent_span_id,
            "kind": self.kind.value,
            "start_time_ns": self.start_time_ns,
            "end_time_ns": self.end_time_ns,
            "start_time_iso": start_iso,
            "end_time_iso": end_iso,
            "duration_ms": round(self.duration_ms, 3) if self.duration_ms is not None else None,
            "status": self.status.value,
            "status_message": self.status_message,
            "attributes": self.attributes,
            "events": [e.to_dict() for e in self.events],
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "AgentSpan":
        """Reconstructs an AgentSpan from a persisted TraceStorage/JSONL dictionary."""
        raw_kind = data.get("kind", SpanKind.INTERNAL)
        if isinstance(raw_kind, SpanKind):
            kind = raw_kind
        else:
            try:
                kind = SpanKind(str(raw_kind))
            except ValueError:
                kind = SpanKind.INTERNAL

        raw_status = data.get("status", SpanStatus.UNSET)
        if isinstance(raw_status, SpanStatus):
            status = raw_status
        else:
            try:
                status = SpanStatus(str(raw_status))
            except ValueError:
                status = SpanStatus.UNSET

        parsed_events: List[SpanEvent] = []
        for ev in (data.get("events") or []):
            if isinstance(ev, SpanEvent):
                parsed_events.append(ev)
            elif isinstance(ev, dict):
                parsed_events.append(
                    SpanEvent(
                        name=str(ev.get("name", "")),
                        timestamp_ns=int(ev.get("timestamp_ns") or time.time_ns()),
                        attributes=dict(ev.get("attributes") or {}),
                    )
                )

        return cls(
            name=str(data.get("name", "")),
            trace_id=str(data.get("trace_id") or generate_trace_id()),
            span_id=str(data.get("span_id") or generate_span_id()),
            parent_span_id=data.get("parent_span_id"),
            kind=kind,
            start_time_ns=int(data.get("start_time_ns") or time.time_ns()),
            end_time_ns=int(data["end_time_ns"]) if data.get("end_time_ns") is not None else None,
            duration_ms=float(data["duration_ms"]) if data.get("duration_ms") is not None else None,
            status=status,
            status_message=data.get("status_message"),
            attributes=dict(data.get("attributes") or {}),
            events=parsed_events,
        )


# -----------------------------------------------------------------------------
# Pluggable Telemetry Store Protocol & Hardened Async WAL TraceStorage
# -----------------------------------------------------------------------------

@runtime_checkable
class TelemetryStore(Protocol):
    """Protocol for pluggable distributed trace sinks (SQLite WAL or Postgres/OTLP)."""
    def record_span(self, span: AgentSpan): ...
    def get_trace_spans(self, trace_id: str) -> List[Dict[str, Any]]: ...
    def list_traces(self, limit: int = 50) -> List[Dict[str, Any]]: ...
    def flush(self, timeout: float = 5.0) -> bool: ...
    def close(self): ...


def _atexit_flush_storage(storage_ref: "weakref.ReferenceType[TraceStorage]"):
    st = storage_ref()
    if st is not None:
        try:
            st.close()
        except Exception:
            pass


class TraceStorage:
    """
    Thread-safe & multi-process hardened persistent storage for AgentTrace spans (JSONL + SQLite WAL).
    Features:
    - Dedicated single-writer async batching daemon (non-blocking record_span).
    - Sentinel-based flush() & close() guarantees zero lost queued spans.
    - Lock-free ?mode=ro query_only readers aggregating across PID shards seamlessly.
    - Retry-with-backoff around BEGIN IMMEDIATE and WAL PRAGMA initialization.
    """
    def __init__(
        self,
        base_dir: Optional[str] = None,
        max_storage_mb: float = 250.0,
        min_disk_free_gb: float = 5.0,
        retention_days: int = 7,
        async_batching: Optional[bool] = None,
        batch_size: int = 128,
        flush_interval_ms: float = 25.0,
        max_queue_size: int = 10000,
        shard_by_pid: Optional[bool] = None,
    ):
        candidates = [
            base_dir,
            os.environ.get("AGENTTRACE_DIR"),
            os.path.expanduser("~/.agenttrace/traces"),
            os.path.join(os.getcwd(), ".agenttrace", "traces"),
        ]
        chosen = None
        for cand in candidates:
            if not cand:
                continue
            try:
                if os.path.islink(cand):
                    continue
                os.makedirs(cand, mode=0o700, exist_ok=True)
                st = os.lstat(cand)
                geteuid = getattr(os, "geteuid", None)
                if os.path.islink(cand) or (geteuid is not None and st.st_uid != geteuid()):
                    continue
                with tempfile.TemporaryFile(dir=cand) as f:
                    f.write(b"1")
                chosen = cand
                break
            except (OSError, PermissionError):
                continue

        self.base_dir = chosen or tempfile.mkdtemp(prefix="agenttrace_traces_")
        os.makedirs(self.base_dir, mode=0o700, exist_ok=True)

        self.shard_by_pid = (
            shard_by_pid
            if shard_by_pid is not None
            else (os.environ.get(ENV_SHARD_BY_PID, "").lower() in ("1", "true", "yes"))
        )
        if async_batching is not None:
            self.async_batching = bool(async_batching)
        else:
            env_async = os.environ.get(ENV_ASYNC_BATCHING, "true").lower()
            self.async_batching = env_async not in ("0", "false", "no")

        db_filename = f"agenttrace_pid_{os.getpid()}.db" if self.shard_by_pid else "agenttrace.db"
        self.db_path = os.path.join(self.base_dir, db_filename)

        self.max_storage_bytes = int(max_storage_mb * 1024 * 1024)
        self.min_disk_free_bytes = int(min_disk_free_gb * 1024 * 1024 * 1024)
        self.retention_seconds = int(retention_days * 86400)
        self.batch_size = max(1, int(batch_size))
        self.flush_interval_ms = max(1.0, float(flush_interval_ms))
        self._write_count = 0
        self._lock = threading.Lock()
        self._closed = False

        self.stats: Dict[str, int] = {
            "enqueued_spans": 0,
            "committed_spans": 0,
            "batches_committed": 0,
            "dropped_spans": 0,
            "sqlite_retries": 0,
            "sqlite_errors": 0,
        }

        self._conn = sqlite3.connect(
            self.db_path,
            check_same_thread=False,
            timeout=30.0,
            isolation_level=None,
        )
        self._configure_write_conn(self._conn)
        self._init_sqlite()

        self._write_queue: queue.Queue = queue.Queue(maxsize=max(16, int(max_queue_size)))
        self._writer_thread: Optional[threading.Thread] = None
        if self.async_batching:
            self._writer_thread = threading.Thread(
                target=self._writer_loop,
                name=f"agenttrace-writer-{os.getpid()}",
                daemon=True,
            )
            self._writer_thread.start()
            atexit.register(_atexit_flush_storage, weakref.ref(self))

    def _run_with_busy_retry(self, fn: Callable[[], Any], max_retries: int = 25):
        for attempt in range(max_retries):
            try:
                return fn()
            except sqlite3.OperationalError as e:
                msg = str(e).lower()
                if ("locked" in msg or "busy" in msg) and attempt < max_retries - 1:
                    self.stats["sqlite_retries"] += 1
                    delay = min(0.002 * (1.4 ** attempt) + random.uniform(0.0, 0.004), 0.15)
                    time.sleep(delay)
                    continue
                raise

    def _configure_write_conn(self, conn: sqlite3.Connection):
        conn.execute("PRAGMA busy_timeout=5000;")
        self._run_with_busy_retry(lambda: conn.execute("PRAGMA journal_mode=WAL;"))
        self._run_with_busy_retry(lambda: conn.execute("PRAGMA synchronous=NORMAL;"))
        conn.execute("PRAGMA temp_store=MEMORY;")
        conn.execute("PRAGMA cache_size=-64000;")
        conn.execute("PRAGMA wal_autocheckpoint=1000;")
        try:
            conn.execute("PRAGMA mmap_size=268435456;")
        except sqlite3.Error:
            pass

    def _init_sqlite(self):
        ddl = [
            """
            CREATE TABLE IF NOT EXISTS spans (
                span_id TEXT PRIMARY KEY,
                trace_id TEXT NOT NULL,
                parent_span_id TEXT,
                name TEXT NOT NULL,
                kind TEXT NOT NULL,
                start_time_ns INTEGER NOT NULL,
                end_time_ns INTEGER,
                duration_ms REAL,
                status TEXT NOT NULL,
                status_message TEXT,
                attributes_json TEXT,
                events_json TEXT
            );
            """,
            "CREATE INDEX IF NOT EXISTS idx_spans_trace ON spans (trace_id);",
        ]

        def _apply_ddl():
            with self._lock:
                self._conn.execute("BEGIN IMMEDIATE;")
                try:
                    for stmt in ddl:
                        self._conn.execute(stmt)
                    self._conn.execute("COMMIT;")
                except Exception:
                    try:
                        self._conn.execute("ROLLBACK;")
                    except sqlite3.Error:
                        pass
                    raise

        self._run_with_busy_retry(_apply_ddl)

    def _check_and_prune(self):
        """Enforces storage ceiling and host free-disk safety limits via FIFO auto-pruning."""
        # 1. Host disk space circuit breaker
        try:
            usage = shutil.disk_usage(self.base_dir)
            if usage.free < self.min_disk_free_bytes:
                print(
                    f"[AgentTrace] Storage Warning: Host disk free space ({usage.free / 1024**3:.2f} GB) below safety threshold ({self.min_disk_free_bytes / 1024**3:.2f} GB).",
                    file=sys.stderr,
                )
        except Exception:
            pass

        # 2. Storage quota & age pruning
        try:
            total_size = 0
            jsonl_files = []
            now = time.time()

            for entry in os.scandir(self.base_dir):
                try:
                    if entry.is_file():
                        st_stat = entry.stat()
                        total_size += st_stat.st_size
                        if entry.name.endswith(".jsonl"):
                            jsonl_files.append((st_stat.st_mtime, entry.path, entry.name[:-6]))
                except OSError:
                    continue

            # Prune if exceeding quota or older than retention
            if total_size > self.max_storage_bytes or any((now - mtime) > self.retention_seconds for mtime, _, _ in jsonl_files):
                jsonl_files.sort(key=lambda x: x[0])  # Oldest first
                pruned_trace_ids = []

                for mtime, path, trace_id in jsonl_files:
                    if total_size > (self.max_storage_bytes * 0.80) or (now - mtime) > self.retention_seconds:
                        try:
                            f_size = os.path.getsize(path)
                            os.remove(path)
                            total_size -= f_size
                            pruned_trace_ids.append(trace_id)
                        except OSError:
                            pass

                # Purge pruned spans from SQLite using our persistent write connection inside BEGIN IMMEDIATE
                if pruned_trace_ids and self._conn is not None:
                    placeholders = ",".join("?" * len(pruned_trace_ids))

                    def _do_delete():
                        with self._lock:
                            if self._conn is None:
                                return
                            self._conn.execute("BEGIN IMMEDIATE;")
                            try:
                                self._conn.execute(
                                    f"DELETE FROM spans WHERE trace_id IN ({placeholders})",
                                    pruned_trace_ids,
                                )
                                self._conn.execute("COMMIT;")
                            except Exception:
                                try:
                                    self._conn.execute("ROLLBACK;")
                                except sqlite3.Error:
                                    pass
                                raise

                    self._run_with_busy_retry(_do_delete)
        except Exception as e:
            print(f"[AgentTrace] Pruning error: {e}", file=sys.stderr)

    @staticmethod
    def _safe_stderr(msg: str):
        try:
            print(msg, file=sys.stderr)
        except Exception:
            pass

    @staticmethod
    def _safe_json_dumps(obj: Any) -> str:
        try:
            return json.dumps(obj, default=str)
        except Exception:
            return json.dumps(repr(obj))

    def _snapshot_span(self, span: AgentSpan) -> Dict[str, Any]:
        """Snapshots span dicts & serializes JSON payloads safely on caller thread."""
        sd = span.to_dict()
        safe_attrs = _sanitize_trace_value(sd.get("attributes", {}))
        safe_events = _sanitize_trace_value(sd.get("events", []))
        sd["attributes"] = safe_attrs
        sd["events"] = safe_events
        attrs_json = json.dumps(safe_attrs, default=str)
        events_json = json.dumps(safe_events, default=str)
        jsonl_line = json.dumps(sd, default=str) + "\n"

        snap = dict(sd)
        snap["attributes"] = json.loads(attrs_json)
        snap["events"] = json.loads(events_json)
        snap["_attrs_json"] = attrs_json
        snap["_events_json"] = events_json
        snap["_jsonl_line"] = jsonl_line
        return snap

    def _commit_batch(self, span_dicts: List[Dict[str, Any]]):
        if not span_dicts:
            return

        # 1. Grouped JSONL appends (1 open+write+close per trace_id per batch)
        grouped_lines: Dict[str, List[str]] = {}
        rows: List[Tuple[Any, ...]] = []
        for sd in span_dicts:
            tid = str(sd.get("trace_id", ""))
            jsonl_line = sd.get("_jsonl_line")
            if jsonl_line is None:
                jsonl_line = self._safe_json_dumps({k: v for k, v in sd.items() if not str(k).startswith("_")}) + "\n"
            attrs_json = sd.get("_attrs_json")
            if attrs_json is None:
                attrs_json = self._safe_json_dumps(sd.get("attributes", {}))
            events_json = sd.get("_events_json")
            if events_json is None:
                events_json = self._safe_json_dumps(sd.get("events", []))

            if _SAFE_TRACE_ID_RE.fullmatch(tid):
                grouped_lines.setdefault(tid, []).append(jsonl_line)
            else:
                self._safe_stderr("[AgentTrace] Warning: rejected unsafe trace_id for JSONL write")

            rows.append((
                sd["span_id"],
                sd["trace_id"],
                sd.get("parent_span_id"),
                sd["name"],
                sd["kind"],
                sd["start_time_ns"],
                sd.get("end_time_ns"),
                sd.get("duration_ms"),
                sd["status"],
                sd.get("status_message"),
                attrs_json,
                events_json,
            ))

        for tid, lines in grouped_lines.items():
            jsonl_path = os.path.join(self.base_dir, f"{tid}.jsonl")
            payload_bytes = "".join(lines).encode("utf-8")
            try:
                fd = os.open(
                    jsonl_path,
                    os.O_WRONLY | os.O_APPEND | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0),
                    0o600,
                )
                try:
                    os.write(fd, payload_bytes)
                finally:
                    os.close(fd)
            except OSError as e:
                self._safe_stderr(f"[AgentTrace] Warning appending JSONL: {e}")

        # 2. Single batched BEGIN IMMEDIATE transaction into SQLite WAL
        def _do_insert():
            with self._lock:
                if self._conn is None:
                    return False
                cur = self._conn.cursor()
                cur.execute("BEGIN IMMEDIATE;")
                try:
                    cur.executemany(
                        """
                        INSERT OR REPLACE INTO spans (
                            span_id, trace_id, parent_span_id, name, kind,
                            start_time_ns, end_time_ns, duration_ms, status,
                            status_message, attributes_json, events_json
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        rows,
                    )
                    cur.execute("COMMIT;")
                    return True
                except Exception:
                    try:
                        cur.execute("ROLLBACK;")
                    except sqlite3.Error:
                        pass
                    raise

        try:
            committed = self._run_with_busy_retry(_do_insert)
            if committed:
                self.stats["committed_spans"] += len(rows)
                self.stats["batches_committed"] += 1
        except Exception as e:
            self.stats["sqlite_errors"] += 1
            self._safe_stderr(f"[AgentTrace] Warning inserting SQLite batch: {e}")

        # 3. Off-path FIFO prune maintenance every 200 spans committed
        self._write_count += len(rows)
        if self._write_count >= 200:
            self._write_count = 0
            self._check_and_prune()

    def _writer_loop(self):
        interval_s = self.flush_interval_ms / 1000.0
        stopping = False
        while not stopping:
            span_dicts: List[Dict[str, Any]] = []
            flush_events: List[threading.Event] = []
            stop_events: List[threading.Event] = []

            try:
                try:
                    first = self._write_queue.get(timeout=interval_s)
                except queue.Empty:
                    continue

                items = [first]
                limit = self.batch_size
                while len(items) < limit:
                    try:
                        items.append(self._write_queue.get_nowait())
                    except queue.Empty:
                        break

                for kind, payload in items:
                    if kind == "SPAN":
                        span_dicts.append(payload)
                    elif kind == "FLUSH":
                        flush_events.append(payload)
                    elif kind == "STOP":
                        stopping = True
                        stop_events.append(payload)

                if span_dicts:
                    try:
                        self._commit_batch(span_dicts)
                    except Exception as e:
                        self.stats["dropped_spans"] += len(span_dicts)
                        self.stats["sqlite_errors"] += 1
                        self._safe_stderr(f"[AgentTrace] Writer batch error: {e}")
            except Exception as e:
                self.stats["sqlite_errors"] += 1
                self._safe_stderr(f"[AgentTrace] Writer loop error: {e}")
            finally:
                for ev in flush_events:
                    ev.set()

            if stopping:
                # Drain any remaining queued spans so zero records are dropped on close()
                while True:
                    rem_spans: List[Dict[str, Any]] = []
                    rem_flushes: List[threading.Event] = []
                    try:
                        for _ in range(self.batch_size):
                            try:
                                k, p = self._write_queue.get_nowait()
                            except queue.Empty:
                                break
                            if k == "SPAN":
                                rem_spans.append(p)
                            elif k == "FLUSH":
                                rem_flushes.append(p)
                            elif k == "STOP":
                                stop_events.append(p)
                        if not rem_spans and not rem_flushes:
                            break
                        if rem_spans:
                            try:
                                self._commit_batch(rem_spans)
                            except Exception as e:
                                self.stats["dropped_spans"] += len(rem_spans)
                                self.stats["sqlite_errors"] += 1
                                self._safe_stderr(f"[AgentTrace] Writer drain error: {e}")
                    except Exception as e:
                        self.stats["sqlite_errors"] += 1
                        self._safe_stderr(f"[AgentTrace] Writer drain loop error: {e}")
                        break
                    finally:
                        for ev in rem_flushes:
                            ev.set()
                for ev in stop_events:
                    ev.set()

    def record_span(self, span: AgentSpan):
        if self._closed:
            return
        span_dict = self._snapshot_span(span)
        if not self.async_batching:
            self._commit_batch([span_dict])
            self.stats["enqueued_spans"] += 1
            return

        try:
            self._write_queue.put_nowait(("SPAN", span_dict))
            self.stats["enqueued_spans"] += 1
        except queue.Full:
            try:
                self._write_queue.put(("SPAN", span_dict), timeout=0.05)
                self.stats["enqueued_spans"] += 1
            except queue.Full:
                self.stats["dropped_spans"] += 1

    def flush(self, timeout: float = 5.0) -> bool:
        """Blocks until all previously queued spans are committed to JSONL + SQLite WAL."""
        if not self.async_batching or self._closed:
            return True
        if self._writer_thread is None or not self._writer_thread.is_alive():
            return False
        evt = threading.Event()
        try:
            self._write_queue.put(("FLUSH", evt), timeout=timeout)
        except queue.Full:
            return False
        return evt.wait(timeout=timeout)

    def _discover_db_files(self) -> List[str]:
        files: List[str] = []
        seen = set()
        if os.path.exists(self.db_path):
            abs_self = os.path.abspath(self.db_path)
            files.append(abs_self)
            seen.add(abs_self)
        try:
            for entry in os.scandir(self.base_dir):
                if entry.is_file() and (
                    entry.name == "agenttrace.db"
                    or (entry.name.startswith("agenttrace_pid_") and entry.name.endswith(".db"))
                ):
                    ap = os.path.abspath(entry.path)
                    if ap not in seen:
                        files.append(ap)
                        seen.add(ap)
        except OSError:
            pass
        return files

    def _open_readonly(self, db_path: str) -> sqlite3.Connection:
        db_uri = pathlib.Path(db_path).resolve().as_uri() + "?mode=ro"
        conn = sqlite3.connect(db_uri, uri=True, timeout=10.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only=ON;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    def get_trace_spans(self, trace_id: str) -> List[Dict[str, Any]]:
        self.flush(timeout=5.0)
        spans_by_id: Dict[str, Dict[str, Any]] = {}
        for db_file in self._discover_db_files():
            conn = None
            try:
                conn = self._open_readonly(db_file)
                cur = conn.cursor()
                cur.execute("SELECT * FROM spans WHERE trace_id = ? ORDER BY start_time_ns ASC", (trace_id,))
                for r in cur.fetchall():
                    d = dict(r)
                    d["attributes"] = json.loads(d.pop("attributes_json", "{}"))
                    d["events"] = json.loads(d.pop("events_json", "[]"))
                    spans_by_id[d["span_id"]] = d
            except Exception:
                pass
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass
        return sorted(spans_by_id.values(), key=lambda x: x.get("start_time_ns") or 0)

    def list_traces(self, limit: int = 50) -> List[Dict[str, Any]]:
        self.flush(timeout=5.0)
        merged: Dict[str, Dict[str, Any]] = {}
        for db_file in self._discover_db_files():
            conn = None
            try:
                conn = self._open_readonly(db_file)
                cur = conn.cursor()
                cur.execute("""
                    SELECT
                        trace_id,
                        COUNT(*) as total_spans,
                        MIN(start_time_ns) as start_time_ns,
                        MAX(end_time_ns) as end_time_ns,
                        GROUP_CONCAT(DISTINCT kind) as kinds,
                        SUM(CASE WHEN status = 'ERROR' THEN 1 ELSE 0 END) as error_count
                    FROM spans
                    GROUP BY trace_id
                """)
                for r in cur.fetchall():
                    tid = r["trace_id"]
                    kinds_set = {k for k in (r["kinds"] or "").split(",") if k}
                    if tid not in merged:
                        merged[tid] = {
                            "trace_id": tid,
                            "total_spans": int(r["total_spans"] or 0),
                            "start_time_ns": r["start_time_ns"],
                            "end_time_ns": r["end_time_ns"],
                            "_kinds": kinds_set,
                            "error_count": int(r["error_count"] or 0),
                        }
                    else:
                        acc = merged[tid]
                        acc["total_spans"] += int(r["total_spans"] or 0)
                        if r["start_time_ns"] is not None:
                            acc["start_time_ns"] = (
                                r["start_time_ns"]
                                if acc["start_time_ns"] is None
                                else min(acc["start_time_ns"], r["start_time_ns"])
                            )
                        if r["end_time_ns"] is not None:
                            acc["end_time_ns"] = (
                                r["end_time_ns"]
                                if acc["end_time_ns"] is None
                                else max(acc["end_time_ns"], r["end_time_ns"])
                            )
                        acc["_kinds"].update(kinds_set)
                        acc["error_count"] += int(r["error_count"] or 0)
            except Exception:
                pass
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass

        out: List[Dict[str, Any]] = []
        for acc in merged.values():
            st_ns = acc["start_time_ns"]
            en_ns = acc["end_time_ns"]
            dur_ms = round(((en_ns - st_ns) / 1_000_000.0), 2) if (en_ns is not None and st_ns is not None) else 0.0
            out.append({
                "trace_id": acc["trace_id"],
                "total_spans": acc["total_spans"],
                "start_time_ns": st_ns,
                "end_time_ns": en_ns,
                "total_duration_ms": dur_ms,
                "kinds": ",".join(sorted(acc["_kinds"])),
                "error_count": acc["error_count"],
            })

        out.sort(key=lambda x: x["start_time_ns"] or 0, reverse=True)
        return out[:limit]

    def close(self):
        """Flushes queued spans, stops writer thread cleanly, and closes SQLite connection."""
        if self._closed:
            return
        self._closed = True
        if self._writer_thread is not None and self._writer_thread.is_alive():
            evt = threading.Event()
            try:
                self._write_queue.put(("STOP", evt), timeout=2.0)
                evt.wait(timeout=3.0)
            except Exception:
                pass
            self._writer_thread.join(timeout=3.0)

        with self._lock:
            if hasattr(self, "_conn") and self._conn is not None:
                try:
                    self._conn.close()
                except Exception:
                    pass
                self._conn = None


# -----------------------------------------------------------------------------
# OpenTelemetry (OTLP) HTTP/JSON Exporter
# -----------------------------------------------------------------------------

class OTLPExporter:
    """
    Zero-dependency exporter converting AgentTrace spans into standard OpenTelemetry
    OTLP/HTTP JSON payloads (POST /v1/traces) compatible with Jaeger, Tempo, Honeycomb.
    """

    _SEMCONV_KEY_MAP = {
        "prompt_tokens": "gen_ai.usage.input_tokens",
        "completion_tokens": "gen_ai.usage.output_tokens",
        "gen_ai.usage.prompt_tokens": "gen_ai.usage.input_tokens",
        "gen_ai.usage.completion_tokens": "gen_ai.usage.output_tokens",
        "model": "gen_ai.request.model",
    }

    def __init__(self, endpoint_url: str = "http://localhost:4318/v1/traces", service_name: str = "agent-service"):
        self.endpoint_url = endpoint_url
        self.service_name = service_name

    def serialize_spans(self, spans: List[Union[AgentSpan, Dict[str, Any]]]) -> Dict[str, Any]:
        """Converts AgentSpans (or stored span dicts) into the official OpenTelemetry OTLP JSON trace envelope."""
        otlp_spans = []
        for raw_span in spans:
            s = AgentSpan.from_dict(raw_span) if isinstance(raw_span, dict) else raw_span
            attrs = s.attributes or {}
            otlp_attrs = []
            for k, v in attrs.items():
                mapped_key = self._SEMCONV_KEY_MAP.get(k, k)
                if mapped_key != k and mapped_key in attrs:
                    continue
                if isinstance(v, bool):
                    val = {"boolValue": v}
                elif isinstance(v, int):
                    val = {"intValue": str(v)}
                elif isinstance(v, float):
                    val = {"doubleValue": float(v)}
                else:
                    val = {"stringValue": str(v)}
                otlp_attrs.append({"key": mapped_key, "value": val})

            otlp_spans.append({
                "traceId": s.trace_id,
                "spanId": s.span_id,
                "parentSpanId": s.parent_span_id or "",
                "name": s.name,
                "kind": 1 if s.kind == SpanKind.INTERNAL else 2,
                "startTimeUnixNano": str(s.start_time_ns),
                "endTimeUnixNano": str(s.end_time_ns or s.start_time_ns),
                "attributes": otlp_attrs,
                "status": {
                    "code": 1 if s.status == SpanStatus.OK else (2 if s.status == SpanStatus.ERROR else 0),
                    "message": s.status_message or ""
                }
            })

        return {
            "resourceSpans": [
                {
                    "resource": {
                        "attributes": [
                            {"key": "service.name", "value": {"stringValue": self.service_name}},
                            {"key": "telemetry.sdk.name", "value": {"stringValue": "AgentTrace"}},
                            {"key": "telemetry.sdk.version", "value": {"stringValue": "0.1.0"}}
                        ]
                    },
                    "scopeSpans": [
                        {
                            "scope": {"name": "agenttrace.core", "version": "0.1.0"},
                            "spans": otlp_spans
                        }
                    ]
                }
            ]
        }

    def export(self, spans: List[AgentSpan], timeout: int = 5) -> bool:
        if not spans:
            return True
        parsed = urllib.parse.urlparse(self.endpoint_url)
        if parsed.scheme not in ("http", "https"):
            print(f"[AgentTrace OTLPExporter] Rejected unsupported scheme: {parsed.scheme!r}", file=sys.stderr)
            return False
        payload = self.serialize_spans(spans)
        data = json.dumps(payload, default=str).encode("utf-8")
        req = urllib.request.Request(self.endpoint_url, data=data, method="POST")
        req.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status in (200, 202)
        except Exception as e:
            safe_target = f"{parsed.scheme}://{parsed.hostname or ''}{f':{parsed.port}' if parsed.port else ''}{parsed.path}"
            print(f"[AgentTrace OTLPExporter] Error exporting to {safe_target}: {e}", file=sys.stderr)
            return False


# -----------------------------------------------------------------------------
# Tracer & Context Management
# -----------------------------------------------------------------------------

class AgentTracer:
    """
    Context-aware tracer managing nested span hierarchies and storage dispatch.
    """
    def __init__(
        self,
        service_name: str = "agent-service",
        storage_dir: Optional[str] = None,
        max_storage_mb: float = 250.0,
        min_disk_free_gb: float = 5.0,
        retention_days: int = 7,
        storage: Optional[TelemetryStore] = None,
        shard_by_pid: Optional[bool] = None,
        async_batching: Optional[bool] = None,
        batch_size: int = 128,
        flush_interval_ms: float = 25.0,
    ):
        self.service_name = service_name
        if storage is not None:
            self.storage: TelemetryStore = storage
        else:
            self.storage = TraceStorage(
                base_dir=storage_dir,
                max_storage_mb=max_storage_mb,
                min_disk_free_gb=min_disk_free_gb,
                retention_days=retention_days,
                async_batching=async_batching,
                batch_size=batch_size,
                flush_interval_ms=flush_interval_ms,
                shard_by_pid=shard_by_pid,
            )
        self._span_stack_var: contextvars.ContextVar[Tuple[AgentSpan, ...]] = contextvars.ContextVar(
            f"agenttrace_span_stack_{id(self)}", default=()
        )

    def flush(self, timeout: float = 5.0) -> bool:
        """Flushes any buffered async telemetry spans to persistent storage."""
        if hasattr(self, "storage") and self.storage is not None and hasattr(self.storage, "flush"):
            return bool(self.storage.flush(timeout=timeout))
        return True

    def _get_stack(self) -> List[AgentSpan]:
        return list(self._span_stack_var.get())

    def get_current_span(self) -> Optional[AgentSpan]:
        stack = self._span_stack_var.get()
        return stack[-1] if stack else None

    @contextlib.contextmanager
    def span(
        self,
        name: str,
        kind: SpanKind = SpanKind.INTERNAL,
        trace_id: Optional[str] = None,
        parent_span_id: Optional[str] = None,
        attributes: Optional[Dict[str, Any]] = None
    ):
        parent = self.get_current_span()
        resolved_trace_id = trace_id or (parent.trace_id if parent else generate_trace_id())
        resolved_parent_id = parent_span_id or (parent.span_id if parent else None)

        span_obj = AgentSpan(
            name=name,
            trace_id=resolved_trace_id,
            parent_span_id=resolved_parent_id,
            kind=kind,
            attributes=dict(attributes) if attributes else {}
        )

        token = self._span_stack_var.set(self._span_stack_var.get() + (span_obj,))
        try:
            yield span_obj
            span_obj.finish(status=SpanStatus.OK)
        except Exception as e:
            span_obj.finish(status=SpanStatus.ERROR, message=str(e))
            span_obj.add_event("exception", {"exception.type": type(e).__name__, "exception.message": str(e)})
            raise
        finally:
            try:
                self._span_stack_var.reset(token)
            except ValueError:
                cur = self._span_stack_var.get()
                if span_obj in cur:
                    idx = len(cur) - 1 - cur[::-1].index(span_obj)
                    self._span_stack_var.set(cur[:idx] + cur[idx + 1:])
            try:
                self.storage.record_span(span_obj)
            except Exception as rec_err:
                print(f"[AgentTrace] Warning: record_span failed: {rec_err}", file=sys.stderr)

    def trace_agent_loop(self, agent_name: str, max_turns: int = 30):
        """Decorator for tracing an entire autonomous agent task loop."""
        def decorator(func: Callable):
            def wrapper(*args, **kwargs):
                trace_id = generate_trace_id()
                with self.span(f"agent.{agent_name}.loop", kind=SpanKind.AGENT, trace_id=trace_id) as s:
                    s.set_attribute("agent.name", agent_name)
                    s.set_attribute("agent.max_turns", max_turns)
                    return func(*args, **kwargs)
            return wrapper
        return decorator

    def trace_tool_call(self, tool_name: str, transport: str = "direct"):
        """Decorator for tracing discrete tool invocations."""
        def decorator(func: Callable):
            def wrapper(*args, **kwargs):
                with self.span(f"tool.{tool_name}", kind=SpanKind.TOOL) as s:
                    s.set_attribute("tool.name", tool_name)
                    s.set_attribute("tool.transport", transport)
                    t0 = time.perf_counter()
                    try:
                        res = func(*args, **kwargs)
                        s.set_attribute("tool.latency_ms", round((time.perf_counter() - t0) * 1000.0, 3))
                        return res
                    except Exception as e:
                        s.set_attribute("tool.error", str(e))
                        raise
            return wrapper
        return decorator

    def inject_trace_headers(self, headers: Optional[Dict[str, str]] = None) -> Dict[str, str]:
        """Injects W3C traceparent and HyperGate headers into outbound request dictionary."""
        out = dict(headers or {})
        span = self.get_current_span()
        if span:
            out["traceparent"] = format_traceparent(span.trace_id, span.span_id)
            out["x-hypergate-trace-id"] = span.trace_id
        return out

    def extract_trace_headers(self, headers: Dict[str, str]) -> Tuple[Optional[str], Optional[str]]:
        """Extracts (trace_id, parent_span_id) from incoming W3C or HyperGate headers."""
        tp = headers.get("traceparent") or headers.get("Traceparent")
        if tp:
            parsed = parse_traceparent(tp)
            if parsed:
                return parsed[1], parsed[2]
        hg_id = headers.get("x-hypergate-trace-id") or headers.get("X-HyperGate-Trace-Id")
        if hg_id and _SAFE_TRACE_ID_RE.fullmatch(str(hg_id)):
            return str(hg_id), None
        return None, None

    def record_circuit_breaker_trip(
        self,
        span: AgentSpan,
        budget_limit_usd: float,
        rolling_cost_usd: float,
        reason: str
    ):
        """
        Explicit circuit-breaker fail-closed termination.
        Emits standard circuit_breaker.tripped event and sets 429 status.
        """
        span.set_attribute("circuit_tripped", True)
        span.set_attribute("circuit.limit_usd", budget_limit_usd)
        span.set_attribute("circuit.rolling_cost_usd", rolling_cost_usd)
        span.set_attribute("circuit.reason", reason)
        span.set_attribute("status_code", 429)
        span.add_event("circuit_breaker.tripped", {
            "limit_usd": budget_limit_usd,
            "rolling_cost_usd": rolling_cost_usd,
            "reason": reason
        })
        span.finish(status=SpanStatus.ERROR, message=f"Circuit Breaker Tripped (429): {reason}")

    def print_tree(self, trace_id: Optional[str] = None):
        """Ergonomic helper: Prints an ASCII execution tree directly to the terminal."""
        tid = trace_id
        if not tid:
            recent = self.storage.list_traces(limit=1)
            if recent:
                tid = recent[0]["trace_id"]
        if not tid:
            print("ℹ️ [AgentTrace] No recorded traces found to render.")
            return
        # Lazy import cli to prevent circular dependencies
        try:
            from .cli import print_trace_tree
        except ImportError:
            from cli import print_trace_tree
        print_trace_tree(self.storage, tid)

    def close(self):
        """Closes the underlying trace storage resources."""
        if hasattr(self, "storage") and self.storage is not None:
            self.storage.close()


# Global Default Tracer Instance
_GLOBAL_TRACER: Optional[AgentTracer] = None

def get_tracer(service_name: str = "agent-service", storage_dir: Optional[str] = None) -> AgentTracer:
    global _GLOBAL_TRACER
    if _GLOBAL_TRACER is None:
        _GLOBAL_TRACER = AgentTracer(service_name=service_name, storage_dir=storage_dir)
    return _GLOBAL_TRACER


# -----------------------------------------------------------------------------
# Golden-Path Trajectory Grader Algorithm
# -----------------------------------------------------------------------------

DEFAULT_VOLATILE_KEYS = {"timestamp", "time", "date", "request_id", "trace_id", "span_id", "nonce", "t_start_ns"}

def _sanitize_parameters(data: Any, volatile_keys: set) -> Any:
    if isinstance(data, dict):
        return {k: _sanitize_parameters(v, volatile_keys) for k, v in data.items() if k not in volatile_keys}
    if isinstance(data, list):
        return [_sanitize_parameters(item, volatile_keys) for item in data]
    return data

def _fingerprint_step(step: Dict[str, Any], volatile_keys: set) -> str:
    sanitized_input = _sanitize_parameters(step.get("input", {}), volatile_keys)
    canonical_json = json.dumps(sanitized_input, sort_keys=True)
    return f"{step.get('name', 'UNKNOWN')}::{canonical_json}"

def compute_structural_distance(
    actual_steps: List[Dict[str, Any]], 
    golden_steps: List[Dict[str, Any]],
    volatile_keys: set = DEFAULT_VOLATILE_KEYS
) -> Tuple[int, List[str]]:
    """
    Computes Levenshtein edit distance over canonical tool invocation tokens.
    Returns (edit_distance, human_readable_diffs).
    """
    seq1 = [_fingerprint_step(s, volatile_keys) for s in actual_steps]
    seq2 = [_fingerprint_step(s, volatile_keys) for s in golden_steps]

    # Fast paths for identical or empty trajectories
    if seq1 == seq2:
        return 0, []
    if not seq1:
        return len(seq2), [f"[+] MISSING_GOLDEN_TOOL: {s}" for s in seq2]
    if not seq2:
        return len(seq1), [f"[-] REDUNDANT_TOOL_CALL: {s}" for s in seq1]

    m, n = len(seq1), len(seq2)
    dp = [[0] * (n + 1) for _ in range(m + 1)]

    for i in range(m + 1): dp[i][0] = i
    for j in range(n + 1): dp[0][j] = j

    for i in range(1, m + 1):
        for j in range(1, n + 1):
            if seq1[i - 1] == seq2[j - 1]:
                dp[i][j] = dp[i - 1][j - 1]
            else:
                dp[i][j] = 1 + min(dp[i - 1][j], dp[i][j - 1], dp[i - 1][j - 1])

    diffs = []
    i, j = m, n
    while i > 0 or j > 0:
        if i > 0 and j > 0 and seq1[i - 1] == seq2[j - 1]:
            i -= 1; j -= 1
        elif i > 0 and (j == 0 or dp[i][j] == dp[i - 1][j] + 1):
            diffs.append(f"[-] REDUNDANT_TOOL_CALL: {seq1[i - 1]}")
            i -= 1
        elif j > 0 and (i == 0 or dp[i][j] == dp[i][j - 1] + 1):
            diffs.append(f"[+] MISSING_GOLDEN_TOOL: {seq2[j - 1]}")
            j -= 1
        else:
            diffs.append(f"[~] PARAM_MISMATCH: Actual({seq1[i - 1]}) != Golden({seq2[j - 1]})")
            i -= 1; j -= 1

    diffs.reverse()
    return dp[m][n], diffs

def evaluate_trajectory_gate(
    actual_trace: Dict[str, Any],
    golden_trace: Dict[str, Any],
    max_edit_distance: int = 0,
    cost_tolerance_ratio: float = 1.25,
    latency_tolerance_ratio: float = 1.50
) -> Dict[str, Any]:
    """
    Composite evaluation gate for CI.
    Passes if structural edit distance is within bounds AND cost/latency do not blow out.
    """
    actual_steps = actual_trace.get("steps", [])
    golden_steps = golden_trace.get("steps", [])

    edit_dist, diffs = compute_structural_distance(actual_steps, golden_steps)

    actual_cost = actual_trace.get("total_cost_usd", 0.0)
    golden_cost = max(golden_trace.get("total_cost_usd", 0.00001), 0.00001)
    cost_ratio = actual_cost / golden_cost

    actual_latency = actual_trace.get("duration_ms", 0.0)
    golden_latency = max(golden_trace.get("duration_ms", 1.0), 1.0)
    latency_ratio = actual_latency / golden_latency

    passed = (
        edit_dist <= max_edit_distance and
        cost_ratio <= cost_tolerance_ratio and
        latency_ratio <= latency_tolerance_ratio
    )

    return {
        "passed": passed,
        "structural_edit_distance": edit_dist,
        "diffs": diffs,
        "cost_ratio": round(cost_ratio, 3),
        "latency_ratio": round(latency_ratio, 3),
        "verdict": "MERGE_APPROVED" if passed else "REGRESSION_DETECTED_BLOCKED"
    }


if __name__ == "__main__":
    try:
        from .cli import main as _cli_main
    except ImportError:
        from cli import main as _cli_main
    _cli_main()
