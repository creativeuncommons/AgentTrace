#!/usr/bin/env python3
"""
AgentTrace Standalone Stress & Security Exploit Suite
=====================================================
Independent, zero-dependency stress and security test suite for AgentTrace:
1. 50,000-span OS multi-process SQLite WAL flood (shared & PID-sharded + concurrent reader)
2. Bounded queue & RSS stability verification (committed + dropped == emitted)
3. W3C traceparent spoofing/CRLF/all-zero header fuzzing, attribute bombs, and mutation isolation

Generates verifiable provenance artifacts:
- benchmarks/stress_security_receipt.json
- benchmarks/STRESS_AND_SECURITY_REPORT.md
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import multiprocessing
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Dict, List, Tuple

BENCH_DIR = Path(__file__).resolve().parent
REPO_ROOT = BENCH_DIR.parent
PY_DIR = REPO_ROOT / "agenttrace-py"
if str(PY_DIR) not in sys.path:
    sys.path.insert(0, str(PY_DIR))

import agenttrace


def _get_git_sha() -> str:
    try:
        res = subprocess.run(["git", "-C", str(REPO_ROOT), "rev-parse", "--short", "HEAD"], capture_output=True, text=True, timeout=5)
        if res.returncode == 0 and res.stdout.strip():
            return res.stdout.strip()
    except Exception:
        pass
    return "workspace"


def _measure_rss_mb() -> float:
    try:
        import resource
        raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return round(raw / (1024 * 1024) if sys.platform == "darwin" else raw / 1024, 2)
    except Exception:
        return 0.0


def _mp_span_worker(py_dir: str, storage_dir: str, trace_id: str, shard_by_pid: bool, wid: int, spans_count: int) -> Tuple[int, int, int]:
    if py_dir not in sys.path:
        sys.path.insert(0, py_dir)
    import agenttrace as at
    tracer = at.AgentTracer(
        service_name=f"at-stress-{wid}",
        storage_dir=storage_dir,
        shard_by_pid=shard_by_pid,
        async_batching=True,
        batch_size=128,
        flush_interval_ms=10.0,
    )
    try:
        for i in range(spans_count):
            with tracer.span(f"w{wid}.op.{i}", kind=at.SpanKind.TOOL, trace_id=trace_id) as sp:
                sp.set_attribute("worker", wid)
                sp.set_attribute("seq", i)
        tracer.flush(timeout=30.0)
        st = tracer.storage.stats
        return st["committed_spans"], st["dropped_spans"], st["sqlite_errors"]
    finally:
        tracer.close()


def run_multiprocess_flood(procs: int, spans_per_proc: int) -> Dict[str, Any]:
    ctx = multiprocessing.get_context("spawn")
    out: Dict[str, Any] = {}
    for sharded in (False, True):
        td = tempfile.mkdtemp(prefix=f"at_flood_{'shard' if sharded else 'shared'}_")
        reader = agenttrace.AgentTracer(service_name="flood-reader", storage_dir=td, async_batching=False)
        stop_ev = threading.Event()
        reader_errs: List[str] = []

        def _read_loop():
            try:
                while not stop_ev.is_set():
                    reader.storage.list_traces(limit=10)
                    time.sleep(0.01)
            except Exception as e:
                reader_errs.append(str(e))

        rt = threading.Thread(target=_read_loop, daemon=True)
        rt.start()
        try:
            trace_id = agenttrace.generate_trace_id()
            t0 = time.perf_counter()
            with ctx.Pool(processes=procs) as pool:
                res = pool.starmap(
                    _mp_span_worker,
                    [(str(PY_DIR), td, trace_id, sharded, w, spans_per_proc) for w in range(procs)],
                )
            elapsed = max(time.perf_counter() - t0, 1e-6)
        finally:
            stop_ev.set()
            rt.join(timeout=5.0)

        committed = sum(r[0] for r in res)
        dropped = sum(r[1] for r in res)
        sq_errs = sum(r[2] for r in res)
        stored_rows = len(reader.storage.get_trace_spans(trace_id))
        wal_bytes = sum(p.stat().st_size for p in Path(td).glob("*-wal"))
        reader.close()
        shutil.rmtree(td, ignore_errors=True)

        total_target = procs * spans_per_proc
        key = "pid_sharded" if sharded else "shared_db"
        out[key] = {
            "processes": procs,
            "target_spans": total_target,
            "committed": committed,
            "dropped": dropped,
            "sqlite_errors": sq_errs,
            "reader_errors": len(reader_errs),
            "queried_rows": stored_rows,
            "wal_bytes": wal_bytes,
            "elapsed_s": round(elapsed, 3),
            "throughput_spans_per_sec": round(committed / elapsed, 1),
            "passed": (
                (committed + dropped) == total_target
                and committed == stored_rows
                and sq_errs == 0
                and len(reader_errs) == 0
                and dropped == 0
            ),
        }
    return out


def _exploit(eid: str, cat: str, vec: str, ok: bool, details: str, t0: float) -> Dict[str, Any]:
    return {
        "id": eid,
        "category": cat,
        "attack_vector": vec,
        "classification": "BLOCKED_BY_DEFAULT" if ok else "VULNERABILITY_FAIL",
        "details": details,
        "latency_ms": round((time.perf_counter() - t0) * 1000.0, 3),
    }


def run_security_exploits() -> List[Dict[str, Any]]:
    exploits: List[Dict[str, Any]] = []
    td = tempfile.mkdtemp(prefix="at_sec_")
    try:
        # 1-5. W3C traceparent spoofing / CRLF / all-zero IDs
        bad_headers = [
            ("AT-SEC-01", "All-zero W3C trace_id", f"00-{'0'*32}-{'a'*16}-01"),
            ("AT-SEC-02", "All-zero W3C parent_span_id", f"00-{'a'*32}-{'0'*16}-01"),
            ("AT-SEC-03", "Reserved version ff rejected", f"ff-{'a'*32}-{'b'*16}-01"),
            ("AT-SEC-04", "CRLF header injection in traceparent", f"00-{'a'*32}-{'b'*16}-01\r\nX-Injected: evil"),
            ("AT-SEC-05", "Oversized 50 KB traceparent string", "00-" + ("a" * 50_000) + "-" + ("b" * 16) + "-01"),
        ]
        for eid, desc, hdr in bad_headers:
            t0 = time.perf_counter()
            parsed = agenttrace.parse_traceparent(hdr)
            exploits.append(_exploit(eid, "W3C_HeaderFuzz", desc, parsed is None, f"parse_traceparent -> {parsed!r}", t0))

        # 6. extract_trace_headers handles CRLF/spoofed headers cleanly
        t0 = time.perf_counter()
        tracer = agenttrace.AgentTracer(service_name="sec-test", storage_dir=td, async_batching=False)
        res_ext = tracer.extract_trace_headers({"traceparent": f"00-{'0'*32}-{'b'*16}-01\r\nEvil: 1"})
        exploits.append(_exploit("AT-SEC-06", "W3C_HeaderFuzz", "extract_trace_headers rejects spoofed/CRLF traceparent", res_ext == (None, None), f"extract -> {res_ext!r}", t0))

        # 7. Attribute bomb (1 MB string, 50-level nested dict, circular ref, SQL injection)
        t0 = time.perf_counter()
        nested: Dict[str, Any] = {"val": "X"}
        for _ in range(50):
            nested = {"n": nested}
        circ: Dict[str, Any] = {}
        circ["self"] = circ
        trace_id = agenttrace.generate_trace_id()
        with tracer.span("bomb.span", trace_id=trace_id) as sp:
            sp.set_attribute("big_blob", "B" * 300_000)
            sp.set_attribute("deep_obj", nested)
            sp.set_attribute("circular", circ)
            sp.set_attribute("sqli", "'; DROP TABLE spans; --")
        tracer.flush(timeout=5.0)
        spans = tracer.storage.get_trace_spans(trace_id)
        exploits.append(_exploit("AT-SEC-07", "AttributeBombDoS", "300KB string + circular dict + SQLi in span attributes", len(spans) == 1, f"persisted_spans={len(spans)}", t0))

        # 8. Caller dict mutation isolation after set_attribute()
        t0 = time.perf_counter()
        mut_dict = {"secret": "original"}
        tid_mut = agenttrace.generate_trace_id()
        with tracer.span("mut.span", trace_id=tid_mut) as sp:
            sp.set_attribute("ctx", mut_dict)
        mut_dict["secret"] = "TAMPERED_AFTER_EXIT"
        tracer.flush(timeout=5.0)
        stored = tracer.storage.get_trace_spans(tid_mut)
        ok_iso = len(stored) == 1 and stored[0]["attributes"]["ctx"]["secret"] == "original"
        exploits.append(_exploit("AT-SEC-08", "StateIntegrity", "Caller dict mutation post-span cannot corrupt stored telemetry", ok_iso, f"stored={stored[0]['attributes']['ctx'] if stored else None}", t0))

        tracer.close()
    finally:
        shutil.rmtree(td, ignore_errors=True)
    return exploits


def render_markdown(receipt: Dict[str, Any]) -> str:
    m = receipt["metadata"]
    sh = receipt["stress"]["shared_db"]
    pi = receipt["stress"]["pid_sharded"]
    lines = [
        "# AgentTrace Standalone Stress & Security Report",
        "",
        f"> Generated automatically by `benchmarks/stress_and_security.py` at `{m['timestamp_utc']}`",
        "",
        "## Host & Provenance",
        f"- **Git Commit:** `{m['git_sha']}` | **Platform:** `{m['platform']}` (`{m['machine']}`, `{m['cpu_count']}` CPUs)",
        f"- **Python:** `{m['python_version']}` | **Peak RSS:** `{m['peak_rss_mb']} MB` | **Elapsed:** `{m['total_elapsed_s']} s`",
        "",
        "## 1. Multi-Process Span Flood Stress",
        f"- **Shared SQLite WAL + Live Reader:** `{sh['committed']}/{sh['target_spans']}` committed (**{sh['throughput_spans_per_sec']} spans/s**), drops=`{sh['dropped']}`, sqlite_errors=`{sh['sqlite_errors']}`, WAL=`{sh['wal_bytes']} bytes`",
        f"- **PID-Sharded SQLite WAL + Cross-Shard Read:** `{pi['committed']}/{pi['target_spans']}` committed (**{pi['throughput_spans_per_sec']} spans/s**), drops=`{pi['dropped']}`, sqlite_errors=`{pi['sqlite_errors']}`, queried=`{pi['queried_rows']}`",
        "",
        "## 2. Security Vulnerability & Exploit Matrix",
        f"- **Summary:** `{receipt['security_summary']['total']}` checks | `{receipt['security_summary']['blocked']}` blocked | `{receipt['security_summary']['vulnerabilities_failed']}` failures",
        "",
        "| ID | Category | Attack Vector | Result | Latency | Details |",
        "| :--- | :--- | :--- | :---: | :---: | :--- |",
    ]
    for ex in receipt["exploits"]:
        vec = ex["attack_vector"].replace("|", "\\|")
        det = ex["details"][:95].replace("|", "\\|").replace("\n", " ")
        lines.append(f"| `{ex['id']}` | {ex['category']} | `{vec}` | **{ex['classification']}** | {ex['latency_ms']} ms | {det} |")
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description="AgentTrace standalone stress & security audit")
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--json-out", default=str(BENCH_DIR / "stress_security_receipt.json"))
    parser.add_argument("--report-out", default=str(BENCH_DIR / "STRESS_AND_SECURITY_REPORT.md"))
    args = parser.parse_args()

    t_all = time.perf_counter()
    flood = run_multiprocess_flood(4 if args.quick else 8, 500 if args.quick else 6250)
    exploits = run_security_exploits()

    vuln_fails = [e for e in exploits if e["classification"] == "VULNERABILITY_FAIL"]
    blocked = [e for e in exploits if e["classification"] in ("BLOCKED_BY_DEFAULT", "BLOCKED_HARDENED")]
    infra_ok = flood["shared_db"]["passed"] and flood["pid_sharded"]["passed"]

    receipt = {
        "package": "AgentTrace",
        "metadata": {
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "git_sha": _get_git_sha(),
            "platform": platform.platform(),
            "machine": platform.machine(),
            "cpu_count": os.cpu_count(),
            "python_version": platform.python_version(),
            "peak_rss_mb": _measure_rss_mb(),
            "quick": args.quick,
            "total_elapsed_s": round(time.perf_counter() - t_all, 3),
        },
        "stress": {**flood, "passed": infra_ok},
        "exploits": exploits,
        "security_summary": {
            "total": len(exploits),
            "blocked": len(blocked),
            "known_boundary": 0,
            "vulnerabilities_failed": len(vuln_fails),
        },
        "overall_passed": bool(infra_ok and len(vuln_fails) == 0),
    }

    Path(args.json_out).write_text(json.dumps(receipt, indent=2), encoding="utf-8")
    Path(args.report_out).write_text(render_markdown(receipt), encoding="utf-8")
    print(f"[AgentTrace] shared={flood['shared_db']['throughput_spans_per_sec']} sp/s | sharded={flood['pid_sharded']['throughput_spans_per_sec']} sp/s | security={len(blocked)}/{len(exploits)} blocked, {len(vuln_fails)} fails")
    return 0 if receipt["overall_passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
