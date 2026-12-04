# AgentTrace Standalone Stress & Security Report

> Generated automatically by `benchmarks/stress_and_security.py` at `2026-12-04T00:22:27.533496+00:00`

## Host & Provenance
- **Git Commit:** `workspace` | **Platform:** `Linux-6.6.159+-x86_64-with-glibc2.39` (`x86_64`, `12` CPUs)
- **Python:** `3.13.16` | **Peak RSS:** `109.64 MB` | **Elapsed:** `3.754 s`

## 1. Multi-Process Span Flood Stress
- **Shared SQLite WAL + Live Reader:** `50000/50000` committed (**34255.6 spans/s**), drops=`0`, sqlite_errors=`0`, WAL=`86693072 bytes`
- **PID-Sharded SQLite WAL + Cross-Shard Read:** `50000/50000` committed (**52192.9 spans/s**), drops=`0`, sqlite_errors=`0`, queried=`50000`

## 2. Security Vulnerability & Exploit Matrix
- **Summary:** `8` checks | `8` blocked | `0` failures

| ID | Category | Attack Vector | Result | Latency | Details |
| :--- | :--- | :--- | :---: | :---: | :--- |
| `AT-SEC-01` | W3C_HeaderFuzz | `All-zero W3C trace_id` | **BLOCKED_BY_DEFAULT** | 0.025 ms | parse_traceparent -> None |
| `AT-SEC-02` | W3C_HeaderFuzz | `All-zero W3C parent_span_id` | **BLOCKED_BY_DEFAULT** | 0.009 ms | parse_traceparent -> None |
| `AT-SEC-03` | W3C_HeaderFuzz | `Reserved version ff rejected` | **BLOCKED_BY_DEFAULT** | 0.004 ms | parse_traceparent -> None |
| `AT-SEC-04` | W3C_HeaderFuzz | `CRLF header injection in traceparent` | **BLOCKED_BY_DEFAULT** | 0.001 ms | parse_traceparent -> None |
| `AT-SEC-05` | W3C_HeaderFuzz | `Oversized 50 KB traceparent string` | **BLOCKED_BY_DEFAULT** | 0.001 ms | parse_traceparent -> None |
| `AT-SEC-06` | W3C_HeaderFuzz | `extract_trace_headers rejects spoofed/CRLF traceparent` | **BLOCKED_BY_DEFAULT** | 10.384 ms | extract -> (None, None) |
| `AT-SEC-07` | AttributeBombDoS | `300KB string + circular dict + SQLi in span attributes` | **BLOCKED_BY_DEFAULT** | 1.978 ms | persisted_spans=1 |
| `AT-SEC-08` | StateIntegrity | `Caller dict mutation post-span cannot corrupt stored telemetry` | **BLOCKED_BY_DEFAULT** | 0.655 ms | stored={'secret': 'original'} |
