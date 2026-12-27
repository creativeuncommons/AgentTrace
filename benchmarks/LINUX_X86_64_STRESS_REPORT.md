# AgentTrace Standalone Stress & Security Report

> Generated automatically by `benchmarks/stress_and_security.py` at `2026-12-27T03:04:52.724239+00:00`

## Host & Provenance
- **Git Commit:** `workspace` | **Platform:** `Linux-6.6.159+-x86_64-with-glibc2.39` (`x86_64`, `2` CPUs)
- **Python:** `3.13.18` | **Peak RSS:** `110.23 MB` | **Elapsed:** `12.032 s`

## 1. Multi-Process Span Flood Stress
- **Shared SQLite WAL + Live Reader:** `50000/50000` committed (**9539.4 spans/s**), drops=`0`, sqlite_errors=`0`, WAL=`168606912 bytes`
- **PID-Sharded SQLite WAL + Cross-Shard Read:** `50000/50000` committed (**9958.4 spans/s**), drops=`0`, sqlite_errors=`0`, queried=`50000`

## 2. Security Vulnerability & Exploit Matrix
- **Summary:** `8` checks | `8` blocked | `0` failures

| ID | Category | Attack Vector | Result | Latency | Details |
| :--- | :--- | :--- | :---: | :---: | :--- |
| `AT-SEC-01` | W3C_HeaderFuzz | `All-zero W3C trace_id` | **BLOCKED_BY_DEFAULT** | 0.029 ms | parse_traceparent -> None |
| `AT-SEC-02` | W3C_HeaderFuzz | `All-zero W3C parent_span_id` | **BLOCKED_BY_DEFAULT** | 0.011 ms | parse_traceparent -> None |
| `AT-SEC-03` | W3C_HeaderFuzz | `Reserved version ff rejected` | **BLOCKED_BY_DEFAULT** | 0.006 ms | parse_traceparent -> None |
| `AT-SEC-04` | W3C_HeaderFuzz | `CRLF header injection in traceparent` | **BLOCKED_BY_DEFAULT** | 0.002 ms | parse_traceparent -> None |
| `AT-SEC-05` | W3C_HeaderFuzz | `Oversized 50 KB traceparent string` | **BLOCKED_BY_DEFAULT** | 0.001 ms | parse_traceparent -> None |
| `AT-SEC-06` | W3C_HeaderFuzz | `extract_trace_headers rejects spoofed/CRLF traceparent` | **BLOCKED_BY_DEFAULT** | 10.205 ms | extract -> (None, None) |
| `AT-SEC-07` | AttributeBombDoS | `300KB string + circular dict + SQLi in span attributes` | **BLOCKED_BY_DEFAULT** | 1.899 ms | persisted_spans=1 |
| `AT-SEC-08` | StateIntegrity | `Caller dict mutation post-span cannot corrupt stored telemetry` | **BLOCKED_BY_DEFAULT** | 0.622 ms | stored={'secret': 'original'} |
