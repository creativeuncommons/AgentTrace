# 🌲 AgentTrace: Zero-Dependency Distributed Tracing for AI Agents & Tool IPC

[![License](https://img.shields.io/badge/License-MIT%20OR%20Apache--2.0-blue.svg)](LICENSE-APACHE)
[![Dependencies](https://img.shields.io/badge/Dependencies-Zero%20(Pure%20Stdlib)-brightgreen.svg)](agenttrace-py/)
[![Python](https://img.shields.io/badge/Python-3.10%2B-blue.svg)](https://www.python.org/)
[![W3C Trace Context](https://img.shields.io/badge/W3C-Trace%20Context%20RFC-blue.svg)](https://www.w3.org/TR/trace-context/)
[![CI Build](https://github.com/creativeuncommons/AgentTrace/actions/workflows/release.yml/badge.svg)](https://github.com/creativeuncommons/AgentTrace/actions)

**AgentTrace** is an ultra-lean, zero-external-dependency distributed tracing and telemetry framework designed specifically for autonomous AI agents, multi-turn task loops, tool execution trees, and Model Context Protocol (MCP) IPC servers.

---

## ⚡ Why AgentTrace?

Existing AI observability tools (LangSmith, Langfuse, Phoenix) are heavy, pull in massive dependency trees (`pydantic`, `requests`, `opentelemetry-sdk`, `grpc`), and focus on individual prompt/completion calls rather than **agent loops, tool IPC framing, and circuit-breaker tripwires**.

AgentTrace solves this with:
1. **Strictly Zero Dependencies**: Pure Python standard library (`json`, `sqlite3`, `time`, `dataclasses`, `uuid`, `urllib.request`).
2. **W3C Distributed Trace Context**: Full `traceparent` support (`00-{trace_id}-{span_id}-01`) for end-to-end correlation across multi-agent systems and MCP tool servers.
3. **OpenTelemetry GenAI Semantic Alignment**: Native OTel attribute mapping (`gen_ai.system`, `gen_ai.request.model`, `tool.transport`).
4. **Local Append-Only JSONL & SQLite Sinks**: Sub-millisecond persistence without sending agent thoughts to third-party clouds.
5. **Pure Python OTLP HTTP/JSON Exporter**: Pipes directly into Jaeger, Grafana Tempo, Honeycomb, or Datadog without heavy SDK bloat.

### Benchmark Performance

Evaluated across 5,000 trace iterations (Apple Silicon & POSIX x86):

| Telemetry Operation | $p_{50}$ Latency | $p_{90}$ Latency | $p_{99}$ Latency | Throughput | Overhead Budget |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **W3C Traceparent Header Parsing** | **0.71 µs** | 0.75 µs | 0.79 µs | **~1,410,000 headers/s** | $< 0.01\text{ ms}$ (✅ 14x headroom) |
| **OTLP JSON Serialization** | **0.69 µs/span** | 0.76 µs | 1.03 µs | **~1,448,000 spans/s** | $< 0.05\text{ ms}$ (✅ 72x headroom) |
| **Span Lifecycle (Start + Attrs + SQLite Persist)** | **131.8 µs** | 202.7 µs | 8,258.6 µs | **~7,580 spans/s** | $< 0.25\text{ ms}$ (✅ 1.9x headroom) |
| **AgentTrace Rust Native (`agenttrace`)** | **< 15 µs** | < 28 µs | < 65 µs | **~65,000+ spans/s** | $< 0.05\text{ ms}$ (✅ 3.3x headroom) |
| *Standard OpenTelemetry SDK + Exporters* | *~480 µs* | *~950 µs* | *~2,400 µs* | *~1,000 spans/s* | *Excessive Dependency Bloat* |

*(Run `python3 benchmarks/benchmark.py` to reproduce locally).*

---

## 🌐 The CreativeUnCommons Agent Architecture Ecosystem

AgentTrace is the universal telemetry and observability engine in the **CreativeUnCommons** agent architecture suite. Each tool in the ecosystem operates under a strict **Zero-Third-Party-Dependency Mandate** (standard library only), **Sub-Millisecond Execution Budgets**, and **Deterministic Correctness**:

```mermaid
flowchart TD
    subgraph S1["1. Durability & State Machine"]
        ZL["⚡ <b>ZeroLoop</b><br/>• Event-Sourced SQLite WAL<br/>• Idempotent Tool Execution<br/>• Deterministic Crash Recovery"]
    end

    subgraph S2["2. Privacy & Compliance Boundary"]
        ZLeak["🛡️ <b>ZeroLeak</b><br/>• Sub-50µs Reversible PII Masking<br/>• Ephemeral In-Memory Vault<br/>• Prompt-Injection Firewall"]
    end

    subgraph S3["3. Context & Cost Routing"]
        HG["🚪 <b>HyperGate</b><br/>• In-Memory BM25 Tool Pruning (&lt;1ms)<br/>• System-1 Fast Path (90/10 Split)<br/>• Budget Ceiling Circuit-Breaker"]
    end

    subgraph S4["4. Tool Execution & Wire Protocol"]
        ZMCP["🔌 <b>ZeroMCP</b><br/>• Raw JSON-RPC 2.0 Stdio/SSE Core<br/>• Content-Addressed Storage (CAS)<br/>• Scoped Capability Delegation"]
    end

    subgraph S5["5. Universal Observability"]
        AT["🌲 <b>AgentTrace</b> (This Package)<br/>• W3C Distributed Context (traceparent)<br/>• OpenTelemetry GenAI Semantics<br/>• Sub-ms JSONL / SQLite & OTLP Exporter"]
    end

    Task["User / Autonomous Task"] --> ZL
    ZL -->|"Step 1: Ingest State"| ZLeak
    ZLeak -->|"Step 2: Redacted Safe Prompt"| HG
    HG -->|"Step 3: Pruned Tool Schemas"| Model["Cloud / Local LLM"]
    Model -->|"Step 4: Tool Call"| ZMCP
    ZMCP -->|"Step 5: CAS Output Pointer"| ZLeak
    ZLeak -->|"Step 6: Restored Data"| ZL
    ZL -->|"Step 7: Verified Result"| Done["Task Completion"]

    ZL -.->|"State Transitions"| AT
    ZLeak -.->|"Sanitization Spans"| AT
    HG -.->|"Token & Cost Metrics"| AT
    ZMCP -.->|"Tool IPC Spans"| AT
```

### Complete Runtime Synergy

| Package | Role in Unified Stack | Standalone Capability | What You Achieve Together |
| :--- | :--- | :--- | :--- |
| **[⚡ ZeroLoop](https://github.com/creativeuncommons/ZeroLoop)** | **Durable Orchestrator** | Event-sourced state machine with crash recovery & async human pauses. | Tasks resume after crashes in $<5\text{ms}$ without double-charging cards, re-sending emails, or burning duplicate tokens. |
| **[🛡️ ZeroLeak](https://github.com/creativeuncommons/ZeroLeak)** | **Privacy Sentinel** | Sub-$50\text{µs}$ reversible PII & credential redaction with in-memory vaulted restitution. | Eliminates HIPAA/GDPR/SOC2 blockers; guarantees no real customer PII or raw API keys cross the network boundary to LLMs. |
| **[🚪 HyperGate](https://github.com/creativeuncommons/HyperGate)** | **Inference Router & Tool Pruner** | Sub-millisecond BM25 inverted index tool pruner, System-1 classifier, and budget kill-switch. | Shrinks 500+ tool schemas down to relevant sets in $<1\text{ms}$ (saving $70\text{--}90\%$ context tokens) and hard-stops runaway agent spend. |
| **[🔌 ZeroMCP](https://github.com/creativeuncommons/ZeroMCP)** | **Tool Protocol & CAS Engine** | Zero-dependency Model Context Protocol (MCP) runtime (stdio/SSE) with CAS storage. | High-speed ($<25\text{µs}$) tool execution; automatically offloads megabyte tool outputs to CAS so the LLM context never blows up. |
| **[🌲 AgentTrace](https://github.com/creativeuncommons/AgentTrace)** | **Distributed Telemetry & Auditing** *(This Package)* | W3C traceparent context propagation, GenAI semantic conventions, and native OTLP export. | Provides distributed end-to-end trace trees of every state change, redaction event, prompt token cost, and tool execution. |
| **[🔒 ZeroGuard](https://github.com/creativeuncommons/ZeroGuard)** | **Deterministic Policy Firewall** | Sub-millisecond shell argv lexer, `AGENTS.md` linter, killswitch, and surrogate egress blocking. | Tags spans with `policy.decision`, `policy.rule_id`, and `policy.risk_score` for full compliance lineage. |

### Standalone `v2.0.0` Quickstart (`OTLPHTTPExporterV2` — No Full ZeroStack Required)

Use `AgentTrace` alone (`PYTHONPATH=agenttrace-py`, `0` third-party Python deps) to export `/v1/logs` and `/v1/traces` directly to any local or enterprise OpenTelemetry Collector with redirects disabled, strict JSON parsing, `partialSuccess` handling, and `INVALID_ACK` classification:

```bash
PYTHONPATH=agenttrace-py python3 -c '
from otlp_exporter_v2 import OTLPHTTPExporterV2, classify_otlp_response
print(classify_otlp_response(200, rejected_count=1, sent_count=5))
'
```

> **Common 2-Package Pairing:** Pair **AgentTrace + [ZeroLoop](https://github.com/creativeuncommons/ZeroLoop)** (durable audit outbox + OTLP/HTTP export). Need the full 6-engine stack? See [ZeroStack](https://github.com/creativeuncommons/ZeroStack).

---

## 📦 Project Structure

```text
AgentTrace/
├── README.md                 # Public open-source README & quickstart
├── SPECIFICATION.md          # W3C trace context & OTel semantic mapping
├── USAGE.md                  # Integration guide, decorators, & OTLP export
├── CHANGELOG.md              # Semantic version history (v0.1.0)
├── LICENSE-APACHE            # Apache License 2.0
├── LICENSE-MIT               # MIT License
├── agenttrace-py/            # Zero-dependency Python SDK (stdlib only)
│   ├── __init__.py
│   ├── agenttrace.py         # Tracer, AgentSpan, TraceStorage, OTLPExporter
│   └── cli.py                # Visual ASCII execution tree renderer
├── agenttrace-rs/            # High-performance native Rust core & CLI
│   ├── Cargo.toml
│   └── src/
│       ├── lib.rs            # Core tracing engine & SQLite/JSONL sinks
│       └── main.rs           # Fast CLI inspection tool
├── tests/                    # Conformance & OTLP serialization tests
│   ├── test_tracer_core.py
│   └── test_otlp_export.py
└── scripts/
    └── promote_to_standalone.py # Standalone export pipeline
```

---

## ⚡ Multi-Language Implementations (Python & Rust)

AgentTrace is provided in both a zero-dependency Python standard library edition and a high-performance native Rust core:

| Implementation | Location | Dependencies | Latency (p50) | Throughput | Use Case |
| :--- | :--- | :--- | :---: | :---: | :--- |
| **`agenttrace-py`** | `agenttrace-py/agenttrace.py` | Pure Python stdlib (0 deps) | $0.71\text{ µs}$ parse | $\sim 1,410,000\text{ ops/sec}$ | Python agent orchestrators, LangChain/LlamaIndex hooks, zero-install |
| **`agenttrace-rs`** | `agenttrace-rs/` | Rust stdlib + rusqlite, serde, uuid | $< 0.20\text{ µs}$ parse | $\sim 5,000,000+\text{ ops/sec}$ | High-concurrency edge agents, native IPC proxies, microsecond tracing |

### Building and Running the Rust Core
```bash
# Build release binary
cd agenttrace-rs && cargo build --release

# Record a test demo trace
./target/release/agenttrace --demo

# Inspect trace spans by Trace ID
./target/release/agenttrace --trace <TRACE_ID>
```

---

## 🚀 Quick Example

*(Run from the repository root with `PYTHONPATH=agenttrace-py` or after installing locally):*

```python
import sys
sys.path.insert(0, "agenttrace-py")
from agenttrace import get_tracer, SpanKind

tracer = get_tracer(service_name="analyst-agent")

with tracer.span("agent.loop", kind=SpanKind.AGENT) as root:
    root.set_attribute("agent.goal", "Process financial filings")

    with tracer.span("tool.mcp_query", kind=SpanKind.TOOL) as tool:
        tool.set_attribute("tool.name", "fetch_sec_filing")
        tool.set_attribute("tool.transport", "zeromcp_stdio")
        tool.add_event("filing.parsed", {"ticker": "AAPL", "pages": 84})
```

### Render Execution Tree via CLI

```bash
python3 agenttrace-py/cli.py --tree <trace_id>
# Or with module execution:
PYTHONPATH=agenttrace-py python3 -m agenttrace --tree <trace_id>
```

```text
🌲 AgentTrace Execution Tree: c1a8e932b10a44f798e24c2918fa2201
================================================================================
└── ✅ [AGENT] agent.loop (14.20 ms)
    ├── 🏷️ agent.goal: Process financial filings
    └── ✅ [TOOL] tool.mcp_query (8.40 ms)
        ├── 🏷️ tool.name: fetch_sec_filing
        ├── 🏷️ tool.transport: zeromcp_stdio
        └── ⚡ Event: filing.parsed
================================================================================
```

### Golden-Path CI Trajectory Grader

Assert agent trajectory conformance in CI pipelines:
```bash
python3 scripts/agenttrace-check --actual actual.json --golden golden.json --max-dist 0
```

### Reproducible Stress & Security Verification

Verified across both **Apple Silicon (`macOS arm64`)** and **Colab `Linux x86_64` (`Python 3.13.16`)** (`50,000`-span multi-process WAL flood, W3C `traceparent` header fuzzing, and circular attribute safety):
- **`macOS arm64`:** [STRESS_AND_SECURITY_REPORT.md](benchmarks/STRESS_AND_SECURITY_REPORT.md) / [stress_security_receipt.json](benchmarks/stress_security_receipt.json) — `8/8` blocked (`0` fails); `41,177.7` shared / `111,349.8` PID-sharded spans/s, `50,000/50,000` committed, `0` drops.
- **`Linux x86_64`:** [LINUX_X86_64_STRESS_REPORT.md](benchmarks/LINUX_X86_64_STRESS_REPORT.md) / [linux_x86_64_receipt.json](benchmarks/linux_x86_64_receipt.json) — `8/8` blocked (`0` fails); `34,255.6` shared / `52,192.9` PID-sharded spans/s, `50,000/50,000` committed, `0` drops.

```bash
python3 benchmarks/stress_and_security.py
```

---

## 📄 License

Dual-licensed under either of:
- [Apache License, Version 2.0](LICENSE-APACHE)
- [MIT License](LICENSE-MIT)

at your option. Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this repository shall be dual-licensed as above, without any additional terms or conditions.
