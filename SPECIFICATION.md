# AgentTrace Protocol & Architecture Specification

## 1. Scope & Objective
AgentTrace defines a zero-overhead, distributed telemetry and execution graph protocol specifically optimized for autonomous AI agents, tool dispatch runtimes (including ZeroMCP), and intelligent inference routers (HyperGate).

---

## 2. Distributed Trace Context Alignment (W3C)

AgentTrace enforces the **W3C Trace Context Specification**:
* Canonical wire header: `traceparent`
* Format: `version-trace_id-parent_id-trace_flags`
  * `version`: `00`
  * `trace_id`: 32 hexadecimal characters (16 bytes)
  * `parent_id`: 16 hexadecimal characters (8 bytes)
  * `trace_flags`: `01` (recorded / sampled), `00` (unsampled)

```text
traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01
```

---

## 3. Span Hierarchy & Kind Classification

| Span Kind | Semantic Definition | Typical Parent | Attributes Captured |
| :--- | :--- | :--- | :--- |
| **`AGENT`** | High-level autonomous agent loop / multi-turn session | Root (`None`) | `agent.name`, `agent.goal`, `agent.max_turns` |
| **`ROUTER`** | Gateways, fast-path classifiers, budget checks | `AGENT` | `tier`, `cost_usd`, `budget_remaining`, `overhead_ms` |
| **`TOOL`** | Discrete tool invocation (MCP, stdio, HTTP, CLI) | `AGENT` | `tool.name`, `tool.transport`, `tool.exit_code`, `tool.latency_ms` |
| **`LLM`** | Upstream inference completion request | `AGENT` or `ROUTER` | `gen_ai.system`, `gen_ai.request.model`, `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens` |
| **`INTERNAL`** | Sub-step pipeline operation | Any | Custom attributes |

---

## 4. OpenTelemetry (OTel) Semantic Mapping

`OTLPExporter.serialize_spans` exports canonical OpenTelemetry GenAI Semantic Convention attributes (translating shorthand aliases `prompt_tokens`/`completion_tokens`/`model` and legacy `gen_ai.usage.prompt_tokens`/`completion_tokens` automatically, and encoding integer token counts as OTLP `intValue` while floats encode as `doubleValue`):
* `gen_ai.system`: `"openai"`, `"anthropic"`, `"google"`, `"hypergate"`
* `gen_ai.request.model`: Model identifier (`"gpt-4o"`, `"o3-mini"`)
* `gen_ai.usage.input_tokens`: Input token count (`intValue`; aliases `prompt_tokens` and `gen_ai.usage.prompt_tokens` map automatically)
* `gen_ai.usage.output_tokens`: Output token count (`intValue`; aliases `completion_tokens` and `gen_ai.usage.completion_tokens` map automatically)
* `gen_ai.client.token.cost`: Deterministic dollar cost (**AgentTrace extension attribute**)
* `tool.name`: Name of tool executed
* `tool.transport`: Protocol (`"zeromcp_stdio"`, `"http"`, `"direct"`)

---

## 5. Storage Layout & Persistence Invariant
* **Directory Resolution Order**:
  1. Explicit `base_dir` argument (or CLI `--storage-dir <dir>`).
  2. `$AGENTTRACE_DIR` environment variable.
  3. `~/.agenttrace/traces` (default user-home location).
  4. `<cwd>/.agenttrace/traces` (if user home is unavailable or unverified).
  5. Private temporary fallback (`tempfile.mkdtemp(prefix="agenttrace_traces_")`).
* **Raw Stream**: `<storage_dir>/{trace_id}.jsonl` (append-only JSON Lines, `0o600` file permissions).
* **Relational Ledger**: `<storage_dir>/agenttrace.db` (SQLite WAL with `idx_spans_trace`), or `<storage_dir>/agenttrace_pid_<pid>.db` when `AGENTTRACE_SHARD_BY_PID=1` (`shard_by_pid=True`). Users opting into repository-local traces should add `.agenttrace/` to `.gitignore`.
