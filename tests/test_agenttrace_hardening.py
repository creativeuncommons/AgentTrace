#!/usr/bin/env python3
"""
Regression Tests for AgentTrace Hardening & CLI Contracts
=========================================================
Verifies:
  1. Writer thread resilience & flush() returns False if writer died.
  2. Defensive attribute snapshot prevents caller mutation corruption.
  3. Default storage resolves ~/.agenttrace/traces before CWD.
  4. CLI `--tree <trace_id>` & `-m agenttrace --tree` subprocess checks.
  5. `scripts/agenttrace-check` JSONL loading & clean exit(2) error handling.
"""

import asyncio
import contextlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
PY_DIR = PROJECT_ROOT / "agenttrace-py"
if str(PY_DIR) not in sys.path:
    sys.path.insert(0, str(PY_DIR))

from agenttrace import AgentSpan, AgentTracer, SpanKind, TraceStorage, generate_trace_id  # noqa: E402
import cli as agenttrace_cli  # noqa: E402


class TestAgentTraceHardening(unittest.TestCase):
    def setUp(self) -> None:
        self.test_dir = tempfile.mkdtemp(prefix="agenttrace_hardening_")

    def tearDown(self) -> None:
        shutil.rmtree(self.test_dir, ignore_errors=True)

    def test_attribute_mutation_after_span_exit_does_not_corrupt_persisted_span(self) -> None:
        tracer = AgentTracer(service_name="mut-test", storage_dir=self.test_dir, async_batching=True)
        try:
            shared_attrs = {"model": "gpt-4o"}
            tids = []
            for idx in range(5):
                tid = generate_trace_id()
                tids.append(tid)
                shared_attrs["step"] = idx
                with tracer.span(f"step.{idx}", kind=SpanKind.TOOL, trace_id=tid, attributes=shared_attrs) as sp:
                    sp.set_attribute("local_step", idx)
                shared_attrs["step"] = 9999
                shared_attrs[f"mutated_after_{idx}"] = True
            self.assertTrue(tracer.flush(timeout=5.0))
            for idx, tid in enumerate(tids):
                spans = tracer.storage.get_trace_spans(tid)
                self.assertEqual(len(spans), 1)
                self.assertEqual(spans[0]["attributes"]["step"], idx)
                self.assertNotIn(f"mutated_after_{idx}", spans[0]["attributes"])
        finally:
            tracer.close()

    def test_writer_loop_survives_batch_failure_and_flush_reports_dead_writer(self) -> None:
        storage = TraceStorage(base_dir=self.test_dir, async_batching=True)
        try:
            orig_commit = storage._commit_batch
            call_count = {"n": 0}

            def flaky_commit(batch):
                call_count["n"] += 1
                if call_count["n"] == 1:
                    raise RuntimeError("transient disk error")
                return orig_commit(batch)

            storage._commit_batch = flaky_commit  # type: ignore[assignment]
            tracer = AgentTracer(service_name="resilience-test", storage=storage)
            tid1 = generate_trace_id()
            with tracer.span("first.span", trace_id=tid1):
                pass
            self.assertTrue(storage.flush(timeout=5.0))
            self.assertEqual(storage.stats["dropped_spans"], 1)
            self.assertTrue(storage._writer_thread.is_alive())

            tid2 = generate_trace_id()
            with tracer.span("second.span", trace_id=tid2):
                pass
            self.assertTrue(storage.flush(timeout=5.0))
            spans2 = storage.get_trace_spans(tid2)
            self.assertEqual(len(spans2), 1)

            # Simulate dead writer thread -> flush() must return False
            storage._write_queue.put(("STOP", __import__("threading").Event()))
            storage._writer_thread.join(timeout=3.0)
            self.assertFalse(storage._writer_thread.is_alive())
            self.assertFalse(storage.flush(timeout=0.5))
        finally:
            storage.close()

    def test_home_dir_beats_cwd_by_default(self) -> None:
        fake_home = Path(self.test_dir) / "home"
        fake_cwd = Path(self.test_dir) / "cwd"
        fake_home.mkdir()
        fake_cwd.mkdir()
        old_cwd = os.getcwd()
        old_env = os.environ.pop("AGENTTRACE_DIR", None)
        old_home = os.environ.get("HOME")
        old_userprofile = os.environ.get("USERPROFILE")
        try:
            os.environ["HOME"] = str(fake_home)
            os.environ["USERPROFILE"] = str(fake_home)
            os.chdir(str(fake_cwd))
            st = TraceStorage(async_batching=False)
            try:
                self.assertEqual(
                    Path(st.base_dir).resolve(),
                    (fake_home / ".agenttrace" / "traces").resolve(),
                )
            finally:
                st.close()
        finally:
            os.chdir(old_cwd)
            if old_home is not None:
                os.environ["HOME"] = old_home
            else:
                os.environ.pop("HOME", None)
            if old_userprofile is not None:
                os.environ["USERPROFILE"] = old_userprofile
            else:
                os.environ.pop("USERPROFILE", None)
            if old_env is not None:
                os.environ["AGENTTRACE_DIR"] = old_env

    def test_cli_tree_flag_and_module_invocation(self) -> None:
        tracer = AgentTracer(service_name="cli-test", storage_dir=self.test_dir, async_batching=False)
        tid = generate_trace_id()
        with tracer.span("agent.root", kind=SpanKind.AGENT, trace_id=tid) as s:
            s.set_attribute("agent.name", "cli-test")
        tracer.close()

        cli_res = subprocess.run(
            [sys.executable, str(PY_DIR / "cli.py"), "--storage-dir", self.test_dir, "--tree", tid],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
        self.assertEqual(cli_res.returncode, 0, cli_res.stderr)
        self.assertIn(tid, cli_res.stdout)

        env = dict(os.environ)
        env["PYTHONPATH"] = str(PY_DIR)
        mod_res = subprocess.run(
            [sys.executable, "-m", "agenttrace", "--storage-dir", self.test_dir, "--tree"],
            cwd=str(PROJECT_ROOT),
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
        self.assertEqual(mod_res.returncode, 0, mod_res.stderr)
        self.assertIn(tid, mod_res.stdout)

    def test_agenttrace_check_jsonl_and_malformed_exit_2(self) -> None:
        check_script = str(PROJECT_ROOT / "scripts" / "agenttrace-check")
        golden = Path(self.test_dir) / "golden.json"
        actual_jsonl = Path(self.test_dir) / "actual.jsonl"
        bad_json = Path(self.test_dir) / "bad.json"

        golden.write_text(json.dumps({"steps": [{"name": "step_a", "input": {"k": 1}}]}), encoding="utf-8")
        actual_jsonl.write_text(json.dumps({"name": "step_a", "input": {"k": 1}}) + "\n", encoding="utf-8")
        bad_json.write_text("{broken json\n", encoding="utf-8")

        ok_res = subprocess.run(
            [sys.executable, check_script, "--actual", str(actual_jsonl), "--golden", str(golden)],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
        self.assertEqual(ok_res.returncode, 0, ok_res.stdout + ok_res.stderr)
        self.assertIn("MERGE_APPROVED", ok_res.stdout)

        bad_res = subprocess.run(
            [sys.executable, check_script, "--actual", str(bad_json), "--golden", str(golden)],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
        self.assertEqual(bad_res.returncode, 2)
        self.assertNotIn("Traceback", bad_res.stderr)

    def test_asyncio_concurrent_tasks_isolated_traces(self) -> None:
        tracer = AgentTracer(service_name="async-iso", storage_dir=self.test_dir, async_batching=True)
        try:
            async def worker(tag: str, delay_s: float):
                with tracer.span(f"root.{tag}", kind=SpanKind.AGENT) as root:
                    await asyncio.sleep(delay_s)
                    with tracer.span(f"child.{tag}", kind=SpanKind.TOOL) as child:
                        await asyncio.sleep(delay_s)
                        return root.trace_id, root.span_id, child.trace_id, child.parent_span_id

            async def runner():
                return await asyncio.gather(worker("A", 0.01), worker("B", 0.005))

            res_a, res_b = asyncio.run(runner())
            tid_a, sid_a, child_tid_a, child_pid_a = res_a
            tid_b, sid_b, child_tid_b, child_pid_b = res_b

            self.assertNotEqual(tid_a, tid_b)
            self.assertEqual(child_tid_a, tid_a)
            self.assertEqual(child_pid_a, sid_a)
            self.assertEqual(child_tid_b, tid_b)
            self.assertEqual(child_pid_b, sid_b)

            self.assertTrue(tracer.flush(timeout=5.0))
            self.assertEqual(len(tracer.storage.get_trace_spans(tid_a)), 2)
            self.assertEqual(len(tracer.storage.get_trace_spans(tid_b)), 2)
        finally:
            tracer.close()

    def test_cli_tree_renders_remote_parent_and_orphan_spans(self) -> None:
        storage = TraceStorage(base_dir=self.test_dir, async_batching=False)
        try:
            tid = generate_trace_id()
            remote_parent_id = "0123456789abcdef"
            child_span = AgentSpan(
                name="tool.remote_continuation",
                trace_id=tid,
                parent_span_id=remote_parent_id,
                kind=SpanKind.TOOL,
                attributes={"tool.name": "lookup_order"},
            )
            child_span.finish()
            storage.record_span(child_span)

            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                agenttrace_cli.print_trace_tree(storage, tid)
            out = buf.getvalue()
            self.assertIn("tool.remote_continuation", out)
            self.assertIn(remote_parent_id, out)
            self.assertIn("not in local store", out)
        finally:
            storage.close()

    def test_strict_w3c_traceparent_and_circular_attributes(self):
        from agenttrace import parse_traceparent, generate_trace_id
        self.assertIsNone(parse_traceparent(f"00-{'0'*32}-{'a'*16}-01"))
        self.assertIsNone(parse_traceparent(f"00-{'a'*32}-{'0'*16}-01"))
        self.assertIsNone(parse_traceparent(f"ff-{'a'*32}-{'b'*16}-01"))
        self.assertIsNone(parse_traceparent(f"00-{'a'*32}-{'b'*16}-01\r\nX: 1"))

        tracer = AgentTracer(service_name="circ-test", storage_dir=self.test_dir, async_batching=False)
        try:
            circ = {}
            circ["self"] = circ
            tid = generate_trace_id()
            with tracer.span("circ.op", trace_id=tid) as sp:
                sp.set_attribute("loop", circ)
            spans = tracer.storage.get_trace_spans(tid)
            self.assertEqual(len(spans), 1)
            self.assertEqual(spans[0]["attributes"]["loop"]["self"], "[CIRCULAR_REF]")
        finally:
            tracer.close()


if __name__ == "__main__":
    unittest.main()
