#!/usr/bin/env python3
"""Unit tests for scripts/gemlatch_mcp_bridge.py."""

from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

BRIDGE_PATH = Path(__file__).resolve().parent / "gemlatch_mcp_bridge.py"

MOCK_GEMLATCH = """#!/usr/bin/env python3
import json, os, sys, time
from pathlib import Path

args = sys.argv[1:]
if not args:
    sys.exit(2)

if args[0] == "delegate":
    report_path = None
    if "--report-path" in args:
        report_path = args[args.index("--report-path") + 1]
    sleep_sec = float(os.environ.get("MOCK_DELEGATE_SLEEP", "0"))
    if sleep_sec > 0:
        time.sleep(sleep_sec)
    payload = {
        "task_id": "t_mock_001",
        "status": "completed",
        "exit_code": 0,
        "summary": "mock ok",
    }
    if report_path:
        Path(report_path).write_text(json.dumps(payload), encoding="utf-8")
    print(json.dumps(payload))
    sys.exit(0)

if args[0] == "task" and len(args) >= 2 and args[1] == "status":
    print(json.dumps({"task_id": "t_mock_001", "status": "completed"}))
    sys.exit(0)

if args[0] == "doctor":
    print(json.dumps({"ok": True}))
    sys.exit(0)

sys.exit(1)
"""


class BridgeClient:
    def __init__(self, env: dict[str, str]) -> None:
        self.proc = subprocess.Popen(
            [sys.executable, str(BRIDGE_PATH)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
            bufsize=1,
        )

    def send(self, obj: dict) -> None:
        assert self.proc.stdin is not None
        self.proc.stdin.write(json.dumps(obj) + "\n")
        self.proc.stdin.flush()

    def recv(self) -> dict:
        assert self.proc.stdout is not None
        line = self.proc.stdout.readline()
        if not line:
            raise AssertionError("bridge closed stdout unexpectedly")
        return json.loads(line)

    def close(self) -> None:
        if self.proc.stdin:
            self.proc.stdin.close()
        self.proc.wait(timeout=5)
        if self.proc.stdout:
            self.proc.stdout.close()
        if self.proc.stderr:
            self.proc.stderr.close()


class GemlatchMcpBridgeTest(unittest.TestCase):
    def _setup_env(self, tmpdir: str, sleep_sec: str = "0") -> dict[str, str]:
        root = Path(tmpdir)
        mock_bin = root / "mock_gemlatch.py"
        mock_bin.write_text(MOCK_GEMLATCH, encoding="utf-8")
        mock_bin.chmod(mock_bin.stat().st_mode | stat.S_IXUSR)
        env = dict(os.environ)
        env["GEMLATCH_BIN"] = str(mock_bin)
        env["GEMLATCH_BRIDGE_STATE_DIR"] = str(root / "state")
        env["GEMLATCH_CDP_LEASE_DIR"] = str(root / "leases")
        env["MOCK_DELEGATE_SLEEP"] = sleep_sec
        return env

    def test_initialize_and_tools_list(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            client = BridgeClient(self._setup_env(tmp))
            try:
                client.send({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
                init = client.recv()
                self.assertEqual(init["id"], 1)
                self.assertEqual(init["result"]["serverInfo"]["name"], "gemlatch-mcp-bridge")

                client.send({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
                tools = client.recv()["result"]["tools"]
                names = [t["name"] for t in tools]
                self.assertEqual(names, ["dispatch", "followup", "status", "doctor"])
            finally:
                client.close()

    def test_dispatch_fast_completion(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            client = BridgeClient(self._setup_env(tmp, sleep_sec="0"))
            try:
                client.send(
                    {
                        "jsonrpc": "2.0",
                        "id": 10,
                        "method": "tools/call",
                        "params": {
                            "name": "dispatch",
                            "arguments": {"prompt": "hi", "wait_seconds": 5},
                        },
                    }
                )
                resp = client.recv()
                data = json.loads(resp["result"]["content"][0]["text"])
                self.assertEqual(data["status"], "done")
                self.assertEqual(data["exit_code"], 0)
                self.assertEqual(data["report"]["task_id"], "t_mock_001")
            finally:
                client.close()

    def test_dispatch_wait_timeout_keeps_running_and_status_collects(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            client = BridgeClient(self._setup_env(tmp, sleep_sec="1.5"))
            try:
                client.send(
                    {
                        "jsonrpc": "2.0",
                        "id": 20,
                        "method": "tools/call",
                        "params": {
                            "name": "dispatch",
                            "arguments": {"prompt": "slow task", "wait_seconds": 0.3},
                        },
                    }
                )
                resp = client.recv()
                data = json.loads(resp["result"]["content"][0]["text"])
                self.assertEqual(data["status"], "running")
                report_path = data["report_path"]
                pid = data["pid"]

                # Wait for mock child to finish, then collect via status
                deadline = time.monotonic() + 5.0
                collected = None
                while time.monotonic() < deadline:
                    client.send(
                        {
                            "jsonrpc": "2.0",
                            "id": 21,
                            "method": "tools/call",
                            "params": {
                                "name": "status",
                                "arguments": {"report_path": report_path, "pid": pid},
                            },
                        }
                    )
                    sresp = json.loads(client.recv()["result"]["content"][0]["text"])
                    if sresp["status"] == "done":
                        collected = sresp
                        break
                    time.sleep(0.2)
                self.assertIsNotNone(collected)
                self.assertEqual(collected["report"]["task_id"], "t_mock_001")
            finally:
                client.close()

    def test_concurrent_ping_responds_while_dispatch_waits(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            client = BridgeClient(self._setup_env(tmp, sleep_sec="1.5"))
            try:
                t0 = time.monotonic()
                client.send(
                    {
                        "jsonrpc": "2.0",
                        "id": 30,
                        "method": "tools/call",
                        "params": {
                            "name": "dispatch",
                            "arguments": {"prompt": "wait", "wait_seconds": 5},
                        },
                    }
                )
                time.sleep(0.1)
                client.send({"jsonrpc": "2.0", "id": 31, "method": "ping"})
                first = client.recv()
                elapsed = time.monotonic() - t0
                self.assertEqual(first["id"], 31)
                self.assertLess(elapsed, 0.8)
                second = client.recv()
                self.assertEqual(second["id"], 30)
            finally:
                client.close()

    def test_status_surfaces_active_circuit_breaker(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = self._setup_env(tmp)
            cb_dir = Path(tmp) / "leases" / "9222"
            cb_dir.mkdir(parents=True, exist_ok=True)
            cb_file = cb_dir / "circuit-breaker-9222.json"
            cb_file.write_text(
                json.dumps(
                    {
                        "cdp_port": 9222,
                        "exit_code": 12,
                        "reason": "send timeout",
                        "tripped_unix": int(time.time()),
                        "expires_unix": int(time.time()) + 60,
                    }
                ),
                encoding="utf-8",
            )
            client = BridgeClient(env)
            try:
                client.send(
                    {
                        "jsonrpc": "2.0",
                        "id": 40,
                        "method": "tools/call",
                        "params": {"name": "status", "arguments": {"cdp_port": 9222}},
                    }
                )
                data = json.loads(client.recv()["result"]["content"][0]["text"])
                self.assertIn("circuit_breaker", data)
                self.assertTrue(data["circuit_breaker"]["active"])
                self.assertEqual(data["circuit_breaker"]["exit_code"], 12)
            finally:
                client.close()

    def test_cleanup_old_files_removes_only_stale_artifacts(self) -> None:
        import importlib.util

        spec = importlib.util.spec_from_file_location("gemlatch_mcp_bridge", BRIDGE_PATH)
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            stale_report = run_dir / "old.report.json"
            stale_log = run_dir / "old.stderr.log"
            fresh_report = run_dir / "new.report.json"
            other_file = run_dir / "keep.txt"
            for p in (stale_report, stale_log, fresh_report, other_file):
                p.write_text("x", encoding="utf-8")
            old_ts = time.time() - 90000
            os.utime(stale_report, (old_ts, old_ts))
            os.utime(stale_log, (old_ts, old_ts))
            os.utime(other_file, (old_ts, old_ts))

            removed = mod._cleanup_old_files(run_dir, max_age_sec=86400)
            self.assertEqual(removed, 2)
            self.assertFalse(stale_report.exists())
            self.assertFalse(stale_log.exists())
            self.assertTrue(fresh_report.exists())
            self.assertTrue(other_file.exists())

    def test_status_double_read_race_guard_after_exit(self) -> None:
        import importlib.util
        from unittest import mock

        spec = importlib.util.spec_from_file_location("gemlatch_mcp_bridge", BRIDGE_PATH)
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        with tempfile.TemporaryDirectory() as tmp:
            report_path = Path(tmp) / "race.report.json"
            expected = {"task_id": "t_race", "status": "completed", "exit_code": 0}
            with (
                mock.patch.object(mod, "_read_json_safe", side_effect=[None, expected]),
                mock.patch.object(mod, "_pid_alive", return_value=False),
                mock.patch.object(mod, "_read_circuit_breaker", return_value=None),
            ):
                res = mod._run_status_tool({"report_path": str(report_path), "pid": 999999})
            self.assertEqual(res["status"], "done")
            self.assertEqual(res["report"], expected)
            self.assertFalse(res["pid_alive"])


if __name__ == "__main__":
    unittest.main()
