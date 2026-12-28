#!/usr/bin/env python3
"""Concurrent non-blocking stdio MCP bridge for GemLatch.

Zero third-party dependencies (Python 3.9+ stdlib only).
Inspired by GeminiDock's anti-3-minute-timeout pattern: `dispatch` and
`followup` wait up to `wait_seconds` (default 145s); if the child process is
still running, they leave it alive and return `status: "running"` with `pid`,
`report_path`, and `log_path` so callers can collect results later via `status`
without re-dispatching.
"""

from __future__ import annotations

import concurrent.futures
import itertools
import json
import os
import shutil
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any

PROTOCOL_VERSION = "2024-11-05"
SERVER_NAME = "gemlatch-mcp-bridge"
SERVER_VERSION = "0.1.0"
DEFAULT_WAIT_SECONDS = 145.0
DEFAULT_PORT = 3006
DEFAULT_CDP_PORT = 9222

_STDOUT_LOCK = threading.Lock()
_SEQ_COUNTER = itertools.count(1)
_SEQ_LOCK = threading.Lock()
_TOOL_EXECUTOR = concurrent.futures.ThreadPoolExecutor(max_workers=8)
_PROCS_LOCK = threading.Lock()
_PROCS: dict[int, subprocess.Popen[bytes]] = {}


def _resolve_gemlatch_bin() -> str:
    env_bin = os.environ.get("GEMLATCH_BIN", "").strip()
    if env_bin:
        return env_bin
    found = shutil.which("gemlatch")
    if found:
        return found
    fallback = Path.home() / ".local" / "bin" / "gemlatch"
    return str(fallback)


def _subprocess_env() -> dict[str, str]:
    env = dict(os.environ)
    extra_dirs = [
        "/opt/homebrew/bin",
        "/usr/local/bin",
        str(Path.home() / ".local" / "bin"),
        str(Path.home() / ".cargo" / "bin"),
    ]
    current_path = env.get("PATH", "")
    parts = [p for p in current_path.split(os.pathsep) if p]
    for d in reversed(extra_dirs):
        if d not in parts and Path(d).is_dir():
            parts.insert(0, d)
    env["PATH"] = os.pathsep.join(parts)
    return env


def _state_dir() -> Path:
    custom = os.environ.get("GEMLATCH_BRIDGE_STATE_DIR", "").strip()
    base = Path(custom) if custom else Path.home() / ".cache" / "gemlatch" / "mcp-bridge"
    base.mkdir(parents=True, exist_ok=True)
    return base


def _lease_dir(cdp_port: int) -> Path:
    explicit = os.environ.get("GEMLATCH_CDP_LEASE_DIR", "").strip()
    if explicit:
        return Path(explicit) / str(cdp_port)
    xdg = os.environ.get("XDG_RUNTIME_DIR", "").strip()
    if xdg:
        return Path(xdg) / "gemlatch-cdp-leases" / str(cdp_port)
    home = os.environ.get("HOME", "").strip()
    if home:
        return Path(home) / ".cache" / "gemlatch" / "cdp-leases" / str(cdp_port)
    return Path("/tmp") / "gemlatch-cdp-leases" / str(cdp_port)


def _next_run_stem() -> str:
    with _SEQ_LOCK:
        seq = next(_SEQ_COUNTER)
    ts = time.strftime("%Y%m%d-%H%M%S")
    return f"{ts}-{seq:04d}-{uuid.uuid4().hex[:8]}"


def _read_json_safe(path: Path) -> dict[str, Any] | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def _read_text_tail(path: Path, max_bytes: int = 4096) -> str:
    try:
        raw = path.read_bytes()
        if len(raw) > max_bytes:
            raw = raw[-max_bytes:]
        return raw.decode("utf-8", errors="replace").strip()
    except Exception:
        return ""


def _read_circuit_breaker(cdp_port: int) -> dict[str, Any] | None:
    path = _lease_dir(cdp_port) / f"circuit-breaker-{cdp_port}.json"
    data = _read_json_safe(path)
    if not data:
        return None
    expires = data.get("expires_unix")
    if isinstance(expires, (int, float)) and expires > time.time():
        remaining = max(0, int(expires - time.time()))
        return {**data, "active": True, "remaining_sec": remaining}
    return None


def _read_recent_lock_telemetry(cdp_port: int, limit: int = 5) -> list[dict[str, Any]]:
    path = _lease_dir(cdp_port) / f"lock-hold-{cdp_port}.jsonl"
    if not path.is_file():
        return []
    entries: list[dict[str, Any]] = []
    try:
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines()[-limit:]:
            line = line.strip()
            if not line:
                continue
            obj = json.loads(line)
            if isinstance(obj, dict):
                entries.append(obj)
    except Exception:
        return []
    return entries


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    with _PROCS_LOCK:
        proc = _PROCS.get(pid)
    if proc is not None:
        return proc.poll() is None
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


def _reap_later(proc: subprocess.Popen[bytes], out_fh: Any, err_fh: Any) -> None:
    try:
        proc.wait()
    finally:
        with _PROCS_LOCK:
            _PROCS.pop(proc.pid, None)
        for fh in (out_fh, err_fh):
            try:
                fh.close()
            except Exception:
                pass


def _build_delegate_cmd(args: dict[str, Any], report_path: Path, is_followup: bool) -> list[str]:
    prompt = args.get("prompt")
    if not isinstance(prompt, str) or not prompt.strip():
        raise ValueError("`prompt` must be a non-empty string")

    cmd = [_resolve_gemlatch_bin(), "delegate"]
    port = int(args.get("port", DEFAULT_PORT))
    cdp_port = int(args.get("cdp_port", DEFAULT_CDP_PORT))
    cmd += ["--port", str(port), "--cdp-port", str(cdp_port)]

    if args.get("repo"):
        cmd += ["--repo", str(args["repo"])]
    if args.get("workspace"):
        cmd += ["--workspace", str(args["workspace"])]

    ui_mode = args.get("ui_mode", "task")
    if ui_mode:
        cmd += ["--ui-mode", str(ui_mode)]

    web_model = args.get("web_model", "Neon")
    if web_model:
        cmd += ["--web-model", str(web_model)]

    if args.get("template"):
        cmd += ["--template", str(args["template"])]

    if is_followup:
        tab_url = args.get("tab_url")
        if tab_url:
            cmd += ["--tab-url", str(tab_url)]
        else:
            cmd.append("--continue")
    else:
        cmd.append("--new-chat")
        if args.get("concurrent", True):
            cmd.append("--concurrent")
        if args.get("isolate", False):
            cmd.append("--isolate")

    timeout_sec = int(args.get("timeout_sec", 600))
    idle_timeout_sec = int(args.get("idle_timeout_sec", 240))
    cmd += ["--timeout-sec", str(timeout_sec), "--idle-timeout-sec", str(idle_timeout_sec)]

    for ctx in args.get("context_files") or []:
        cmd += ["--context-file", str(ctx)]
    for glob_pat in args.get("allow_write") or []:
        cmd += ["--allow-write", str(glob_pat)]

    cmd += ["--report-path", str(report_path), "--prompt", prompt]
    return cmd


def _collect_finished(
    returncode: int,
    pid: int,
    report_path: Path,
    stdout_log: Path,
    stderr_log: Path,
) -> dict[str, Any]:
    report = _read_json_safe(report_path)
    if report is None:
        raw_out = _read_text_tail(stdout_log, max_bytes=16384)
        for line in reversed(raw_out.splitlines()):
            line = line.strip()
            if line.startswith("{") and line.endswith("}"):
                try:
                    parsed = json.loads(line)
                    if isinstance(parsed, dict):
                        report = parsed
                        break
                except Exception:
                    continue
    status = "done" if returncode == 0 else "failed"
    payload: dict[str, Any] = {
        "status": status,
        "exit_code": returncode,
        "pid": pid,
        "report_path": str(report_path),
        "log_path": str(stderr_log),
        "stdout_log_path": str(stdout_log),
    }
    if report is not None:
        payload["report"] = report
        if isinstance(report.get("task_id"), str):
            payload["task_id"] = report["task_id"]
    else:
        tail = _read_text_tail(stderr_log) or _read_text_tail(stdout_log)
        if tail:
            payload["error_tail"] = tail
    return payload


def _cleanup_old_files(run_dir: Path, max_age_sec: int = 86400) -> int:
    """Remove stale bridge report/log artifacts older than max_age_sec."""
    cutoff = time.time() - max_age_sec
    removed = 0
    suffixes = (".report.json", ".stdout.log", ".stderr.log")
    try:
        entries = list(run_dir.iterdir())
    except OSError:
        return 0
    for entry in entries:
        if not entry.name.endswith(suffixes):
            continue
        try:
            if entry.is_file() and entry.stat().st_mtime < cutoff:
                entry.unlink()
                removed += 1
        except OSError:
            continue
    return removed


def _run_delegate_tool(args: dict[str, Any], is_followup: bool) -> dict[str, Any]:
    stem = _next_run_stem()
    run_dir = _state_dir()
    _cleanup_old_files(run_dir)
    report_path = run_dir / f"{stem}.report.json"
    stdout_log = run_dir / f"{stem}.stdout.log"
    stderr_log = run_dir / f"{stem}.stderr.log"

    cmd = _build_delegate_cmd(args, report_path, is_followup=is_followup)
    background = bool(args.get("background", False))
    wait_seconds = float(args.get("wait_seconds", DEFAULT_WAIT_SECONDS))

    out_fh = open(stdout_log, "wb")
    err_fh = open(stderr_log, "wb")
    try:
        proc = subprocess.Popen(
            cmd,
            stdout=out_fh,
            stderr=err_fh,
            stdin=subprocess.DEVNULL,
            env=_subprocess_env(),
            start_new_session=True,
        )
    except Exception:
        out_fh.close()
        err_fh.close()
        raise

    with _PROCS_LOCK:
        _PROCS[proc.pid] = proc

    def _running_payload(reason: str) -> dict[str, Any]:
        reaper = threading.Thread(
            target=_reap_later, args=(proc, out_fh, err_fh), daemon=True
        )
        reaper.start()
        return {
            "status": "running",
            "pid": proc.pid,
            "report_path": str(report_path),
            "log_path": str(stderr_log),
            "stdout_log_path": str(stdout_log),
            "message": reason,
        }

    if background or wait_seconds <= 0:
        return _running_payload(
            "Dispatched in background; call status(report_path=..., pid=...) to collect results without re-dispatching."
        )

    deadline = time.monotonic() + wait_seconds
    while time.monotonic() < deadline:
        rc = proc.poll()
        if rc is not None:
            with _PROCS_LOCK:
                _PROCS.pop(proc.pid, None)
            out_fh.close()
            err_fh.close()
            return _collect_finished(rc, proc.pid, report_path, stdout_log, stderr_log)
        time.sleep(min(0.1, max(0.01, deadline - time.monotonic())))

    return _running_payload(
        "Still running after wait_seconds; call status(report_path=...) or status(task_id=...) to collect result without re-dispatching."
    )


def _run_status_tool(args: dict[str, Any]) -> dict[str, Any]:
    port = int(args.get("port", DEFAULT_PORT))
    cdp_port = int(args.get("cdp_port", DEFAULT_CDP_PORT))
    cb = _read_circuit_breaker(cdp_port)
    report_path_raw = args.get("report_path")
    pid_raw = args.get("pid")
    task_id_raw = args.get("task_id")

    result: dict[str, Any] = {"cdp_port": cdp_port, "port": port}
    if cb is not None:
        result["circuit_breaker"] = cb

    if isinstance(report_path_raw, str) and report_path_raw.strip():
        report_path = Path(report_path_raw)
        report = _read_json_safe(report_path)
        pid = int(pid_raw) if pid_raw is not None else 0
        alive = _pid_alive(pid) if pid > 0 else False
        if report is not None:
            exit_code = report.get("exit_code")
            st = "done" if exit_code in (0, None) and report.get("status") != "failed" else "failed"
            result.update(
                {
                    "status": st,
                    "report_path": str(report_path),
                    "report": report,
                    "pid_alive": alive,
                }
            )
            return result
        if alive:
            result.update(
                {
                    "status": "running",
                    "pid": pid,
                    "pid_alive": True,
                    "report_path": str(report_path),
                }
            )
            return result
        # Guard against process-exit/file-write race: re-read report once after confirming dead.
        time.sleep(0.05)
        report = _read_json_safe(report_path)
        if report is not None:
            exit_code = report.get("exit_code")
            st = "done" if exit_code in (0, None) and report.get("status") != "failed" else "failed"
            result.update(
                {
                    "status": st,
                    "report_path": str(report_path),
                    "report": report,
                    "pid_alive": False,
                }
            )
            return result
        result.update(
            {
                "status": "not_found_or_exited",
                "pid": pid or None,
                "pid_alive": False,
                "report_path": str(report_path),
            }
        )
        return result

    cmd = [_resolve_gemlatch_bin(), "task", "status", "--port", str(port)]
    if isinstance(task_id_raw, str) and task_id_raw.strip():
        cmd.append(task_id_raw.strip())
    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        env=_subprocess_env(),
        timeout=30,
    )
    result["exit_code"] = proc.returncode
    stdout = proc.stdout.strip()
    if stdout:
        try:
            result["task_status"] = json.loads(stdout)
        except Exception:
            result["stdout"] = stdout
    if proc.stderr.strip():
        result["stderr"] = proc.stderr.strip()
    result["status"] = "ok" if proc.returncode == 0 else "error"
    return result


def _run_doctor_tool(args: dict[str, Any]) -> dict[str, Any]:
    port = int(args.get("port", DEFAULT_PORT))
    cdp_port = int(args.get("cdp_port", DEFAULT_CDP_PORT))
    cmd = [_resolve_gemlatch_bin(), "doctor", "--port", str(port), "--cdp-port", str(cdp_port)]
    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        env=_subprocess_env(),
        timeout=60,
    )
    payload: dict[str, Any] = {
        "exit_code": proc.returncode,
        "port": port,
        "cdp_port": cdp_port,
        "circuit_breaker": _read_circuit_breaker(cdp_port),
        "recent_lock_telemetry": _read_recent_lock_telemetry(cdp_port, limit=5),
    }
    stdout = proc.stdout.strip()
    if stdout:
        try:
            payload["doctor"] = json.loads(stdout)
        except Exception:
            payload["stdout"] = stdout
    if proc.stderr.strip():
        payload["stderr"] = proc.stderr.strip()
    return payload


TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "dispatch",
        "description": "Dispatch a task to Gemini Web via GemLatch. Waits up to wait_seconds (default 145s) and returns status='running' without killing the process if still active.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "prompt": {"type": "string", "description": "Task instructions (prefer file pointers over pasting full files)."},
                "repo": {"type": "string", "description": "Named repository registered via --repos."},
                "workspace": {"type": "string", "description": "Optional workspace path."},
                "ui_mode": {"type": "string", "default": "task"},
                "web_model": {"type": "string", "default": "Neon"},
                "template": {"type": "string", "enum": ["recon", "build", "test", "review"]},
                "isolate": {"type": "boolean", "default": False},
                "concurrent": {"type": "boolean", "default": True},
                "timeout_sec": {"type": "integer", "default": 600},
                "idle_timeout_sec": {"type": "integer", "default": 240},
                "wait_seconds": {"type": "number", "default": 145},
                "background": {"type": "boolean", "default": False},
                "context_files": {"type": "array", "items": {"type": "string"}},
                "allow_write": {"type": "array", "items": {"type": "string"}},
                "port": {"type": "integer", "default": 3006},
                "cdp_port": {"type": "integer", "default": 9222},
            },
            "required": ["prompt"],
        },
    },
    {
        "name": "followup",
        "description": "Continue an existing Gemini Web conversation using --continue or --tab-url with the same non-blocking wait_seconds behavior.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "prompt": {"type": "string"},
                "tab_url": {"type": "string"},
                "repo": {"type": "string"},
                "workspace": {"type": "string"},
                "ui_mode": {"type": "string", "default": "task"},
                "web_model": {"type": "string", "default": "Neon"},
                "template": {"type": "string", "enum": ["recon", "build", "test", "review"]},
                "timeout_sec": {"type": "integer", "default": 600},
                "idle_timeout_sec": {"type": "integer", "default": 240},
                "wait_seconds": {"type": "number", "default": 145},
                "background": {"type": "boolean", "default": False},
                "context_files": {"type": "array", "items": {"type": "string"}},
                "allow_write": {"type": "array", "items": {"type": "string"}},
                "port": {"type": "integer", "default": 3006},
                "cdp_port": {"type": "integer", "default": 9222},
            },
            "required": ["prompt"],
        },
    },
    {
        "name": "status",
        "description": "Check task status by report_path/pid or task_id, and surface active CDP circuit breaker state.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "task_id": {"type": "string"},
                "report_path": {"type": "string"},
                "pid": {"type": "integer"},
                "port": {"type": "integer", "default": 3006},
                "cdp_port": {"type": "integer", "default": 9222},
            },
        },
    },
    {
        "name": "doctor",
        "description": "Run gemlatch doctor and append active circuit breaker state plus recent lock-hold telemetry.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "port": {"type": "integer", "default": 3006},
                "cdp_port": {"type": "integer", "default": 9222},
            },
        },
    },
]


def _emit(payload: dict[str, Any]) -> None:
    line = json.dumps(payload, ensure_ascii=False) + "\n"
    with _STDOUT_LOCK:
        sys.stdout.write(line)
        sys.stdout.flush()


def _error_response(req_id: Any, code: int, message: str) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}


def _handle_tool_call(req_id: Any, params: dict[str, Any]) -> None:
    name = params.get("name")
    args = params.get("arguments") or {}
    if not isinstance(args, dict):
        _emit(_error_response(req_id, -32602, "arguments must be an object"))
        return
    try:
        if name == "dispatch":
            data = _run_delegate_tool(args, is_followup=False)
        elif name == "followup":
            data = _run_delegate_tool(args, is_followup=True)
        elif name == "status":
            data = _run_status_tool(args)
        elif name == "doctor":
            data = _run_doctor_tool(args)
        else:
            _emit(_error_response(req_id, -32601, f"unknown tool: {name}"))
            return
        _emit(
            {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(data, ensure_ascii=False)}],
                    "isError": False,
                },
            }
        )
    except Exception as exc:
        _emit(
            {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps({"error": str(exc)}, ensure_ascii=False)}],
                    "isError": True,
                },
            }
        )


def handle_request(req: dict[str, Any]) -> None:
    method = req.get("method")
    req_id = req.get("id")
    params = req.get("params") or {}

    if method == "notifications/initialized":
        return
    if method == "initialize":
        _emit(
            {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
                },
            }
        )
        return
    if method == "ping":
        _emit({"jsonrpc": "2.0", "id": req_id, "result": {}})
        return
    if method == "tools/list":
        _emit({"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOL_DEFINITIONS}})
        return
    if method == "tools/call":
        _TOOL_EXECUTOR.submit(_handle_tool_call, req_id, params)
        return
    if req_id is not None:
        _emit(_error_response(req_id, -32601, f"method not found: {method}"))


def main() -> int:
    for line in sys.stdin:
        raw = line.strip()
        if not raw:
            continue
        try:
            req = json.loads(raw)
        except json.JSONDecodeError as exc:
            _emit(_error_response(None, -32700, f"parse error: {exc}"))
            continue
        if isinstance(req, dict):
            handle_request(req)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
