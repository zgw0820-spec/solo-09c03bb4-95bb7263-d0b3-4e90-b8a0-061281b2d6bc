#!/usr/bin/env python3
"""Shared stdlib-only helpers for the local reproduction scripts."""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
APP_DIR = os.path.join(REPO_ROOT, "app")
SAMPLES_DIR = os.path.join(REPO_ROOT, "samples")
WORK_DIR = os.path.join(REPO_ROOT, ".repro")
LOG_DIR = os.path.join(WORK_DIR, "logs")


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


class CIHeaders(dict):
    """Case-insensitive header mapping (HTTP header names are case-insensitive;
    Starlette sends them lower-cased on the wire)."""

    def __init__(self, items=()):
        super().__init__({str(k).lower(): v for k, v in items})

    def __getitem__(self, key):
        return super().__getitem__(str(key).lower())

    def get(self, key, default=None):
        return super().get(str(key).lower(), default)


def http_request(method, url, data=None, headers=None, timeout=30):
    """Return (status, headers, body). HTTP errors are returned, not raised."""
    req = urllib.request.Request(
        url, data=data, method=method, headers=headers or {}
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, CIHeaders(resp.headers.items()), resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, CIHeaders(exc.headers.items()), exc.read()


def wait_health(base: str, timeout: float = 45.0) -> None:
    deadline = time.monotonic() + timeout
    last = "no attempt"
    while time.monotonic() < deadline:
        try:
            status, _, _ = http_request("GET", base + "/healthz", timeout=3)
            if status == 200:
                return
            last = f"healthz status {status}"
        except Exception as exc:  # connection refused while booting
            last = f"{type(exc).__name__}: {exc}"
        time.sleep(0.25)
    raise RuntimeError(f"server did not become healthy at {base}: {last}")


def start_server(port: int, data_dir: str, env_extra=None):
    """Start ``uvicorn main:app`` from app/ as its own process group.

    Returns (Popen, log_path). The caller owns stopping the process.
    """
    os.makedirs(data_dir, exist_ok=True)
    os.makedirs(LOG_DIR, exist_ok=True)
    env = os.environ.copy()
    env.update({
        "DATA_DIR": data_dir,
        "ENABLE_DEBUG_CRASH": "1",
        "SAMPLE_RATE": "16000",
        "SEGMENT_SECONDS": "1",
        "PYTHONUNBUFFERED": "1",
    })
    if env_extra:
        env.update({k: str(v) for k, v in env_extra.items()})
    log_path = os.path.join(LOG_DIR, f"uvicorn-{port}-{int(time.time() * 1000)}.log")
    log_file = open(log_path, "wb")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "main:app",
         "--host", "127.0.0.1", "--port", str(port)],
        cwd=APP_DIR,
        env=env,
        stdout=log_file,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    log_file.close()  # the child keeps its inherited dup of the fd
    wait_health(f"http://127.0.0.1:{port}")
    return proc, log_path


def stop_server(proc, timeout: float = 8.0) -> None:
    if proc is None or proc.poll() is not None:
        return
    try:
        os.killpg(os.getpgid(proc.pid), 15)  # SIGTERM the whole group
    except (ProcessLookupError, PermissionError):
        try:
            proc.terminate()
        except Exception:
            pass
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(os.getpgid(proc.pid), 9)
        except (ProcessLookupError, PermissionError):
            proc.kill()
        proc.wait(timeout=5)


def count_wal_handles(pid: int):
    """List open ``wal.log`` handles of ``pid`` via /proc.

    Returns a list of ``(fd_number, session_name, resolved_path)``.
    """
    handles = []
    fd_dir = f"/proc/{pid}/fd"
    try:
        fd_names = os.listdir(fd_dir)
    except OSError:
        return handles
    for name in fd_names:
        try:
            target = os.readlink(os.path.join(fd_dir, name))
        except OSError:
            continue
        if target.endswith("wal.log"):
            session = os.path.basename(os.path.dirname(target))
            handles.append((int(name), session, target))
    return handles


def send_sample(base: str, session: str, track: str, seq: int,
                samples_dir: str = SAMPLES_DIR, payload: bytes | None = None):
    """POST one bundled sample segment; return (status, body_bytes)."""
    if payload is None:
        with open(os.path.join(samples_dir, track, f"{seq:06d}.pcm"), "rb") as fh:
            payload = fh.read()
    status, _headers, body = http_request(
        "POST",
        f"{base}/sessions/{session}/segments/{track}/{seq}",
        data=payload,
        headers={"Content-Type": "application/octet-stream"},
        timeout=60,
    )
    return status, body
