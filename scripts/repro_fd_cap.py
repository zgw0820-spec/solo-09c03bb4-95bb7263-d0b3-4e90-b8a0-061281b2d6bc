#!/usr/bin/env python3
"""Reproduce and verify the configurable WAL fd cap.

Three scenarios:

  1. proc-check        -- with WAL_MAX_OPEN=2, hit three sessions
                          concurrently while sampling /proc/<pid>/fd;
                          the real number of open wal.log handles must
                          never exceed 2. Also cycles sessions to prove
                          eviction + reopening keeps old sessions usable.
  2. capacity          -- fill both slots with two *paused* mixes (all
                          slots busy): a third session waits and succeeds
                          once a slot drains; a fresh session then gets
                          503 + Retry-After and succeeds on retry.
  3. pause-isolation    -- with cap=3 (a free slot exists), pausing one
                          session's WAV synthesis must not delay another
                          session's missing-segment repair ACK.

Running with no subcommand (or ``auto``) starts both needed uvicorn
servers itself on local ports and tears them down afterwards.

Examples:
  python3 scripts/repro_fd_cap.py auto
  python3 scripts/repro_fd_cap.py proc-check --base http://127.0.0.1:8000 \
      --pid $(pgrep -f 'uvicorn main:app' | head -1)
  python3 scripts/repro_fd_cap.py capacity --base http://127.0.0.1:8000
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from repro_common import (  # noqa: E402
    SAMPLES_DIR,
    WORK_DIR,
    count_wal_handles,
    free_port,
    http_request,
    send_sample,
    start_server,
    stop_server,
)


class CheckFailure(Exception):
    pass


def check(condition: bool, message: str) -> None:
    if not condition:
        raise CheckFailure(message)
    print(f"[PASS] {message}", flush=True)


def pool_snapshot(base: str) -> dict:
    status, _headers, body = http_request("GET", f"{base}/debug/fd-pool", timeout=10)
    if status != 200:
        return {}
    return json.loads(body)


def wait_pool_state(base: str, session: str, timeout: float = 8.0) -> dict:
    """Wait until a session appears in the pool snapshot (e.g. parked waiter)."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        snap = pool_snapshot(base)
        for state in snap.get("states", []):
            if state.get("session") == session:
                return state
        time.sleep(0.05)
    raise CheckFailure(f"pool state for {session!r} never appeared")


def gate_control(base: str, session: str, action: str) -> tuple[int, bytes]:
    status, _h, body = http_request(
        "POST",
        f"{base}/debug/mix-gate?session={session}&action={action}",
        data=b"",
        timeout=10,
    )
    return status, body


def wait_gate_waiting(base: str, session: str, expected: int = 1,
                      timeout: float = 10.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status, _h, body = http_request(
            "GET", f"{base}/debug/mix-gate?session={session}", timeout=5
        )
        if status == 200:
            gate = json.loads(body)["gates"].get(session) or {}
            if gate.get("waiting", 0) >= expected:
                return gate
        time.sleep(0.1)
    raise CheckFailure(f"mix gate for {session!r} never reached waiting={expected}")


def start_background_mix(base: str, session: str, start: int = 1):
    """Run a mix request in a client thread; return (thread, result_box)."""
    box: dict = {}

    def worker():
        t0 = time.monotonic()
        try:
            status, headers, body = http_request(
                "GET", f"{base}/sessions/{session}/mix?start={start}", timeout=30
            )
            box.update(status=status, headers=headers, body=body,
                      elapsed=time.monotonic() - t0, error=None)
        except Exception as exc:  # connection reset while debugging etc.
            box.update(status=None, headers={}, body=b"",
                      elapsed=time.monotonic() - t0,
                      error=f"{type(exc).__name__}: {exc}")

    thread = threading.Thread(target=worker, daemon=True)
    thread.start()
    return thread, box


class ProcSampler(threading.Thread):
    """Sample wal.log handle counts via /proc at a fixed interval."""

    def __init__(self, pid: int, interval: float = 0.01):
        super().__init__(daemon=True)
        self.pid = pid
        self.interval = interval
        self._stop_event = threading.Event()
        self.samples = 0
        self.max_count = 0
        self.session_hits: dict[str, int] = {}

    def run(self) -> None:
        while not self._stop_event.is_set():
            handles = count_wal_handles(self.pid)
            self.samples += 1
            self.max_count = max(self.max_count, len(handles))
            for _fd, session, _path in handles:
                self.session_hits[session] = self.session_hits.get(session, 0) + 1
            self._stop_event.wait(self.interval)

    def stop(self) -> None:
        self._stop_event.set()
        self.join(timeout=5)


# ----------------------------------------------------------------- scenario 1
def proc_check(base: str, pid: int | None, samples_dir: str = SAMPLES_DIR,
               burst_seconds: float = 8.0, workers: int = 12) -> dict:
    print("\n=== 场景 1：WAL_MAX_OPEN=2，三场次并发访问，/proc 核对句柄数 ===",
          flush=True)
    sessions = ["fdA", "fdB", "fdC"]

    for session in sessions:
        for seq in range(1, 4):
            for track in ("L", "R"):
                code, _body = send_sample(base, session, track, seq, samples_dir)
                check(code == 201,
                      f"预置 {session} {track}:{seq} 已回执 (HTTP {code})")

    snap = pool_snapshot(base)
    if snap:
        print(f"池快照（预置后）: open_fds={snap['open_fd_count']} "
              f"max_open={snap['max_open']}", flush=True)

    with open(os.path.join(samples_dir, "L", "000001.pcm"), "rb") as fh:
        dup_payload = fh.read()

    errors: list[str] = []
    counts = {"mix": 0, "status": 0, "duplicate": 0, "capacity_503": 0}
    counts_lock = threading.Lock()

    def note_503(headers: dict) -> float:
        with counts_lock:
            counts["capacity_503"] += 1
        try:
            return max(0.2, float(headers.get("Retry-After", "2")))
        except ValueError:
            return 2.0

    def worker(wid: int) -> None:
        end = time.monotonic() + burst_seconds
        i = 0
        while time.monotonic() < end:
            session = sessions[i % len(sessions)]
            i += 1
            kind = i % 10
            try:
                if kind < 5:
                    status, headers, body = http_request(
                        "GET", f"{base}/sessions/{session}/mix?start=1", timeout=20)
                    with counts_lock:
                        counts["mix"] += 1
                    if status == 503:
                        time.sleep(note_503(headers))
                    elif status != 200:
                        errors.append(f"mix {session} HTTP {status}: {body[:120]!r}")
                elif kind < 8:
                    status, headers, body = http_request(
                        "GET", f"{base}/sessions/{session}/status", timeout=20)
                    with counts_lock:
                        counts["status"] += 1
                    if status == 503:
                        time.sleep(note_503(headers))
                    elif status != 200:
                        errors.append(f"status {session} HTTP {status}: {body[:120]!r}")
                else:
                    status, headers, body = http_request(
                        "POST",
                        f"{base}/sessions/{session}/segments/L/1",
                        data=dup_payload,
                        headers={"Content-Type": "application/octet-stream"},
                        timeout=20,
                    )
                    with counts_lock:
                        counts["duplicate"] += 1
                    if status == 503:
                        time.sleep(note_503(headers))
                    elif status != 200:
                        errors.append(
                            f"dup {session} HTTP {status}: {body[:120]!r}")
            except Exception as exc:  # record and keep the burst going
                errors.append(f"worker {wid} {session}: {type(exc).__name__}: {exc}")

    sampler = ProcSampler(pid) if pid else None
    if sampler:
        sampler.start()
    threads = [threading.Thread(target=worker, args=(w,), daemon=True)
               for w in range(workers)]
    t_burst = time.monotonic()
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=burst_seconds + 30)
    burst_elapsed = time.monotonic() - t_burst
    if sampler:
        sampler.stop()

    print(f"并发 {workers} 线程持续 {burst_elapsed:.1f}s："
          f"mix={counts['mix']} status={counts['status']} "
          f"重送={counts['duplicate']} 503={counts['capacity_503']}", flush=True)
    if sampler:
        print(f"/proc 采样 {sampler.samples} 次（间隔 10ms），"
              f"wal.log 句柄峰值 = {sampler.max_count}；"
              f"各场命中 {sampler.session_hits}", flush=True)
        check(sampler.max_count <= 2,
              f"并发期间 /proc/{pid}/fd 的 wal.log 句柄峰值 "
              f"{sampler.max_count} <= 上限 2")

    # Sequential switching: reopen old sessions and watch pool + /proc.
    for round_no in (1, 2):
        for session in sessions:
            status, headers, _body = http_request(
                "GET", f"{base}/sessions/{session}/mix?start=1", timeout=20)
            check(status == 200
                  and headers.get("X-Mix-End-Segment") == "3",
                  f"第 {round_no} 轮换回 {session} 点播成功 "
                  f"(HTTP {status}, end={headers.get('X-Mix-End-Segment')})")
            snap = pool_snapshot(base)
            if snap:
                check(snap["open_fd_count"] <= 2,
                      f"切换 {session} 后池内 WAL fd = "
                      f"{snap['open_fd_count']} <= 2")
            if pid:
                handles = count_wal_handles(pid)
                check(len(handles) <= 2,
                      f"切换 {session} 瞬间 /proc wal.log 句柄 = "
                      f"{len(handles)} <= 2（{[s for _f, s, _p in handles]}）")

    for session in sessions:
        status, _h, body = http_request(
            "GET", f"{base}/sessions/{session}/status", timeout=10)
        payload = json.loads(body)
        check(status == 200
              and payload["tracks"]["L"] == [1, 2, 3]
              and payload["tracks"]["R"] == [1, 2, 3]
              and payload["complete_prefix_from_1"] == 3,
              f"旧场 {session} 重开后数据完好（L/R=1..3，前缀 3）")

    check(not errors, f"并发/切换过程无请求错误（{len(errors)} 个）"
                      + (f"：{errors[:3]}" if errors else ""))
    return {
        "burst_elapsed_seconds": round(burst_elapsed, 2),
        "requests": counts,
        "proc_samples": sampler.samples if sampler else None,
        "proc_max_wal_handles": sampler.max_count if sampler else None,
        "proc_session_hits": sampler.session_hits if sampler else None,
        "errors": errors[:10],
    }


# ----------------------------------------------------------------- scenario 2
def capacity_check(base: str, pid: int | None = None) -> dict:
    print("\n=== 场景 2：名额满且各场在途 → 新场等待成功 / 超时 503 可重试 ===",
          flush=True)
    gate_resume_all = ["cA", "cB", "cC"]
    try:
        for session in ("cA", "cB"):
            for seq in (1, 2):
                for track in ("L", "R"):
                    code, _body = send_sample(base, session, track, seq)
                    check(code == 201,
                          f"预置 {session} {track}:{seq} 已回执 (HTTP {code})")

        gate_control(base, "cA", "pause")
        th_a, box_a = start_background_mix(base, "cA")
        wait_gate_waiting(base, "cA")
        gate_control(base, "cB", "pause")
        th_b, box_b = start_background_mix(base, "cB")
        wait_gate_waiting(base, "cB")

        snap = pool_snapshot(base)
        check(snap["open_fd_count"] == 2,
              f"两场合成受控暂停后池内打开 fd=2（实际 {snap.get('open_fd_count')}）")
        busy = {st["session"]: st["leases"] for st in snap.get("states", [])
                if st["leases"] > 0}
        check(busy.get("cA", 0) >= 1 and busy.get("cB", 0) >= 1,
              f"cA/cB 均持在途租约，不可驱逐：{busy}")
        if pid:
            handles = count_wal_handles(pid)
            check(len(handles) == 2,
                  f"/proc 核对暂停期间 wal.log 句柄=2（实际 {len(handles)}）")

        # --- A third session waits server-side; drain one slot -> wins.
        box_c: dict = {}

        def c_status_worker():
            t0 = time.monotonic()
            st, h, b = http_request("GET", f"{base}/sessions/cC/status", timeout=20)
            box_c.update(status=st, headers=h, body=b,
                         elapsed=time.monotonic() - t0)

        th_c = threading.Thread(target=c_status_worker, daemon=True)
        th_c.start()
        # Wait until cC has registered in the pool and is parked in the
        # slot wait queue (fd not yet open), with both slots still busy.
        c_state = wait_pool_state(base, "cC")
        check(c_state.get("fd_open") is False,
              f"cC 已进入名额等待队列（pool state: {c_state}）")
        snap = pool_snapshot(base)
        busy_now = {st["session"]: st["leases"] for st in snap.get("states", [])
                    if st["leases"] > 0}
        check(busy_now.get("cA", 0) >= 1 and busy_now.get("cB", 0) >= 1,
              f"cC 等待期间 cA/cB 合成仍持租约：{busy_now}")
        time.sleep(0.3)  # hold the full-slots state briefly
        check(th_c.is_alive(), "名额全满时 cC 请求保持等待，未被立即拒绝/返回")
        gate_control(base, "cA", "resume")
        th_c.join(15)
        check(not th_c.is_alive(), "腾名额后等待中的 cC 请求返回")
        check(box_c.get("status") == 200,
              f"cC 服务端等待后状态查询 200（实际 {box_c.get('status')}："
              f"{box_c.get('body', b'')[:120]!r}）")
        check(box_c.get("elapsed", 0) >= 0.25,
              f"cC 在队列中等待了 {box_c.get('elapsed', 0):.2f}s（>=0.25s），"
              f"不是立即成功")
        th_a.join(10)
        check(box_a.get("status") == 200
              and box_a.get("headers", {}).get("Content-Type") == "audio/wav"
              and box_a.get("headers", {}).get("X-Mix-End-Segment") == "2",
              f"cA 暂停解除后原合成正常完成（HTTP {box_a.get('status')}，"
              f"end={box_a.get('headers', {}).get('X-Mix-End-Segment')}）")

        # --- Fill the second busy slot with cC (give it data + pause).
        for track in ("L", "R"):
            for seq in (1, 2):
                code, _body = send_sample(base, "cC", track, seq)
                check(code == 201,
                      f"cB 仍暂停期间给 cC 写入 {track}:{seq} -> 201 (HTTP {code})")
        gate_control(base, "cC", "pause")
        th_cmix, box_cmix = start_background_mix(base, "cC")
        wait_gate_waiting(base, "cC")

        # --- New session cD finds both slots busy -> 503 + Retry-After.
        t0 = time.monotonic()
        st_d, h_d, b_d = http_request(
            "GET", f"{base}/sessions/cD/status", timeout=15)
        waited = time.monotonic() - t0
        check(st_d == 503, f"名额满且各场在途时 cD 得到 503（实际 {st_d}）")
        check(2.0 <= waited < 10.0,
              f"服务端等待超时约 3s 后才提示重试（实测 {waited:.2f}s）")
        check(h_d.get("Retry-After") == "3",
              f"503 带 Retry-After: 3（实际 {h_d.get('Retry-After')!r}）")
        try:
            detail = json.loads(b_d)["detail"]
            check(detail.get("error") == "wal_fd_capacity",
                  f"503 错误体标记 wal_fd_capacity：{detail.get('error')}")
        except Exception as exc:
            raise CheckFailure(f"503 body not JSON detail: {b_d[:200]!r} ({exc})")

        # Drain cB and retry cD client-side -> success.
        gate_control(base, "cB", "resume")
        th_b.join(10)
        check(box_b.get("status") == 200
              and box_b.get("headers", {}).get("X-Mix-End-Segment") == "2",
              f"cB 暂停解除后原合成正常完成（HTTP {box_b.get('status')}）")
        time.sleep(0.3)
        st_d2, _h2, _b2 = http_request(
            "GET", f"{base}/sessions/cD/status", timeout=15)
        check(st_d2 == 200, f"腾出名额后客户端重试 cD -> 200（实际 {st_d2}）")

        gate_control(base, "cC", "resume")
        th_cmix.join(10)
        check(box_cmix.get("status") == 200
              and box_cmix.get("headers", {}).get("X-Mix-End-Segment") == "2",
              f"cC 暂停解除后原合成正常完成（HTTP {box_cmix.get('status')}）")
        return {"wait_success_elapsed": round(box_c.get("elapsed", 0), 2),
                "capacity_503_wait": round(waited, 2)}
    finally:
        for session in gate_resume_all:
            try:
                gate_control(base, session, "resume")
            except Exception:
                pass


# ----------------------------------------------------------------- scenario 3
def pause_isolation_check(base: str, pid: int | None = None) -> dict:
    print("\n=== 场景 3：一场合成受控暂停，尚有空位时另一场补片即时回执 ===",
          flush=True)
    session_a, session_b = "pA", "pB"
    try:
        for seq in (1, 2):
            for track in ("L", "R"):
                code, _body = send_sample(base, session_a, track, seq)
                check(code == 201, f"预置 {session_a} {track}:{seq} 已回执")
        # pB has L1/R1/L2 but is missing R:2 -- the repair target.
        for track, seq in (("L", 1), ("R", 1), ("L", 2)):
            code, _body = send_sample(base, session_b, track, seq)
            check(code == 201, f"预置 {session_b} {track}:{seq} 已回执")

        snap = pool_snapshot(base)
        check(snap.get("max_open") == 3 and snap.get("open_fd_count") == 2,
              f"cap=3 预置两场后打开 2 个 WAL 句柄（"
              f"{snap.get('open_fd_count')}/{snap.get('max_open')}），尚有空位")

        gate_control(base, session_a, "pause")
        th_a, box_a = start_background_mix(base, session_a)
        wait_gate_waiting(base, session_a)
        snap = pool_snapshot(base)
        check(snap.get("open_fd_count") == 2,
              f"pA 合成暂停期间句柄数保持 2（暂停的合成持租约）")
        check(snap.get("max_open", 0) - snap.get("open_fd_count", 0) >= 1,
              "池内仍有空闲 WAL 名额")
        if pid:
            handles = count_wal_handles(pid)
            check(len(handles) == 2,
                  f"/proc 核对暂停期间 wal.log 句柄=2（实际 {len(handles)}）")

        t0 = time.monotonic()
        code, body = send_sample(base, session_b, "R", 2)
        repair_latency = time.monotonic() - t0
        check(code == 201 and b'"stored"' in body,
              f"pA 合成暂停期间 pB 补片 R:2 落盘回执 201 stored（HTTP {code}）")
        check(repair_latency < 5.0,
              f"补片往返 {repair_latency * 1000:.0f}ms，未被暂停的合成阻塞")

        status, _h, body_json = http_request(
            "GET", f"{base}/sessions/{session_b}/status", timeout=10)
        payload = json.loads(body_json)
        check(status == 200
              and payload["tracks"]["R"] == [1, 2]
              and payload["complete_prefix_from_1"] == 2,
              f"pB 补片后 L/R 1..2 连续齐备（prefix="
              f"{payload['complete_prefix_from_1']}）")

        gate_control(base, session_a, "resume")
        th_a.join(10)
        check(box_a.get("status") == 200
              and box_a.get("headers", {}).get("Content-Type") == "audio/wav"
              and box_a.get("headers", {}).get("X-Mix-End-Segment") == "2",
              f"pA 解除暂停后点播完成（HTTP {box_a.get('status')}，"
              f"{len(box_a.get('body', b''))} 字节 WAV）")
        return {"repair_latency_ms": round(repair_latency * 1000, 1)}
    finally:
        try:
            gate_control(base, session_a, "resume")
        except Exception:
            pass


# ----------------------------------------------------------------------- auto
def auto() -> int:
    work = os.path.join(WORK_DIR, "fd-cap")
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work, exist_ok=True)

    # Each scenario gets a FRESH server + DATA_DIR so LRU state from one
    # scenario cannot contaminate the next (the CLI subcommands likewise
    # target a dedicated server).
    port_proc = free_port()
    port_cap = free_port()
    port_pause = free_port()
    base_proc = f"http://127.0.0.1:{port_proc}"
    base_cap = f"http://127.0.0.1:{port_cap}"
    base_pause = f"http://127.0.0.1:{port_pause}"

    servers = []
    report: dict = {}
    try:
        proc_srv, log_proc = start_server(
            port_proc, os.path.join(work, "data-proc2"),
            env_extra={"WAL_MAX_OPEN": "2", "WAL_OPEN_WAIT_TIMEOUT": "3"})
        servers.append(proc_srv)
        print(f"[auto] 场景1 cap=2 服务 {base_proc} pid={proc_srv.pid} "
              f"log={log_proc}", flush=True)
        report["proc_check"] = proc_check(base_proc, proc_srv.pid)

        cap_srv, log_cap = start_server(
            port_cap, os.path.join(work, "data-cap2"),
            env_extra={"WAL_MAX_OPEN": "2", "WAL_OPEN_WAIT_TIMEOUT": "3"})
        servers.append(cap_srv)
        print(f"[auto] 场景2 cap=2 服务 {base_cap} pid={cap_srv.pid} "
              f"log={log_cap}", flush=True)
        report["capacity"] = capacity_check(base_cap, pid=cap_srv.pid)

        pause_srv, log_pause = start_server(
            port_pause, os.path.join(work, "data-pause3"),
            env_extra={"WAL_MAX_OPEN": "3", "WAL_OPEN_WAIT_TIMEOUT": "5"})
        servers.append(pause_srv)
        print(f"[auto] 场景3 cap=3 服务 {base_pause} pid={pause_srv.pid} "
              f"log={log_pause}", flush=True)
        report["pause_isolation"] = pause_isolation_check(
            base_pause, pid=pause_srv.pid)

        os.makedirs(WORK_DIR, exist_ok=True)
        with open(os.path.join(WORK_DIR, "fd-cap-report.json"), "w",
                  encoding="utf-8") as fh:
            json.dump(report, fh, ensure_ascii=False, indent=2, default=str)
        print("\n########## FD-CAP REPRODUCTION: ALL CHECKS PASSED ##########",
              flush=True)
        print(f"报告已写入 {os.path.join(WORK_DIR, 'fd-cap-report.json')}",
              flush=True)
        return 0
    except CheckFailure as exc:
        print(f"\n########## FD-CAP REPRODUCTION FAILED: {exc} ##########",
              flush=True)
        return 1
    finally:
        for server in reversed(servers):
            stop_server(server)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command")

    p_auto = sub.add_parser("auto", help="start servers locally and run all checks")
    p_proc = sub.add_parser("proc-check", help="load 3 sessions + /proc sampling")
    p_proc.add_argument("--base", required=True)
    p_proc.add_argument("--pid", type=int, default=None)
    p_proc.add_argument("--samples-dir", default=SAMPLES_DIR)
    p_proc.add_argument("--burst-seconds", type=float, default=8.0)
    p_proc.add_argument("--workers", type=int, default=12)

    p_cap = sub.add_parser("capacity", help="wait / 503 / retry flow")
    p_cap.add_argument("--base", required=True)
    p_cap.add_argument("--pid", type=int, default=None)

    p_pause = sub.add_parser("pause-isolation", help="paused mix vs repair")
    p_pause.add_argument("--base", required=True)
    p_pause.add_argument("--pid", type=int, default=None)

    args = parser.parse_args()
    try:
        if args.command in (None, "auto"):
            return auto()
        if args.command == "proc-check":
            proc_check(args.base, args.pid, args.samples_dir,
                       args.burst_seconds, args.workers)
            print("\nproc-check: ALL CHECKS PASSED")
            return 0
        if args.command == "capacity":
            capacity_check(args.base, args.pid)
            print("\ncapacity: ALL CHECKS PASSED")
            return 0
        if args.command == "pause-isolation":
            pause_isolation_check(args.base, args.pid)
            print("\npause-isolation: ALL CHECKS PASSED")
            return 0
    except CheckFailure as exc:
        print(f"\nCHECK FAILED: {exc}", file=sys.stderr)
        return 1
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
