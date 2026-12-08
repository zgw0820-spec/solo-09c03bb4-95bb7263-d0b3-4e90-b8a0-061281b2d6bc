#!/usr/bin/env python3
"""Half-written WAL tail reproduction with restart cycles.

Drives a local uvicorn server through the exact story from the task:

  1. A session has ACKed segments L/R 1..3.
  2. /debug/crash appends a 30-byte torn R:4 record, fsyncs and exits
     (simulated power cut). The torn bytes are visible on disk.
  3. Restart: WAL recovery discards exactly the torn tail; the six
     confirmed records survive and the half-written R:4 is invisible.
  4. Immediately fire playback (mix) and repair upload (R:4) at the same
     time against the recovering session. The mix still serves 1..3 and
     the repair is persisted + ACKed.
  5. Restart again: the repaired R:4 is still readable; filling L:4
     extends the playable run to 1..4.
  6. Resending the same content -> 200 duplicate; different content for
     the same segment -> 409 (original idempotency/conflict rules).

Self-contained: starts and stops its own server subprocesses.

Usage: python3 scripts/repro_recovery.py
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from repro_common import (  # noqa: E402
    SAMPLES_DIR,
    WORK_DIR,
    free_port,
    http_request,
    send_sample,
    start_server,
    stop_server,
)

SEGMENT_BYTES = 32000
RECORD_SIZE = 24 + SEGMENT_BYTES  # header + payload


class CheckFailure(Exception):
    pass


def check(condition: bool, message: str) -> None:
    if not condition:
        raise CheckFailure(message)
    print(f"[PASS] {message}", flush=True)


def get_json(base: str, path: str):
    status, headers, body = http_request("GET", base + path, timeout=30)
    return status, headers, json.loads(body)


def main() -> int:
    work_dir = os.path.join(WORK_DIR, "recovery")
    shutil.rmtree(work_dir, ignore_errors=True)
    data_dir = os.path.join(work_dir, "data")
    session = "half"
    wal_path = os.path.join(data_dir, session, "wal.log")

    port = free_port()
    base = f"http://127.0.0.1:{port}"
    proc = None
    try:
        proc, log_path = start_server(
            port, data_dir,
            env_extra={"WAL_MAX_OPEN": "4", "WAL_OPEN_WAIT_TIMEOUT": "5"},
        )
        print(f"[recovery] server {base} pid={proc.pid} log={log_path}", flush=True)

        # ------------------------------------------------- 1. confirmed data
        for seq in (1, 2, 3):
            for track in ("L", "R"):
                code, _body = send_sample(base, session, track, seq)
                check(code == 201, f"崩溃前已回执 {track}:{seq} (HTTP {code})")
        good_end = 6 * RECORD_SIZE
        size_before = os.path.getsize(wal_path)
        check(size_before == good_end,
              f"崩溃前 WAL 大小 {size_before} == 6 条完整记录 {good_end}")

        # --------------------------------------- 2. torn append + hard exit
        t0 = time.monotonic()
        try:
            http_request(
                "POST",
                f"{base}/debug/crash?session={session}&track=R&seq=4&cut=30",
                data=b"", timeout=10,
            )
        except Exception as exc:
            print(f"[info] crash HTTP call ended as expected: "
                  f"{type(exc).__name__}", flush=True)
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            stop_server(proc)
            raise CheckFailure("debug crash did not kill the server within 15s")
        print(f"[PASS] /debug/crash made the process exit "
              f"(code={proc.returncode}) after {time.monotonic() - t0:.2f}s",
              flush=True)
        proc = None

        torn_size = os.path.getsize(wal_path)
        check(torn_size == good_end + 30,
              f"半写尾在盘：WAL {torn_size} = 完好 {good_end} + 撕裂 30 字节")

        # --------------------------------------------- 3. restart + recovery
        proc, log_path = start_server(
            port, data_dir,
            env_extra={"WAL_MAX_OPEN": "4", "WAL_OPEN_WAIT_TIMEOUT": "5"},
        )
        print(f"[recovery] restarted server pid={proc.pid} log={log_path}",
              flush=True)

        # ----------------------- 4. concurrent playback + repair on first use
        results: dict = {}
        barrier = threading.Barrier(2)

        def mix_worker():
            barrier.wait(timeout=10)
            t = time.monotonic()
            status, headers, body = http_request(
                "GET", f"{base}/sessions/{session}/mix?start=1", timeout=30)
            results["mix"] = (status, headers, body, time.monotonic() - t)

        def repair_worker():
            barrier.wait(timeout=10)
            t = time.monotonic()
            code, body = send_sample(base, session, "R", 4)
            results["repair"] = (code, body, time.monotonic() - t)

        th_mix = threading.Thread(target=mix_worker, daemon=True)
        th_rep = threading.Thread(target=repair_worker, daemon=True)
        th_mix.start()
        th_rep.start()
        th_mix.join(30)
        th_rep.join(30)
        check(not th_mix.is_alive() and not th_rep.is_alive(),
              "并发点播与补传两个请求均已返回")

        mix_status, mix_headers, mix_body, mix_elapsed = results["mix"]
        rep_code, rep_body, rep_elapsed = results["repair"]

        check(mix_status == 200
              and mix_headers.get("Content-Type") == "audio/wav",
              f"重启后并发点播 200 audio/wav（HTTP {mix_status}，"
              f"{len(mix_body)} 字节，{mix_elapsed * 1000:.0f}ms）")
        check(mix_headers.get("X-Mix-Start-Segment") == "1"
              and mix_headers.get("X-Mix-End-Segment") == "3"
              and mix_headers.get("X-Mix-Segment-Count") == "3",
              f"点播只合成已齐备的 1–3 段（end={mix_headers.get('X-Mix-End-Segment')}，"
              f"count={mix_headers.get('X-Mix-Segment-Count')}）")
        missing = mix_headers.get("X-Mix-Next-Missing-Channels", "")
        check(mix_headers.get("X-Mix-Next-Segment") == "4"
              and set(missing.split(",")) == {"L", "R"},
              f"下一段 4 标注缺声道 {missing!r}（半写的 R:4 不可见、L:4 未发）")
        check(rep_code == 201 and b'"stored"' in rep_body,
              f"并发补传 R:4 落盘回执 201 stored（HTTP {rep_code}，"
              f"{rep_elapsed * 1000:.0f}ms）：{rep_body[:120]!r}")

        status_code, _h, status = get_json(base, f"/sessions/{session}/status")
        check(status_code == 200, "补传后状态查询 200")
        wal = status["wal"]
        check(wal["recovered_records"] == 6,
              f"恢复找回 6 条已回执记录（实际 {wal['recovered_records']}）")
        check(wal["recovered_truncated_bytes"] == 30,
              f"原地丢弃 30 字节半写尾（实际 "
              f"{wal['recovered_truncated_bytes']}）")
        check(status["tracks"]["L"] == [1, 2, 3]
              and status["tracks"]["R"] == [1, 2, 3, 4],
              f"已回执片段全部保留、半写片不可见：L={status['tracks']['L']} "
              f"R={status['tracks']['R']}")
        check(status["complete_prefix_from_1"] == 3,
              f"连续齐备前缀仍为 3（L:4 尚缺）："
              f"{status['complete_prefix_from_1']}")
        check(os.path.getsize(wal_path) == good_end + RECORD_SIZE,
              f"截断点后续写补片：WAL 大小 = {good_end + RECORD_SIZE}")

        # --------------------------------------- 5. restart again -> durable
        stop_server(proc)
        proc = None
        proc, log_path = start_server(
            port, data_dir,
            env_extra={"WAL_MAX_OPEN": "4", "WAL_OPEN_WAIT_TIMEOUT": "5"},
        )
        print(f"[recovery] second restart pid={proc.pid} log={log_path}",
              flush=True)
        status_code, _h, status = get_json(base, f"/sessions/{session}/status")
        check(status_code == 200
              and status["wal"]["recovered_records"] == 7
              and status["wal"]["recovered_truncated_bytes"] == 0,
              f"补片回执后再重启：7 条记录全部找回、无尾丢弃"
              f"（records={status['wal']['recovered_records']}）")
        check(status["tracks"]["R"] == [1, 2, 3, 4],
              f"补片 R:4 重启后仍可读：R={status['tracks']['R']}")

        mix_status, mix_headers, mix_body = http_request(
            "GET", f"{base}/sessions/{session}/mix?start=1", timeout=30
        )[:3]
        check(mix_status == 200
              and mix_headers.get("X-Mix-End-Segment") == "3",
              "再重启后点播 1–3 段仍正常")

        code, body = send_sample(base, session, "L", 4)
        check(code == 201, f"补齐 L:4 -> 201（HTTP {code}）")
        mix_status, mix_headers, mix_body = http_request(
            "GET", f"{base}/sessions/{session}/mix?start=1", timeout=30
        )[:3]
        check(mix_status == 200
              and mix_headers.get("X-Mix-Start-Segment") == "1"
              and mix_headers.get("X-Mix-End-Segment") == "4"
              and mix_headers.get("X-Mix-Segment-Count") == "4",
              f"L/R 第 4 段齐备后合成第 1–4 段 WAV（{len(mix_body)} 字节）")

        # --------------------------------------- 6. duplicate / conflict rules
        code, body = send_sample(base, session, "R", 4)
        check(code == 200 and b"duplicate" in body,
              f"同内容重送 R:4 -> 200 duplicate（HTTP {code}）")
        code, body = send_sample(base, session, "L", 3)
        check(code == 200 and b"duplicate" in body,
              f"同内容重送 L:3 -> 200 duplicate（HTTP {code}）")

        conflict_path = os.path.join(SAMPLES_DIR, "R", "000004.pcm")
        with open(conflict_path, "rb") as fh:
            conflicting = bytearray(fh.read())
        conflicting[100:108] = b"\xff" * 8  # same length, different content
        code, _h, body = http_request(
            "POST", f"{base}/sessions/{session}/segments/R/4",
            data=bytes(conflicting),
            headers={"Content-Type": "application/octet-stream"}, timeout=30)
        check(code == 409, f"同段不同内容冲突 -> 409（实际 {code}：{body[:120]!r}）")

        print("\n########## RECOVERY REPRODUCTION: ALL CHECKS PASSED ##########",
              flush=True)
        return 0
    except CheckFailure as exc:
        print(f"\n########## RECOVERY REPRODUCTION FAILED: {exc} ##########",
              flush=True)
        return 1
    finally:
        stop_server(proc)


if __name__ == "__main__":
    raise SystemExit(main())
