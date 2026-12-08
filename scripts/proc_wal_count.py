#!/usr/bin/env python3
"""Sample the number of open ``wal.log`` handles of a process via /proc.

Stdlib only. Useful for the WAL fd-cap reproduction, both on the host
(``--pid`` = the uvicorn host pid) and inside the app container
(``--pid 1``).

Examples:
  python3 scripts/proc_wal_count.py --pid $(pgrep -f 'uvicorn main:app' | head -1) \
      --seconds 20 --expect-max 2
  docker compose exec app python /scripts/proc_wal_count.py --pid 1 \
      --seconds 20 --expect-max 2
"""

from __future__ import annotations

import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from repro_common import count_wal_handles  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--pid", type=int, required=True)
    ap.add_argument("--seconds", type=float, default=15.0)
    ap.add_argument("--interval", type=float, default=0.02)
    ap.add_argument("--expect-max", type=int, default=None,
                    help="fail if the observed handle count ever exceeds this")
    args = ap.parse_args()

    t0 = time.monotonic()
    max_count = 0
    max_sessions: set[str] = set()
    samples = 0
    while time.monotonic() - t0 < args.seconds:
        handles = count_wal_handles(args.pid)
        count = len(handles)
        sessions = sorted({s for _fd, s, _p in handles})
        max_count = max(max_count, count)
        max_sessions.update(sessions)
        samples += 1
        ts = time.monotonic() - t0
        print(f"[{ts:6.2f}s] wal.log handles={count} sessions={sessions}")
        time.sleep(args.interval)

    print(f"---- {samples} samples over {args.seconds:.0f}s ----")
    print(f"max wal.log handles observed: {max_count}")
    print(f"sessions that held a WAL handle: {sorted(max_sessions)}")
    if args.expect_max is not None:
        if max_count > args.expect_max:
            print(f"FAIL: observed {max_count} handles > expected cap {args.expect_max}")
            return 1
        print(f"PASS: never exceeded cap {args.expect_max}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
