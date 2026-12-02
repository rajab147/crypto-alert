#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Run BOTH engines concurrently in separate subprocesses."""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import time

GRACEFUL = {0, 124, 130, 137, 143}
ENGINES = [
    ("orderflow", "orderflow_choch_live.py", "orderflow.log"),
    ("marketflow", "market_flow.py", "market_flow.log"),
]


def log(msg): print(f"[RUNALL] {msg}", flush=True)


def main() -> int:
    missing = [fn for _, fn, _ in ENGINES if not os.path.exists(fn)]
    if missing:
        log(f"FATAL missing files: {missing}")
        return 2
    procs = []
    for name, fn, logfile in ENGINES:
        env = dict(os.environ); env["ORDERFLOW_LOG_FILE"] = logfile
        p = subprocess.Popen([sys.executable, "-u", fn], env=env)
        procs.append([name, p, None])
        log(f"started {name} ({fn}) pid={p.pid} log={logfile}")

    def _on_sig(signum, frame):
        log(f"signal {signum} -> terminating children")
        for _, p, _ in procs:
            if p.poll() is None: p.terminate()
        deadline = time.time() + 20
        while time.time() < deadline and any(p.poll() is None for _, p, _ in procs):
            time.sleep(0.5)
        for _, p, _ in procs:
            if p.poll() is None: p.kill()
        sys.exit(130 if signum == signal.SIGINT else 143)

    signal.signal(signal.SIGINT, _on_sig)
    signal.signal(signal.SIGTERM, _on_sig)
    try:
        while any(p.poll() is None for _, p, _ in procs):
            for row in procs:
                if row[2] is None and row[1].poll() is not None:
                    row[2] = row[1].returncode
                    log(f"{row[0]} exited code={row[2]}")
                    if row[2] not in GRACEFUL:
                        log(f"{row[0]} FAILED -> stopping other engine")
                        for o in procs:
                            if o[1].poll() is None: o[1].terminate()
            time.sleep(1.0)
    except KeyboardInterrupt:
        _on_sig(signal.SIGINT, None)
    for row in procs:
        if row[2] is None:
            row[2] = row[1].wait()
            log(f"{row[0]} exited code={row[2]}")
    codes = {r[0]: r[2] for r in procs}
    bad = {n: c for n, c in codes.items() if c not in GRACEFUL}
    if bad:
        log(f"FAILED engines: {bad}")
        return 1
    log(f"all engines finished gracefully: {codes}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
