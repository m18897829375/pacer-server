"""T9 orchestration: setup profile+tasks, start pacer (default 12/750) with a
fresh evidence log, run the 16-lane lockstep replay, then analyze.

Run: python tests/t9_run.py
"""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from harness import PacerProc, evidence_dir, wait_engine_idle

EV = evidence_dir("t9")
TESTS = Path(__file__).resolve().parent


def main() -> int:
    r = subprocess.run(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass",
                        "-File", str(TESTS / "t9_setup.ps1")],
                       capture_output=True, text=True, timeout=120)
    print(r.stdout)
    if r.returncode != 0:
        print(r.stderr)
        return 2
    wait_engine_idle()
    pacer = PacerProc("t9", PACER_DB_PATH=str(EV / "pacer.db"),
                      PACER_LOG_FILE=str(EV / "pacer.log")).start()
    try:
        r = subprocess.run(
            ["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass",
             "-File", str(TESTS / "t9_replay.ps1")],
            capture_output=True, text=True, timeout=1800)
        (EV / "driver.out.log").write_text(r.stdout, encoding="utf-8")
        (EV / "driver.err.log").write_text(r.stderr, encoding="utf-8")
        print(r.stdout[-3000:])
        if r.returncode != 0:
            print("DRIVER FAILED:", r.stderr[-2000:])
            return 2
    finally:
        pacer.stop()
    return subprocess.run([sys.executable, str(TESTS / "t9_analyze.py")]).returncode


if __name__ == "__main__":
    raise SystemExit(main())
