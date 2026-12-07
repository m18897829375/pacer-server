"""T9-B: synthetic A/B of the T9 wall-time tension.
16 worker threads each run a sequential chain of 23 short calls (mimicking the
16-lane DSH replay's ~370-call shape) through pacer at three pace settings:
750ms (spec default), 100ms, 0ms. Proves the 750ms release floor - not the
12-slot cap and not the engine - dominates the T9 wall clock.

Run: python tests/t9b_pace_ab.py [750|100|0|all]
"""
from __future__ import annotations

import json
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from harness import (PacerProc, evidence_dir, make_prompt, post_chat,
                     wait_engine_idle)

EV = evidence_dir("t9b")
LANES = 16
CALLS_PER_LANE = 23
PROMPT = make_prompt(12000)          # DSH-sized prompt (~12K tokens)
RESULTS = {}


def run_pace(pace_ms: int) -> dict:
    wait_engine_idle()
    log_path = EV / f"pacer-{pace_ms}.log"
    pacer = PacerProc(f"t9b-{pace_ms}", PACER_PACE_MS=pace_ms,
                      PACER_DB_PATH=str(EV / f"pacer-{pace_ms}.db"),
                      PACER_LOG_FILE=str(log_path)).start()
    t0 = time.perf_counter()

    def lane(i):
        for j in range(CALLS_PER_LANE):
            r = post_chat(pacer.base, PROMPT, max_tokens=64, timeout=300)
            if not r.get("ok"):
                return {"lane": i, "fail_at": j, "err": r}

    threads = [threading.Thread(target=lane, args=(i,)) for i in range(LANES)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=900)
    wall = time.perf_counter() - t0
    pacer.stop()
    total = LANES * CALLS_PER_LANE
    return {"pace_ms": pace_ms, "wall_s": round(wall, 1), "calls": total,
            "release_floor_s": round((total - 12) * pace_ms / 1000, 1)}


def main():
    which = sys.argv[1] if len(sys.argv) > 1 else "all"
    paces = [750, 100, 0] if which == "all" else [int(which)]
    out = []
    for p in paces:
        r = run_pace(p)
        out.append(r)
        print(json.dumps(r), flush=True)
    (EV / "result.json").write_text(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
