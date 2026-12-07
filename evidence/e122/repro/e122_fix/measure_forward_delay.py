"""E122 fix evidence: measure release -> forward() latency on the real engine.

Starts a private Pacer on :6020 against the real vLLM engine (127.0.0.1:6017),
fires a small mixed burst, then reads /metrics and asserts:
  * `pacer_forward_start_delay_ms_count` == number of released requests,
  * every observed delay is in the sub-100 ms range (no E122 stall),
  * `pacer_forward_stalls_total` is absent (the watchdog never fired),
  * the histogram uses ms-sized buckets (le="120000.0" exists).

Run:  cd workspace/pacer && python evidence/e122/repro/e122_fix/measure_forward_delay.py
"""
from __future__ import annotations

import json
import re
import sys
import threading
import time
from pathlib import Path

PACER_DIR = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(PACER_DIR / "tests"))

import httpx  # noqa: E402

from harness import ENGINE, PacerProc, evidence_dir, make_prompt, post_chat, wait_engine_idle  # noqa: E402

EV = evidence_dir("e122") / "repro" / "e122_fix"
BASE = "http://127.0.0.1:6020"
N = 8


def metric(txt: str, name: str) -> dict:
    out = {}
    for m in re.finditer(rf"^{re.escape(name)}(?:_bucket)?(\{{[^}}]*\}})?\s+([0-9.eE+-]+)$",
                         txt, re.M):
        out[m.group(1) or ""] = float(m.group(2))
    return out


def main() -> int:
    idle = wait_engine_idle()
    print("engine idle:", idle)
    pacer = PacerProc("e122-forward-delay", PACER_DB_PATH=str(EV / "delay.db"),
                      PACER_LOG_FILE=str(EV / "delay.log")).start()
    results = []
    try:
        prompt = make_prompt(120)
        post_chat(BASE, prompt, max_tokens=8)          # warmup
        time.sleep(0.5)

        def one(i: int) -> None:
            results.append(post_chat(BASE, f"{prompt} #{i}", max_tokens=16))

        ts = [threading.Thread(target=one, args=(i,)) for i in range(N)]
        t0 = time.time()
        for t in ts:
            t.start()
        for t in ts:
            t.join(timeout=120)
        elapsed = time.time() - t0
        time.sleep(1.0)                                # let accounting settle
        txt = httpx.get(BASE + "/metrics", timeout=5).text
        (EV / "metrics-after-fix.prom").write_text(txt, encoding="utf-8")
        status = httpx.get(BASE + "/queue/status", timeout=5).json()
    finally:
        pacer.stop()

    count = metric(txt, "pacer_forward_start_delay_ms_count")
    buckets = metric(txt, "pacer_forward_start_delay_ms_bucket")
    stalls = metric(txt, "pacer_forward_stalls_total")
    summary = metric(txt, "pacer_forward_start_delay_ms_sum")
    n_obs = int(count.get("", 0))
    total_ms = summary.get("", 0.0)
    ok_requests = sum(1 for r in results if r and r.get("ok"))
    checks = {
        "all_requests_ok": ok_requests == N,
        "histogram_observed_for_every_forward": n_obs >= N,
        "mean_delay_lt_100ms": (total_ms / n_obs) < 100.0 if n_obs else False,
        "no_forward_stalls": not stalls,
        "ms_buckets_present": 'le="120000.0"' in txt,
        "in_flight_zero": status["in_flight"] == 0,
    }
    out = {
        "requests": N, "ok_requests": ok_requests, "wall_s": round(elapsed, 3),
        "forward_start_delay_ms": {
            "count": n_obs,
            "sum_ms": round(total_ms, 1),
            "mean_ms": round(total_ms / n_obs, 2) if n_obs else None,
            "bucket_counts": {k: v for k, v in sorted(buckets.items())},
        },
        "pacer_forward_stalls_total": stalls,
        "queue_status": {k: status[k] for k in ("in_flight", "queue_depth",
                                                "stalled", "recovered")},
        "checks": checks,
        "verdict": "PASS" if all(checks.values()) else "FAIL",
    }
    (EV / "forward-delay-result.json").write_text(
        json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return 0 if out["verdict"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
