"""T8 queue observability: during a T2-shaped load, poll /queue/status and
/queue/status/{id}; required fields must be present and the per-request ETA
must land within 30% of the actual wait (median over samples).

Run: python tests/t8_observability.py
"""
from __future__ import annotations

import json
import sys
import threading
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
from harness import (PacerProc, evidence_dir, make_variant_prompt,
                     parse_pacer_log, post_chat, wait_engine_idle)

EV = evidence_dir("t8")
PROMPTS = [make_variant_prompt(i) for i in range(20)]
WATCH = ["t8-q1", "t8-q2", "t8-q3"]


def main() -> int:
    wait_engine_idle()
    log_path = EV / "pacer.log"
    pacer = PacerProc("t8", PACER_DB_PATH=str(EV / "pacer.db"),
                      PACER_LOG_FILE=str(log_path)).start()
    threads = []

    def fire(key, idx):
        post_chat(pacer.base, PROMPTS[idx], max_tokens=256, rid=key)

    samples: list[dict] = []
    stop_sampling = threading.Event()

    def sampler():
        with httpx.Client(trust_env=False, timeout=5) as c:
            while not stop_sampling.is_set():
                for rid in WATCH:
                    try:
                        s = c.get(pacer.base + f"/queue/status/{rid}").json()
                        s["_t"] = time.time()
                        samples.append(s)
                    except Exception:
                        pass
                stop_sampling.wait(0.2)

    try:
        for i in range(12):
            t = threading.Thread(target=fire, args=(f"t8-f{i:02d}", i))
            t.start()
            threads.append(t)
        time.sleep(1.5)
        for i in range(1, 5):
            t = threading.Thread(target=fire, args=(f"t8-q{i}", 12 + i))
            t.start()
            threads.append(t)
        time.sleep(0.5)
        ts = threading.Thread(target=sampler)
        ts.start()
        for t in threads:
            t.join(timeout=420)
        stop_sampling.set()
        ts.join(timeout=10)
        status_snapshot = httpx.get(pacer.base + "/queue/status",
                                    timeout=5).json()
    finally:
        pacer.stop()

    events = parse_pacer_log(log_path)
    rel = {e["request_id"]: e["ts"] for e in events if e["event"] == "release"}
    enq = {e["request_id"]: e["ts"] for e in events if e["event"] == "enqueue"}

    # ETA accuracy: per sample compare eta_seconds with the real remaining wait
    errors = []
    detail = []
    for s in samples:
        rid = s.get("request_id")
        if rid in rel and s.get("eta_seconds") is not None and rid in enq:
            actual_remaining = rel[rid] - s["_t"]
            if actual_remaining > 0.5:        # ignore last-moment samples
                err = abs(s["eta_seconds"] - actual_remaining) / actual_remaining
                errors.append(err)
                detail.append({"rid": rid, "eta": s["eta_seconds"],
                               "actual_remaining": round(actual_remaining, 2),
                               "rel_err": round(err, 3)})
    errors.sort()
    median_err = errors[len(errors) // 2] if errors else None

    required = {"in_flight", "max_in_flight", "queue_depth", "tiers",
                    "release_rate_per_min", "gate"}
    checks = {
        "status_fields": required <= set(status_snapshot),
        "status_gate_fields": {"open", "kv_usage_perc", "kv_high", "kv_low"}
                              <= set(status_snapshot.get("gate", {})),
        "per_request_fields": all(
            {"tier", "status"} <= set(s) for s in samples),
        "position_and_eta_present": any(
            s.get("position") is not None and s.get("eta_seconds") is not None
            for s in samples),
        "eta_samples_ge_10": len(errors) >= 10,
        "eta_median_err_le_30pct": median_err is not None and median_err <= 0.30,
    }
    result = {"checks": checks,
              "eta_samples": len(errors),
              "eta_median_rel_err": median_err,
              "eta_p90_rel_err": (errors[int(len(errors) * 0.9)]
                                  if errors else None),
              "eta_detail_head": detail[:12],
              "verdict": "PASS" if all(checks.values()) else "FAIL"}
    (EV / "samples.json").write_text(json.dumps(samples, indent=1))
    (EV / "result.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2, default=str))
    print(json.dumps({k: result[k] for k in
                      ("checks", "eta_samples", "eta_median_rel_err",
                       "eta_p90_rel_err", "verdict")}, indent=1, default=str))
    return 0 if result["verdict"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
