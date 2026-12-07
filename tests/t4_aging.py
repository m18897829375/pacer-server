"""T4 aging: PACER_AGING_SECONDS=10. All 12 slots busy with DISTINCT-prompt p0
long requests, a p20 task queues behind a deep p0 backlog; it must promote
20->10->0 in the log and then complete (no starvation).

Run: python tests/t4_aging.py
"""
from __future__ import annotations

import json
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from harness import (PacerProc, evidence_dir, make_variant_prompt,
                     parse_pacer_log, post_chat, wait_engine_idle)

EV = evidence_dir("t4")
# unique prefixes per request: no prefix-cache sharing, each ~5-8s of work
PROMPTS = [make_variant_prompt(i) for i in range(64)]
P0 = {"X-Pacer-Priority": "0"}


def main() -> int:
    wait_engine_idle()
    log_path = EV / "pacer.log"
    pacer = PacerProc("t4", PACER_AGING_SECONDS=10,
                      PACER_DB_PATH=str(EV / "pacer.db"),
                      PACER_LOG_FILE=str(log_path)).start()
    results: dict[str, dict] = {}
    threads = []

    def fire(key, idx, prio=None):
        hdrs = {"X-Pacer-Priority": str(prio)} if prio is not None else P0
        results[key] = post_chat(pacer.base, PROMPTS[idx % len(PROMPTS)],
                                 max_tokens=256, headers=hdrs, rid=f"t4-{key}")

    try:
        # 12 fillers occupy every slot (explicit tier 0)
        for i in range(12):
            t = threading.Thread(target=fire, args=(f"fill{i:02d}", i))
            t.start()
            threads.append(t)
        time.sleep(2.0)                    # fillers are in flight
        # the p20 task queues; then a deep p0 backlog piles on top of it
        t_low = threading.Thread(target=fire, args=("low", 12, 20))
        t_low.start()
        threads.append(t_low)
        time.sleep(1.0)
        for i in range(48):                # p0 backlog keeps slots busy > 22s
            t = threading.Thread(target=fire, args=(f"bg{i:02d}", 13 + i))
            t.start()
            threads.append(t)
            time.sleep(0.05)
        for t in threads:
            t.join(timeout=600)
    finally:
        pacer.stop()

    events = parse_pacer_log(log_path)
    enq_ts = next((e["ts"] for e in events
                   if e["event"] == "enqueue" and e.get("request_id") == "t4-low"),
                  None)
    promos = [(e["from_tier"], e["to_tier"], round(e["ts"] - enq_ts, 1))
              for e in events if e["event"] == "aging_promotion"
              and e.get("request_id") == "t4-low"]
    rel_ts = next((e["ts"] for e in events
                   if e["event"] == "release" and e.get("request_id") == "t4-low"),
                  None)
    low = results.get("low", {})
    checks = {
        "promoted_20_to_10": any(p[0] == 20 and p[1] == 10 for p in promos),
        "promoted_10_to_0": any(p[0] == 10 and p[1] == 0 for p in promos),
        "low_completed": bool(low.get("ok")),
        "all_60_p0_completed": all(
            results.get(k, {}).get("ok")
            for k in [f"fill{i:02d}" for i in range(12)]
            + [f"bg{i:02d}" for i in range(48)]),
        "low_waited_ge_20s": (rel_ts is not None and enq_ts is not None
                              and rel_ts - enq_ts >= 20),
    }
    result = {"checks": checks, "promotions": promos,
              "low_queue_wait_s": (round(rel_ts - enq_ts, 1)
                                   if rel_ts and enq_ts else None),
              "low_result": {k: low.get(k) for k in ("ok", "e2e", "ttft")},
              "verdict": "PASS" if all(checks.values()) else "FAIL"}
    (EV / "result.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2, default=str))
    print(json.dumps(result, ensure_ascii=False, indent=1, default=str))
    return 0 if result["verdict"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
