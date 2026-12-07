"""T5 KV safety valve: PACER_KV_HIGH=0.05, PACER_KV_LOW=0.03 (artificially low,
engine idles at 0). Drive KV above 5% with load; the gate must close, releases
stop, new requests queue; after the load ends and KV falls below 3% the gate
reopens and queued requests drain. Restores default config at the end.

Run: python tests/t5_kv_gate.py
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

EV = evidence_dir("t5")
# unique prefixes -> no shared prefix cache -> KV climbs with concurrency
PROMPTS = [make_variant_prompt(i) for i in range(12)]


def main() -> int:
    wait_engine_idle()
    log_path = EV / "pacer.log"
    pacer = PacerProc("t5", PACER_KV_HIGH=0.05, PACER_KV_LOW=0.03,
                      PACER_DB_PATH=str(EV / "pacer.db"),
                      PACER_LOG_FILE=str(log_path)).start()
    results: dict[str, dict] = {}
    threads = []

    def fire(key, idx, max_tokens=256):
        results[key] = post_chat(pacer.base, PROMPTS[idx % len(PROMPTS)],
                                 max_tokens=max_tokens, rid=f"t5-{key}")

    try:
        # wave 1: 8 requests -> in flight; KV climbs past 5% within seconds
        for i in range(8):
            t = threading.Thread(target=fire, args=(f"w1-{i}", i))
            t.start()
            threads.append(t)
        # wait for gate_close
        deadline = time.time() + 60
        closed = False
        while time.time() < deadline:
            if any(e["event"] == "gate_close"
                   for e in parse_pacer_log(log_path)):
                closed = True
                break
            time.sleep(0.5)
        # wave 2: 3 more requests; must queue while the gate is closed
        for i in range(3):
            t = threading.Thread(target=fire, args=(f"w2-{i}", 8 + i))
            t.start()
            threads.append(t)
        time.sleep(4.0)
        queued_while_closed = None
        if closed:
            import httpx
            qs = httpx.get(pacer.base + "/queue/status", timeout=5).json()
            queued_while_closed = qs["queue_depth"] >= 1
        # wait for everything to drain (gate reopens once KV falls)
        for t in threads:
            t.join(timeout=420)
    finally:
        pacer.stop()

    events = parse_pacer_log(log_path)
    close_ev = next((e for e in events if e["event"] == "gate_close"), None)
    open_ev = next((e for e in events if e["event"] == "gate_open"
                    and close_ev and e["ts"] > close_ev["ts"]), None)
    releases = [e for e in events if e["event"] == "release"]
    paused = None
    if close_ev and open_ev:
        paused = not any(close_ev["ts"] < r["ts"] < open_ev["ts"]
                         for r in releases)
    checks = {
        "gate_closed_on_load": closed,
        "queued_while_closed": bool(queued_while_closed),
        "no_release_while_closed": bool(paused),
        "gate_reopened": open_ev is not None,
        "all_11_completed": all(results.get(k, {}).get("ok")
                                for k in results) and len(results) == 11,
    }
    result = {"checks": checks,
              "gate_close": close_ev, "gate_open": open_ev,
              "queued_depth_seen": queued_while_closed,
              "verdict": "PASS" if all(checks.values()) else "FAIL"}
    (EV / "result.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2, default=str))
    print(json.dumps(result, ensure_ascii=False, indent=1, default=str))
    return 0 if result["verdict"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
