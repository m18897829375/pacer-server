"""T7 fail-open + restart recovery:
1. Fill 12 slots + queue 4 tasks (rid t7-q1..q4, tier 20).
2. Hard-kill pacer (taskkill /F). Client falls back to direct engine -> works.
3. Restart pacer on the same SQLite db: queued tasks re-queue at their ORIGINAL
   tiers (status queued / recovered), released tasks become 'orphaned' and are
   never re-executed.
4. Cleanup: admin-delete the recovered tasks.

Run: python tests/t7_failopen.py
"""
from __future__ import annotations

import json
import subprocess
import sys
import threading
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
from harness import (ENGINE, PacerProc, evidence_dir, make_prompt,
                     make_variant_prompt, post_chat, wait_engine_idle)

EV = evidence_dir("t7")
DB = EV / "pacer.db"
PROMPTS = [make_variant_prompt(i) for i in range(16)]   # unique prefixes


def kill_by_port(port: int) -> int:
    out = subprocess.run(["netstat", "-ano"], capture_output=True, text=True)
    for line in out.stdout.splitlines():
        if f":{port}" in line and "LISTENING" in line:
            pid = int(line.split()[-1])
            subprocess.run(["taskkill", "/F", "/PID", str(pid)], check=True)
            return pid
    raise RuntimeError(f"no listener on port {port}")


def main() -> int:
    wait_engine_idle()
    pacer = PacerProc("t7", PACER_DB_PATH=str(DB),
                      PACER_LOG_FILE=str(EV / "pacer1.log")).start()
    threads = []

    def fire(key, idx, prio=None):
        hdrs = {"X-Pacer-Priority": str(prio)} if prio is not None else None
        post_chat(pacer.base, PROMPTS[idx % len(PROMPTS)], max_tokens=256,
                  headers=hdrs, rid=f"t7-{key}")

    for i in range(12):
        t = threading.Thread(target=fire, args=(f"fill{i:02d}", i))
        t.start()
        threads.append(t)
    time.sleep(2.0)                        # fillers in flight
    for i in range(1, 5):
        t = threading.Thread(target=fire, args=(f"q{i}", 12 + i, 20))
        t.start()
        threads.append(t)
    time.sleep(2.0)                        # q1..q4 queued (fillers still running)
    st = httpx.get(pacer.base + "/queue/status", timeout=5).json()
    pre_kill = {"in_flight": st["in_flight"], "queue_depth": st["queue_depth"]}

    killed_pid = kill_by_port(6020)        # hard-kill: no graceful cleanup
    pacer.proc = None
    for t in threads:                      # proxied connections die with pacer
        t.join(timeout=30)

    # 1) fail-open: direct engine request succeeds while pacer is down
    r_direct = post_chat(ENGINE, make_prompt(100), max_tokens=32)

    # 2) restart on the same db: re-queue at original tiers
    pacer2 = PacerProc("t7b", fresh=False, PACER_DB_PATH=str(DB),
                       PACER_LOG_FILE=str(EV / "pacer2.log")).start()
    try:
        st = httpx.get(pacer2.base + "/queue/status", timeout=5).json()
        per_task = {}
        for rid, tier in (("t7-q1", 20), ("t7-q2", 20), ("t7-q3", 20),
                          ("t7-q4", 20)):
            per_task[rid] = httpx.get(pacer2.base + f"/queue/status/{rid}",
                                      timeout=5).json()
        fill0 = httpx.get(pacer2.base + "/queue/status/t7-fill00",
                          timeout=5).json()
        recovered_ok = (st["recovered"] == 4 and all(
            per_task[r]["status"] == "queued" and per_task[r]["tier"] == 20
            for r in per_task))
        orphaned_ok = fill0["status"] in ("orphaned", "failed")
        # cleanup: delete the recovered ghosts so nothing re-executes
        deleted = all(httpx.delete(pacer2.base + f"/queue/t7-q{i}", timeout=5)
                      .json().get("ok") for i in range(1, 5))
        st_after = httpx.get(pacer2.base + "/queue/status", timeout=5).json()
    finally:
        pacer2.stop()

    checks = {
        "pre_kill_12_in_flight": pre_kill["in_flight"] == 12,
        "pre_kill_4_queued": pre_kill["queue_depth"] == 4,
        "direct_while_pacer_down": bool(r_direct["ok"]),
        "recovered_4_at_tier_20": recovered_ok,
        "released_orphaned": orphaned_ok,
        "admin_delete_cleanup": deleted and st_after["recovered"] == 0,
    }
    result = {"checks": checks, "killed_pid": killed_pid,
              "pre_kill": pre_kill,
              "direct_ttft_s": r_direct.get("ttft"),
              "recovered_status": {r: per_task[r]["status"] for r in per_task},
              "fill00_status": fill0["status"],
              "verdict": "PASS" if all(checks.values()) else "FAIL"}
    (EV / "result.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2, default=str))
    print(json.dumps(result, ensure_ascii=False, indent=1, default=str))
    return 0 if result["verdict"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
