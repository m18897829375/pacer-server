"""E127/S4 evidence: replay the reported position-35 ETA sample (hot vs cold).

Rebuilds the exact scheduler state S4 sampled at t=5.03 s in
`runs/b-moe-20261117/d26_meeting_burst/eta2-samples.jsonl`
(`position=35, eta_seconds=330.8`) and reports what the old hot formula and the
new cold formula say, against the actual wait (52.7 s measured in the same run).

Run:  cd workspace/pacer && python evidence/e127_coldfix/replay_s4_eta.py
"""
from __future__ import annotations

import asyncio
import json
import sys
import time
from pathlib import Path
from types import SimpleNamespace

PACER_DIR = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PACER_DIR))

from pacer.metrics import Metrics            # noqa: E402
from pacer.queueing import Scheduler, Task   # noqa: E402

OUT = Path(__file__).resolve().parent / "eta_replay.json"

# --- S4 measured inputs -----------------------------------------------------
ACTUAL_WAIT_S = 52.7           # "位置 35 时 ETA 330.8 s，实际等待 52.7 s"
REPORTED_ETA_S = 330.8
PREFIX_HIT_RATE = 0.2491       # 24.91% (2,798,000 / 11,234,955)
PREFILL_RATE_MEASURED = 5300.0  # local_compute 7,258,045 tok / 1,368.8 s busy
TPOT_S = 0.3203                # 320.3 ms measured
LIFETIME_S = 18.1              # E2E mean 18.10 s
OUT_TOKENS = 49.0              # 49.0 generation tokens / request
PROMPT_TOKENS = 8736           # ~8.4K lane prompt (8,076.6 + lane overhead)
MAX_TOKENS = 8900              # DSH's max_tokens in the burst (upper bound)


class Log:
    def __init__(self):
        self.events = []

    def log(self, event, **kw):
        self.events.append((event, kw))


def cfg(**kw):
    base = dict(max_in_flight=16, pace_ms=100, aging_seconds=60.0,
                max_wait_seconds=600.0, stall_seconds=60.0,
                forward_stall_seconds=5.0, cold_max_in_flight=12,
                cold_out_tokens_prior=256, cold_hit_threshold=0.60,
                cold_hit_recover=0.80, cold_window_seconds=60.0,
                cold_windows=2, cold_adapt_enabled=True)
    base.update(kw)
    return SimpleNamespace(**base)


def mk(rid):
    return Task(request_id=rid, tier=10, path="/v1/chat/completions",
                body=b"{}", headers={}, max_tokens=MAX_TOKENS,
                est_tokens=PROMPT_TOKENS)


async def build():
    log, metrics = Log(), Metrics()

    async def on_release(task, mode):
        return None

    sched = Scheduler(cfg(), log, metrics, on_release)
    for i in range(16):                    # engine at the cap: 16 cold prefills
        await sched.submit(mk(f"inflight-{i}"))
    for info in sched._inflight.values():  # released 1.7 s ago, nothing finished
        info["release_mono"] -= 1.7
        info["task"].release_mono -= 1.7
    for i in range(35):                    # 35 waiting -> target sits at pos 35
        await sched.submit(mk(f"queued-{i}"))
    return sched, log, sched.get_task("queued-34")


async def main():
    sched, log, target = await build()
    res = {
        "state": {"in_flight": sched.in_flight,
                  "queue_depth": sched.queue_depth(),
                  "position": sched.position(target.request_id),
                  "max_in_flight_configured": sched.configured_max_in_flight,
                  "cold_max_in_flight": sched.cold_max_in_flight},
        "measured": {"actual_wait_s": ACTUAL_WAIT_S,
                     "reported_eta_s": REPORTED_ETA_S,
                     "prefix_hit_rate": PREFIX_HIT_RATE},
    }

    # --- hot: the pre-E127 formula on the very same state -------------------
    hot = sched.eta_seconds(target)
    res["hot"] = {
        "eta_s": hot,
        "eta_model": sched.eta_model,
        "effective_max_in_flight": sched.effective_max_in_flight,
        "abs_error_s": round(abs(hot - ACTUAL_WAIT_S), 2),
        "rel_error": round(abs(hot - ACTUAL_WAIT_S) / ACTUAL_WAIT_S, 4),
        "overestimate_x": round(hot / ACTUAL_WAIT_S, 2),
    }

    # --- cold --------------------------------------------------------------
    sched.apply_cold_state(True, PREFIX_HIT_RATE, 0.0)   # rate not measured yet
    cold = sched.eta_seconds(target)
    res["cold"] = {
        "eta_s": cold,
        "eta_model": sched.eta_model,
        "effective_max_in_flight": sched.effective_max_in_flight,
        "prefill_est_s": round(sched._cold_prefill_est(target), 3),
        "abs_error_s": round(abs(cold - ACTUAL_WAIT_S), 2),
        "rel_error": round(abs(cold - ACTUAL_WAIT_S) / ACTUAL_WAIT_S, 4),
    }

    # --- cold with the measured prefill rate + learned shape ---------------
    sched.apply_cold_state(True, PREFIX_HIT_RATE, PREFILL_RATE_MEASURED)
    sched.ewma_out_tokens = OUT_TOKENS
    sched.ewma_tpot = TPOT_S
    sched.ewma_lifetime = LIFETIME_S
    now = time.monotonic()
    for i, info in enumerate(sched._inflight.values()):
        t = info["task"]
        t.first_byte_mono = now - 2.4
        t.served_tokens = 1 + i          # spread of remaining lifetimes
    cold_ss = sched.eta_seconds(target)
    res["cold_steady_state"] = {
        "eta_s": cold_ss,
        "rel_error": round(abs(cold_ss - ACTUAL_WAIT_S) / ACTUAL_WAIT_S, 4),
        "prefill_tokens_per_sec": PREFILL_RATE_MEASURED,
        "note": "steady-state shape (learned output size/lifetime, computed "
                "prefill rate from local_compute); 52.7 s was measured through "
                "a 34 s launch ramp, so this variant is reported for reference",
    }
    sched.apply_cold_state(True, PREFIX_HIT_RATE, 8200.0)   # arrival-rate variant
    res["cold_steady_state"]["note"] += (
        "; with the plain prompt_tokens_total arrival rate (8200 tok/s) the "
        f"same state gives {sched.eta_seconds(target):.2f}s")

    # --- what the spec'd slot_time-only change would have given ------------
    # Same cold-start state as `cold` above: prefill_est + decode_est, but the
    # hot deep-queue tail left untouched.  Computed by hand from the two terms
    # so the report can show where the remaining error sits.
    sched2, _log2, _m2 = await build()
    sched2.apply_cold_state(True, PREFIX_HIT_RATE, 0.0)
    cold_rem = sorted(sched2._est_remaining_cold(i)
                      for i in sched2._inflight.values())
    pos = sched2.position(sched2.get_task("queued-34").request_id)
    free = max(0, sched2.effective_max_in_flight - sched2.in_flight)
    extra = max(0, pos - free - len(cold_rem))
    spec_tail = cold_rem[-1] + extra * sched2.ewma_lifetime
    res["cold_slot_time_only__hot_tail"] = {
        "eta_s": round(spec_tail, 2),
        "rel_error": round(abs(spec_tail - ACTUAL_WAIT_S) / ACTUAL_WAIT_S, 4),
        "note": "the spec'd change alone (slot_time = prefill_est + decode_est) "
                f"keeps the hot tail term: {extra} x "
                f"{sched2.ewma_lifetime}s = {extra * sched2.ewma_lifetime:.1f}s",
    }

    # --- shallow position must not be inflated by the cold model -----------
    shallow = sched.get_task("queued-4")
    res["shallow_position_5"] = {
        "position": sched.position(shallow.request_id),
        "cold_eta_s": sched.eta_seconds(shallow),
    }
    sched.apply_cold_state(False, 0.97, PREFILL_RATE_MEASURED)
    res["shallow_position_5"]["hot_eta_s"] = sched.eta_seconds(shallow)
    res["transitions"] = [e for e, _ in log.events if "cold" in e
                          or e == "effective_max_in_flight"]

    # --- verdict ----------------------------------------------------------
    res["verdict"] = {
        "hot_within_30pct": res["hot"]["rel_error"] <= 0.30,
        "cold_within_30pct": res["cold"]["rel_error"] <= 0.30,
        "eta_reduced_x": round(hot / cold, 1),
    }
    OUT.write_text(json.dumps(res, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(res, indent=2, ensure_ascii=False))


asyncio.run(main())
