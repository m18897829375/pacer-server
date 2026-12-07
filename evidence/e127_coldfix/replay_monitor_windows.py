"""E127/S4 evidence: cold-prefix window machine trace (deterministic clock).

Feeds `ColdPrefixMonitor` a synthetic engine `/metrics` stream (one scrape every
2 s, 10 s rolling window, 2 windows to switch) and records what the state machine
does, so the report can show the enter/exit timing and the debounce behaviour
without any wall-clock sleeping.

Run:  cd workspace/pacer && python evidence/e127_coldfix/replay_monitor_windows.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path
from types import SimpleNamespace

PACER_DIR = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PACER_DIR))

from pacer.cold import ColdPrefixMonitor   # noqa: E402
from pacer.metrics import Metrics          # noqa: E402

OUT = Path(__file__).resolve().parent / "cold_windows_trace.json"
LBL = '{engine="0",model_name="moe-a3b"}'


class Log:
    def __init__(self):
        self.events = []

    def log(self, event, **kw):
        self.events.append((event, kw))


def text(hits, queries, prompt):
    return (f"vllm:kv_cache_usage_perc{LBL} 0.3\n"
            f"vllm:prefix_cache_hits_total{LBL} {hits}\n"
            f"vllm:prefix_cache_queries_total{LBL} {queries}\n"
            f"vllm:prompt_tokens_total{LBL} {prompt}\n")


def cfg(**kw):
    base = dict(max_in_flight=16, cold_adapt_enabled=True,
                cold_hit_threshold=0.60, cold_hit_recover=0.80,
                cold_max_in_flight=12, cold_window_seconds=10.0,
                cold_windows=2)
    base.update(kw)
    return SimpleNamespace(**base)


def run_schedule(ratios_per_window, poll=2.0):
    """Feed `ratios_per_window` in order; return the full per-poll trace."""
    log, metrics = Log(), Metrics()
    changes = []
    cur = {"t": 0.0}
    monitor = ColdPrefixMonitor(
        cfg(), log, metrics,
        on_change=lambda cold, hr, pr, cm: changes.append(
            {"t_s": cur["t"], "cold": cold,
             "hit_rate": round(hr, 4),
             "effective_max_in_flight": monitor.effective_max_in_flight}))
    trace = []
    t = 0.0
    hits = queries = prompt = 0.0
    for win_i, ratio in enumerate(ratios_per_window):
        for _ in range(int(round(10.0 / poll))):
            t += poll
            cur["t"] = round(t, 1)
            queries += 1000.0
            hits += 1000.0 * ratio
            prompt += 8000.0
            monitor.observe(text(hits, queries, prompt), now=t)
            trace.append({"t_s": round(t, 1), "window": win_i,
                          "feed_hit_ratio": ratio,
                          "window_hit_rate": round(monitor.hit_rate, 4),
                          "cold_mode": monitor.cold,
                          "effective_max_in_flight":
                              monitor.effective_max_in_flight})
    return {
        "polls": trace,
        "transitions": changes,
        "events": [{"event": e, **{k: v for k, v in kw.items()
                                   if k in ("prefix_hit_rate", "threshold",
                                            "recover", "windows",
                                            "window_seconds",
                                            "effective_max_in_flight")}}
                   for e, kw in log.events],
    }


def main():
    out = {}

    # 1) 6 windows at 40% then 6 windows at 85%: enter, then recover
    enter_exit = run_schedule([0.40] * 6 + [0.85] * 8)
    out["enter_and_recover"] = {
        "schedule": ["0.40 x 6 windows", "0.85 x 8 windows"],
        "transitions": enter_exit["transitions"],
        "events": enter_exit["events"],
    }

    # 2) jitter around / inside the hysteresis band must not flap
    jitter = run_schedule([0.40, 0.70] * 8)
    out["jitter_below_then_band"] = {
        "schedule": ["0.40 / 0.70 alternating, 16 windows"],
        "transitions": jitter["transitions"],
        "events": jitter["events"],
        "final_state": jitter["polls"][-1],
    }
    jitter2 = run_schedule([0.55, 0.65] * 8)
    out["jitter_across_threshold"] = {
        "schedule": ["0.55 / 0.65 alternating, 16 windows"],
        "transitions": jitter2["transitions"],
        "events": jitter2["events"],
        "final_state": jitter2["polls"][-1],
    }

    # 3) exit needs 2 clean windows: 40% x6 then 85% -> how many windows to off
    out["exit_window_count"] = {
        "note": "after the mode is on, the first 85% window is still mixed "
                "(the 10 s window straddles the boundary), so recovery takes "
                "3 feed windows; the state machine itself needs 2 consecutive "
                "windows above PACER_COLD_HIT_RECOVER",
        "transitions": [t for t in enter_exit["transitions"]],
    }
    OUT.write_text(json.dumps(out, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps({k: v for k, v in out.items()
                      if k.endswith(("recover", "band", "threshold",
                                     "count"))}, indent=2, ensure_ascii=False))


main()
