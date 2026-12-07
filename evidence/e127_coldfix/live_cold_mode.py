"""E127/S4 evidence: live cold-mode transition against the mock engine.

Boots the mock engine (port 6299) and a *separate* Pacer subprocess (port 6297,
never the production 6020 instance), drives the engine's prefix-cache counters
from 40% to 85% hit rate, and records the log events, /queue/status and /metrics
gauges of both transitions.

Run:  cd workspace/pacer && python evidence/e127_coldfix/live_cold_mode.py
"""
from __future__ import annotations

import json
import re
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
PACER_DIR = HERE.parents[1]
sys.path.insert(0, str(PACER_DIR))
sys.path.insert(0, str(PACER_DIR / "tests"))

import httpx                       # noqa: E402
from harness import PacerProc, parse_pacer_log, post_chat   # noqa: E402
from mock_engine import MockEngine                          # noqa: E402

OUT = HERE / "live_cold_mode.json"
PORT, ENGINE_PORT = 6297, 6299
BASE = f"http://127.0.0.1:{PORT}"
ENGINE = f"http://127.0.0.1:{ENGINE_PORT}"


def gauges(text):
    want = ("pacer_cold_mode", "pacer_effective_max_in_flight",
            "pacer_prefix_hit_rate", "pacer_prefill_tokens_per_sec",
            'pacer_cold_mode_transitions_total{to="on"}',
            'pacer_cold_mode_transitions_total{to="off"}')
    out = {}
    for line in text.splitlines():
        for name in want:
            if line.startswith(name + " "):
                out[name] = float(line.rsplit(" ", 1)[1])
    return out


def snap(log_path):
    st = httpx.get(BASE + "/queue/status", timeout=5).json()
    txt = httpx.get(BASE + "/metrics", timeout=5).text
    keys = ("cold_mode", "effective_max_in_flight", "max_in_flight",
            "eta_model", "prefix_hit_rate", "prefill_tokens_per_sec",
            "in_flight", "queue_depth")
    return {
        "queue_status": {k: st[k] for k in keys if k in st},
        "config_cold": st.get("config", {}),
        "readyz": {k: v for k, v in httpx.get(BASE + "/readyz", timeout=5)
                   .json().items() if k in ("ok", "cold_mode",
                                            "effective_max_in_flight")},
        "metrics": gauges(txt),
        "cold_events": [
            {k: v for k, v in e.items()
             if k in ("event", "ts", "prefix_hit_rate", "threshold", "recover",
                      "windows", "window_seconds",
                      "configured_max_in_flight",
                      "effective_max_in_flight", "prefill_tokens_per_sec")}
            for e in parse_pacer_log(log_path)
            if e["event"] in ("cold_mode_on", "cold_mode_off",
                              "effective_max_in_flight")],
    }


def wait_event(log_path, name, timeout=20.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        for e in parse_pacer_log(log_path):
            if e["event"] == name:
                return e
        time.sleep(0.2)
    raise TimeoutError(f"{name} not logged")


def main():
    mock = MockEngine(port=ENGINE_PORT).start_and_wait()
    log_path = HERE / "live_cold_mode.pacer.log"
    db_path = HERE / "live_cold_mode.db"
    for p in (log_path, db_path):
        if p.exists():
            p.unlink()
    pacer = PacerProc(
        "e127-live", PACER_PORT=PORT, PACER_ENGINE_BASE=ENGINE,
        PACER_KV_POLL_SECONDS=0.3, PACER_COLD_WINDOW_SECONDS=1.5,
        PACER_COLD_WINDOWS=2, PACER_COLD_HIT_THRESHOLD=0.60,
        PACER_COLD_HIT_RECOVER=0.80, PACER_MAX_IN_FLIGHT=16,
        PACER_COLD_MAX_IN_FLIGHT=12, PACER_PACE_MS=100,
        PACER_DB_PATH=str(db_path), PACER_LOG_FILE=str(log_path)).start()
    out = {"baseline": snap(log_path)}
    try:
        # cold burst: 40% prefix hit rate on every /metrics scrape
        mock.set(delay_ms=200, prefix_queries_step=1000,
                 prefix_hit_ratio=0.40, prompt_tokens_step=8000)
        wait_event(log_path, "cold_mode_on")
        out["cold_on"] = snap(log_path)
        r = post_chat(BASE, "冷模式仍在正常服务", max_tokens=4)
        out["cold_on"]["request_ok"] = bool(r.get("ok"))

        # prefix reuse recovers
        mock.set(prefix_hit_ratio=0.85)
        wait_event(log_path, "cold_mode_off")
        out["cold_off"] = snap(log_path)
        r = post_chat(BASE, "热模式恢复", max_tokens=4)
        out["cold_off"]["request_ok"] = bool(r.get("ok"))
        out["pacer_log_cold_slice"] = [
            line for line in log_path.read_text(encoding="utf-8").splitlines()
            if re.search(r'"event":\s*"(cold_mode_on|cold_mode_off|'
                         r'effective_max_in_flight|startup)"', line)]
        OUT.write_text(json.dumps(out, indent=2, ensure_ascii=False),
                       encoding="utf-8")
    finally:
        try:
            mock.set(prefix_queries_step=0.0)
        except Exception:          # noqa: BLE001 - engine may already be down
            pass
        pacer.stop(force=True)
        mock.stop()
    print(json.dumps({k: out[k] for k in ("cold_on", "cold_off")},
                     indent=2, ensure_ascii=False)[:4000])


main()
