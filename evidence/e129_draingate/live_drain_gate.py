"""E129 live evidence: cold drain-gate against the mock engine.

Two short live runs (Pacer 6294 + mock engine 6295), production-shaped knobs
with the cold window compressed to 1.5 s:

Phase A (`PACER_DRAIN_MAX_HOLD_SECONDS=30`, the production default)
  1. cold mode engages at a 40% prefix hit rate (cap 16 -> 12);
  2. the engine reports `waiting = 3`  -> `drain_hold=1`, nothing released;
  3. a request is submitted during the hold -> it waits in Pacer's queue;
  4. the engine reports `waiting = 0`  -> the hold ends, the request completes;
  5. the engine hit rate moves 0.40 -> 0.05 -> `/queue/status` follows it live
     (the E128 §6.1 frozen-field check);
  6. no `drain_hold_escape` may appear (holds are seconds, not 30 s).

Phase B (`PACER_DRAIN_MAX_HOLD_SECONDS=1.5`)
  7. the engine keeps reporting `waiting = 2`; a queued request is force-released
     after the max hold with a `drain_hold_escape` event.

Writes live_drain_gate.json + live_drain_gate.pacer.log next to this script.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import httpx

HERE = Path(__file__).resolve().parent
PACER_DIR = HERE.parent.parent
sys.path.insert(0, str(PACER_DIR))
sys.path.insert(0, str(PACER_DIR / "tests"))

from harness import post_chat  # noqa: E402
from mock_engine import MockEngine, reset_state  # noqa: E402

PACER_PORT = 6294
ENGINE_PORT = 6295
BASE = f"http://127.0.0.1:{PACER_PORT}"
ENGINE = f"http://127.0.0.1:{ENGINE_PORT}"
LOG = HERE / "live_drain_gate.pacer.log"
DB = HERE / "live_drain_gate.db"
OUT = HERE / "live_drain_gate.json"


def status() -> dict:
    return httpx.get(BASE + "/queue/status", timeout=5).json()


def metrics_text() -> str:
    return httpx.get(BASE + "/metrics", timeout=5).text


def gauge(text: str, name: str) -> float | None:
    for line in text.splitlines():
        if line.startswith(name + " ") or line.startswith(name + "{"):
            return float(line.rsplit(" ", 1)[1])
    return None


def events() -> list[dict]:
    out = []
    if not LOG.exists():
        return out
    for line in LOG.read_text(encoding="utf-8", errors="replace").splitlines():
        line = line.strip()
        if line.startswith("{"):
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                pass
    return out


def wait_for(pred, timeout=20.0, label=""):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = status()
        except Exception:
            time.sleep(0.1)
            continue
        if pred(last):
            return last
        time.sleep(0.1)
    raise TimeoutError(f"wait_for({label}) timed out; last={last}; "
                       f"events={[e['event'] for e in events()]}")


def snap(rows: list[dict], tag: str) -> dict:
    s = status()
    m = metrics_text()
    row = {
        "tag": tag, "t": round(time.time(), 2),
        "cold_mode": s["cold_mode"],
        "effective_max_in_flight": s["effective_max_in_flight"],
        "prefix_hit_rate": s["prefix_hit_rate"],
        "prefill_tokens_per_sec": s["prefill_tokens_per_sec"],
        "drain_hold": s["drain_hold"],
        "engine_waiting": s["engine_waiting"],
        "engine_running": s["engine_running"],
        "drain": s["drain"],
        "in_flight": s["in_flight"], "queue_depth": s["queue_depth"],
        "gauge_drain_hold": gauge(m, "pacer_drain_hold"),
        "gauge_drain_hold_seconds_total":
            gauge(m, "pacer_drain_hold_seconds_total"),
        "gauge_drain_hold_escapes_total":
            gauge(m, "pacer_drain_hold_escapes_total"),
        "gauge_engine_waiting": gauge(m, "pacer_engine_waiting"),
        "gauge_prefix_hit_rate": gauge(m, "pacer_prefix_hit_rate"),
    }
    rows.append(row)
    return row


def start_pacer(extra: dict) -> subprocess.Popen:
    env = os.environ.copy()
    env.update({
        "PACER_PORT": str(PACER_PORT),
        "PACER_ENGINE_BASE": ENGINE,
        "PACER_KV_POLL_SECONDS": "0.3",
        "PACER_DB_PATH": str(DB),
        "PACER_LOG_FILE": str(LOG),
        "PACER_MAX_IN_FLIGHT": "16",
        "PACER_COLD_MAX_IN_FLIGHT": "12",
        "PACER_COLD_WINDOW_SECONDS": "1.5",
        "PACER_COLD_WINDOWS": "2",
        "PYTHONUTF8": "1",
    })
    env.update(extra)
    proc = subprocess.Popen([sys.executable, "-m", "pacer"], cwd=str(PACER_DIR),
                            env=env,
                            stdout=(HERE / "live_drain_gate.stdout.log").open("wb"),
                            stderr=subprocess.STDOUT)
    for _ in range(300):
        try:
            status()
            return proc
        except Exception:
            time.sleep(0.1)
    raise TimeoutError("pacer never became ready")


def stop_pacer(proc: subprocess.Popen) -> None:
    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()


def main() -> None:
    for p in (LOG, DB):
        if p.exists():
            p.unlink()
    mock = MockEngine(port=ENGINE_PORT).start_and_wait()
    out: dict = {"phase_a": {}, "phase_b": {}}
    try:
        # ---------------- phase A: production 30 s max hold ----------------
        rows: list[dict] = []
        proc = start_pacer({"PACER_DRAIN_MAX_HOLD_SECONDS": "30"})
        try:
            snap(rows, "startup")
            mock.set(delay_ms=400, prefix_queries_step=1000,
                     prefix_hit_ratio=0.40, prompt_tokens_step=8000,
                     engine_waiting=0.0)
            wait_for(lambda s: s["cold_mode"] is True, label="cold_mode_on")
            snap(rows, "cold_on_waiting_0")

            mock.set(engine_waiting=3.0)
            hold = wait_for(lambda s: s["drain_hold"] is True,
                            label="drain_hold_start")
            snap(rows, "drain_hold_waiting_3")

            result: dict = {}

            def call():
                result["r"] = post_chat(BASE, "E129 冷模式排空门控证据",
                                        max_tokens=4)

            th = threading.Thread(target=call, daemon=True)
            th.start()
            wait_for(lambda s: s["queue_depth"] >= 1, timeout=8,
                     label="request_queued")
            time.sleep(1.2)
            snap(rows, "request_queued_while_holding")

            mock.set(engine_waiting=0.0)
            th.join(timeout=25)
            resumed = snap(rows, "resumed_waiting_0")
            assert result.get("r", {}).get("ok"), result

            time.sleep(1.0)
            before = snap(rows, "hit_rate_0.40")
            mock.set(prefix_hit_ratio=0.05, prompt_tokens_step=800)
            time.sleep(3.5)
            after = snap(rows, "hit_rate_0.05")

            out["phase_a"] = {
                "rows": rows,
                "hold": hold, "resumed": resumed,
                "live_before": before, "live_after": after,
                "request": {k: v for k, v in result.get("r", {}).items()
                            if k in ("ok", "status", "ttft", "e2e", "chunks")},
                "drain_events": [e for e in events()
                                 if e["event"].startswith("drain_hold")],
                "cold_events": [e for e in events()
                                if e["event"] in ("cold_mode_on", "cold_mode_off")],
            }
            assert not [e for e in events()
                        if e["event"] == "drain_hold_escape"], \
                "unexpected escape with a 30 s max hold"
        finally:
            stop_pacer(proc)

        # ---------------- phase B: short max hold -> escape ----------------
        for p in (LOG,):
            if p.exists():
                p.unlink()
        rows_b: list[dict] = []
        proc = start_pacer({"PACER_DRAIN_MAX_HOLD_SECONDS": "1.5"})
        try:
            mock.set(delay_ms=400, prefix_queries_step=1000,
                     prefix_hit_ratio=0.40, prompt_tokens_step=8000,
                     engine_waiting=2.0)
            wait_for(lambda s: s["drain_hold"] is True, label="phase_b_hold")
            result_b: dict = {}

            def call_b():
                result_b["r"] = post_chat(BASE, "E129 死锁逃逸证据", max_tokens=4)

            th = threading.Thread(target=call_b, daemon=True)
            th.start()
            wait_for(lambda s: s["queue_depth"] >= 1, timeout=8,
                     label="phase_b_queued")
            snap(rows_b, "phase_b_queued")
            deadline = time.time() + 15
            while time.time() < deadline and not [e for e in events()
                                                  if e["event"] == "drain_hold_escape"]:
                time.sleep(0.1)
            th.join(timeout=20)
            esc_row = snap(rows_b, "phase_b_after_escape")
            esc = [e for e in events() if e["event"] == "drain_hold_escape"]
            assert esc, f"no escape event; events={[e['event'] for e in events()]}"
            out["phase_b"] = {
                "rows": rows_b, "escape_events": esc,
                "after": esc_row,
                "request": {k: v for k, v in result_b.get("r", {}).items()
                            if k in ("ok", "status", "ttft", "e2e", "chunks")},
                "still_holding": esc_row["drain_hold"],
                "escapes_total": esc_row["gauge_drain_hold_escapes_total"],
            }
        finally:
            stop_pacer(proc)

        OUT.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(out, indent=2)[:8000])
    finally:
        mock.stop()
        reset_state()


if __name__ == "__main__":
    main()
