"""E122 after-fix timeline: same swallowed-cancellation scenario as the red log.

Runs the in-process app against the mock engine (127.0.0.1:6199), makes the
disconnect watcher un-cancellable (exactly the E122 race), queues a request
behind a blocker, and prints the release -> forward -> first_byte timeline from
Pacer's own log plus the new `pacer_forward_start_delay_ms` histogram.

Run:  cd workspace/pacer && python evidence/e122/repro/e122_fix/repro_after_fix.py
(pre-fix counterpart: pytest_prefix_red.log in this directory)
"""
from __future__ import annotations

import dataclasses
import json
import re
import sys
import threading
import time
from pathlib import Path

PACER_DIR = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(PACER_DIR))
sys.path.insert(0, str(PACER_DIR / "tests"))

import asyncio  # noqa: E402

import httpx  # noqa: E402

import pacer.proxy as px  # noqa: E402
import starlette.requests as sreq  # noqa: E402
from harness import parse_pacer_log, post_chat  # noqa: E402
from mock_engine import MockEngine, reset_state  # noqa: E402
from pacer.config import Config  # noqa: E402

EV = Path(__file__).resolve().parent
PORT = 6195
BASE = f"http://127.0.0.1:{PORT}"
ENGINE = "http://127.0.0.1:6199"


def serve_inprocess(app, port: int, timeout: float = 30.0):
    import uvicorn
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port,
                                           log_level="error"))
    th = threading.Thread(target=lambda: asyncio.run(server.serve()), daemon=True)
    th.start()
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if httpx.get(f"http://127.0.0.1:{port}/healthz", timeout=2).status_code == 200:
                return server, th
        except Exception:  # noqa: BLE001
            pass
        time.sleep(0.2)
    raise TimeoutError("in-process pacer did not start")


def main() -> int:
    mock = MockEngine(port=6199)
    mock.start_and_wait()
    log_path = EV / "after_fix_pacer.log"
    cfg = dataclasses.replace(
        Config.from_env(), port=PORT, engine_base=ENGINE,
        db_path=str(EV / "after_fix.db"), log_file=str(log_path),
        max_in_flight=1, pace_ms=0, kv_poll_seconds=0.3,
        max_queue_wait_seconds=30.0)
    app = px.create_app(cfg)

    swallow = {"release": False}
    orig = sreq.Request.is_disconnected

    async def swallowed_is_disconnected(self):
        while not swallow["release"]:
            try:
                await asyncio.sleep(0.05)
            except asyncio.CancelledError:
                continue
        return True

    sreq.Request.is_disconnected = swallowed_is_disconnected
    server = th = None
    victim = None
    try:
        server, th = serve_inprocess(app, PORT)
        mock.set(delay_ms=1500)
        threading.Thread(
            target=lambda: post_chat(BASE, "占位", max_tokens=4, timeout=60),
            daemon=True).start()
        time.sleep(0.5)
        t0 = time.time()
        victim = post_chat(BASE, "排队", max_tokens=4, timeout=8)
        client_elapsed = time.time() - t0
        metrics_txt = httpx.get(BASE + "/metrics", timeout=5).text
    finally:
        swallow["release"] = True
        time.sleep(0.3)
        if server is not None:
            server.should_exit = True
            th.join(timeout=10)
        sreq.Request.is_disconnected = orig
        mock.stop()
        reset_state()

    events = parse_pacer_log(log_path)
    rid = victim_rid = None
    for e in events:
        if e["event"] == "enqueue" and e.get("tier") == 0:
            rid = e["request_id"]
    # the victim is the request that was *queued* (the blocker expired first)
    releases = [e for e in events if e["event"] == "release"]
    queued = [r for r in releases if r.get("mode") == "paced"]
    victim_rid = queued[0]["request_id"] if queued else None
    timeline = []
    if victim_rid:
        rel = next(r for r in releases if r["request_id"] == victim_rid)
        fb = next((e for e in events if e["event"] == "first_byte"
                   and e["request_id"] == victim_rid), None)
        comp = next((e for e in events if e["event"] == "complete"
                     and e["request_id"] == victim_rid), None)
        timeline.append({"event": "release", "ts": rel["ts"], "mode": rel["mode"],
                         "wait_ms": rel["wait_ms"]})
        if fb:
            timeline.append({"event": "first_byte", "ts": fb["ts"],
                             "dt_ms": round((fb["ts"] - rel["ts"]) * 1000, 1),
                             "ttft_ms": fb["ttft_ms"]})
        if comp:
            timeline.append({"event": "complete", "ts": comp["ts"],
                             "dt_ms": round((comp["ts"] - rel["ts"]) * 1000, 1),
                             "e2e_ms": comp["e2e_ms"]})
    delay = {}
    for m in re.finditer(r"^(pacer_forward_start_delay_ms(?:_count|_sum)?)\s+([0-9.eE+-]+)$",
                         metrics_txt, re.M):
        delay[m.group(1)] = float(m.group(2))
    warns = [e.get("code") for e in events if e["event"] == "warn"]
    out = {
        "scenario": "queued request + un-cancellable disconnect watcher (E122 race)",
        "victim_request_id": victim_rid,
        "victim_ok": bool(victim and victim.get("ok")),
        "client_elapsed_s": round(client_elapsed, 2),
        "timeline": timeline,
        "forward_start_delay_ms": delay,
        "warn_codes": warns,
        "forward_stall_events": sum(1 for e in events if e["event"] == "forward_stall"),
        "verdict": "PASS" if (victim and victim.get("ok")) else "FAIL",
    }
    (EV / "after_fix_result.json").write_text(
        json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return 0 if out["verdict"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
