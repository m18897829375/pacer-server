"""Unit tests for Pacer's six duties against a deterministic mock engine.

Run:  cd workspace/pacer && python -m pytest tests/test_unit.py -x -q
Each test boots its own pacer subprocess (port 6198) against the mock engine
(port 6199); the real GPU engine is never touched.
"""
from __future__ import annotations

import asyncio
import dataclasses
import sys
import threading
import time
from pathlib import Path

import httpx
import pytest

from harness import PacerProc, parse_pacer_log, post_chat
from mock_engine import MockEngine, reset_state

PACER_DIR = Path(__file__).resolve().parent.parent
if str(PACER_DIR) not in sys.path:       # in-process app tests import pacer.*
    sys.path.insert(0, str(PACER_DIR))

PACER_PORT = 6198
BASE = f"http://127.0.0.1:{PACER_PORT}"
ENGINE = "http://127.0.0.1:6199"

mock = MockEngine(port=6199)


def setup_module():
    mock.start_and_wait()


def teardown_module():
    mock.stop()


@pytest.fixture()
def pacer(tmp_path):
    """Factory: start a pacer with env overrides; always stop afterwards."""
    procs = []

    def make(**env):
        env.setdefault("PACER_PORT", PACER_PORT)
        env.setdefault("PACER_ENGINE_BASE", ENGINE)
        env.setdefault("PACER_KV_POLL_SECONDS", 0.5)
        env.setdefault("PACER_DB_PATH", str(tmp_path / "pacer.db"))
        env.setdefault("PACER_LOG_FILE", str(tmp_path / "pacer.log"))
        p = PacerProc(f"unit-{time.time_ns()}", **env).start()
        procs.append(p)
        return p

    yield make
    for p in procs:
        p.stop(force=True)
    reset_state()


def fire(n, **kw):
    """Fire n concurrent chat requests in threads; collect results."""
    results = [None] * n

    def one(i):
        results[i] = post_chat(BASE, **kw)

    ts = [threading.Thread(target=one, args=(i,)) for i in range(n)]
    for t in ts:
        t.start()
    for t in ts:
        t.join(timeout=60)
    return results


def test_r6_length_routing_and_r5_header_injection(pacer):
    pacer(PACER_MAX_IN_FLIGHT=4, PACER_PACE_MS=50)
    reset_state()
    small = post_chat(BASE, "你好" * 30, max_tokens=8)          # ~60 chars -> t0
    doc = post_chat(BASE, "档" * 6000, max_tokens=8)            # 3750 tok -> t10
    back = post_chat(BASE, "批" * 40000, max_tokens=8)          # 25K tok -> t20
    over = post_chat(BASE, "短", max_tokens=8,
                     headers={"X-Pacer-Priority": "20"})        # explicit -> t20
    for r in (small, doc, back, over):
        assert r["ok"], r
    prios = [p["prio"] for p in mock.get()["priorities"]]
    assert prios[:4] == ["0", "10", "20", "20"], prios


def test_m1_client_priority_header_cannot_spoof(pacer):
    """P0/M1 regression: client-supplied x-vllm-priority must never reach the
    engine (STRIP + case-insensitive overwrite), including duplicate headers."""
    pacer(PACER_MAX_IN_FLIGHT=2, PACER_PACE_MS=50)
    reset_state()
    body = {"model": "mock", "messages": [{"role": "user", "content": "hi"}],
            "max_tokens": 4, "stream": True,
            "stream_options": {"include_usage": True}}
    variants = [
        [("x-vllm-priority", "20")],                              # lowercase
        [("X-Vllm-Priority", "20")],                              # canonical case
        [("X-Vllm-Priority", "99")],                              # bogus value
        [("x-vllm-priority", "20"), ("X-Vllm-Priority", "99")],   # duplicate
    ]
    with httpx.Client(trust_env=False, timeout=30) as c:
        for hdrs in variants:
            r = c.post(BASE + "/v1/chat/completions", json=body, headers=hdrs)
            assert r.status_code == 200, (hdrs, r.status_code, r.text[:200])
    seen = mock.get()["priority_headers"]
    assert len(seen) == len(variants), seen
    for got in seen:
        assert got == ["0"], got          # short prompt -> tier 0, one header
    # the legitimate explicit-tier header still works (R5/R6 behaviour)
    post_chat(BASE, "hi", max_tokens=4, headers={"X-Pacer-Priority": "20"})
    assert mock.get()["priorities"][-1]["prio"] == "20"


def test_r1_concurrency_cap_and_r2_pacing(pacer, tmp_path):
    pacer(PACER_MAX_IN_FLIGHT=3, PACER_PACE_MS=300)
    mock.set(delay_ms=1200)
    results = fire(8, content="并发测试", max_tokens=6)
    assert all(r and r["ok"] for r in results), results
    assert mock.get()["peak"] <= 3, mock.get()
    events = parse_pacer_log(tmp_path / "pacer.log")
    releases = [e for e in events if e["event"] == "release"]
    assert len(releases) == 8
    assert [r["mode"] for r in releases[:3]] == ["immediate"] * 3
    paced = [r for r in releases if r["mode"] == "paced"]
    assert len(paced) >= 4
    gaps = [b["ts"] - a["ts"] for a, b in zip(releases, releases[1:])
            if b["mode"] == "paced"]
    assert all(g >= 0.28 for g in gaps), gaps


def test_r3_aging_promotion_and_fifo(pacer, tmp_path):
    log_path = tmp_path / "pacer.log"
    pacer(PACER_MAX_IN_FLIGHT=1, PACER_PACE_MS=100, PACER_AGING_SECONDS=0.5)
    mock.set(delay_ms=4000)   # long enough for two 1s-sweep promotions to land
    done = {}

    def call(rid, content, prio=None):
        hdrs = {"X-Pacer-Priority": prio} if prio else None
        done[rid] = post_chat(BASE, content, max_tokens=4, headers=hdrs, rid=rid)

    t_block = threading.Thread(target=call, args=("blocker", "占位"))
    t_block.start()
    time.sleep(0.4)                      # blocker is in flight
    t_low = threading.Thread(target=call, args=("low", "低优先级", "20"))
    t_low.start()
    # wait until 'low' is actually enqueued before firing 'hi' (deterministic order)
    deadline = time.time() + 10
    while time.time() < deadline:
        if any(e["event"] == "enqueue" and e["request_id"] == "low"
               for e in parse_pacer_log(log_path)):
            break
        time.sleep(0.1)
    else:
        pytest.fail("low task never enqueued")
    done["hi"] = post_chat(BASE, "高优先级", max_tokens=4, rid="hi")
    t_block.join(timeout=30)
    t_low.join(timeout=30)
    assert done["low"]["ok"] and done["hi"]["ok"]
    events = parse_pacer_log(log_path)
    promos = [(e["from_tier"], e["to_tier"]) for e in events
              if e["event"] == "aging_promotion"]
    assert promos == [(20, 10), (10, 0)], promos
    releases = [e["request_id"] for e in events if e["event"] == "release"]
    # after aging to tier 0, the (older) p20 task must release before p0 'hi'
    assert releases.index("low") < releases.index("hi"), releases


def test_r3_starvation_warning(pacer, tmp_path):
    pacer(PACER_MAX_IN_FLIGHT=1, PACER_PACE_MS=100, PACER_MAX_WAIT_SECONDS=0.5)
    mock.set(delay_ms=3000)
    threading.Thread(
        target=lambda: post_chat(BASE, "占位", max_tokens=6)).start()
    time.sleep(0.4)
    threading.Thread(
        target=lambda: post_chat(BASE, "等待", max_tokens=4,
                                 headers={"X-Pacer-Priority": "20"})).start()
    deadline = time.time() + 8
    while time.time() < deadline:
        events = parse_pacer_log(tmp_path / "pacer.log")
        if any(e["event"] == "starvation_warning" for e in events):
            return
        time.sleep(0.5)
    pytest.fail("no starvation_warning logged")


def test_r4_kv_gate_hysteresis(pacer, tmp_path):
    pacer(PACER_MAX_IN_FLIGHT=2, PACER_PACE_MS=100,
          PACER_KV_HIGH=0.8, PACER_KV_LOW=0.7)
    mock.set(kv=0.9)
    deadline = time.time() + 6
    while time.time() < deadline:
        if any(e["event"] == "gate_close"
               for e in parse_pacer_log(tmp_path / "pacer.log")):
            break
        time.sleep(0.3)
    else:
        pytest.fail("gate did not close at kv=0.9")
    # while closed, a new request must queue, not release
    result = {}
    t = threading.Thread(target=lambda: result.update(
        r=post_chat(BASE, "闸门测试", max_tokens=4)))
    t.start()
    time.sleep(1.5)
    assert t.is_alive(), "request released while gate closed"
    mock.set(kv=0.5)                     # below kv_low -> reopen
    t.join(timeout=15)
    assert result["r"]["ok"], result
    events = parse_pacer_log(tmp_path / "pacer.log")
    assert any(e["event"] == "gate_open" for e in events)


def test_r4_degraded_when_metrics_unreachable(pacer, tmp_path):
    pacer(PACER_MAX_IN_FLIGHT=2, PACER_PACE_MS=100)
    mock.set(metrics_ok=False)
    deadline = time.time() + 6
    while time.time() < deadline:
        if any(e["event"] == "gate_degraded"
               for e in parse_pacer_log(tmp_path / "pacer.log")):
            break
        time.sleep(0.3)
    else:
        pytest.fail("no gate_degraded warning")
    r = post_chat(BASE, "降级模式仍放行", max_tokens=4)
    assert r["ok"], r                    # service not blocked
    mock.set(metrics_ok=True)


def test_idempotency_duplicate_request_id(pacer):
    pacer(PACER_MAX_IN_FLIGHT=2, PACER_PACE_MS=100)
    mock.set(delay_ms=1500)
    first = {}
    t = threading.Thread(target=lambda: first.update(
        r=post_chat(BASE, "幂等", max_tokens=4, rid="dup-1")))
    t.start()
    time.sleep(0.5)                      # first is in flight
    r2 = post_chat(BASE, "幂等", max_tokens=4, rid="dup-1")
    assert r2.get("status") == 409, r2
    t.join(timeout=15)
    assert first["r"]["ok"]
    r3 = post_chat(BASE, "幂等", max_tokens=4, rid="dup-1")
    assert r3.get("status") == 409, r3   # completed: still rejected


def test_m2_terminal_idempotency_keys_are_retryable(pacer, tmp_path):
    """P1/M2: `failed`/`cancelled` must not poison an idempotency key forever.

    Before the fix every terminal row returned 409, so one engine hiccup made a
    stable X-Request-Id permanently unusable (the client could only abandon
    idempotency).  `completed` remains a real duplicate -> 409.
    """
    pacer(PACER_MAX_IN_FLIGHT=2, PACER_PACE_MS=50,
          PACER_MAX_QUEUE_WAIT_SECONDS=2,
          PACER_KV_POLL_SECONDS=0.3)
    rid = "m2-retry-1"

    # --- failed -> retry with the same key -------------------------------
    mock.set(status_code=502)
    r1 = post_chat(BASE, "失败重试", max_tokens=4, rid=rid)
    assert r1["ok"] is False and r1["status"] == 502, r1
    st1 = httpx.get(BASE + f"/queue/status/{rid}", timeout=5).json()
    assert st1["status"] == "failed", st1
    assert st1["attempt"] == 1, st1

    mock.set(status_code=200)
    r2 = post_chat(BASE, "失败重试", max_tokens=4, rid=rid)
    assert r2["ok"] is True, r2
    st2 = httpx.get(BASE + f"/queue/status/{rid}", timeout=5).json()
    assert st2["status"] == "completed", st2
    assert st2["attempt"] == 2, st2          # attempt is persisted and exposed

    # completed is the only real duplicate: still 409 (idempotency preserved)
    r3 = post_chat(BASE, "失败重试", max_tokens=4, rid=rid)
    assert r3.get("status") == 409, r3

    # --- cancelled (queue_timeout) -> retry with the same key ------------
    rid2 = "m2-retry-2"
    mock.set(kv=0.9)                          # gate closes -> the request queues
    deadline = time.time() + 8
    while time.time() < deadline:
        if any(e["event"] == "gate_close"
               for e in parse_pacer_log(tmp_path / "pacer.log")):
            break
        time.sleep(0.2)
    else:
        pytest.fail("gate never closed")
    r4 = post_chat(BASE, "排队超时", max_tokens=4, rid=rid2)
    assert r4.get("status") == 503 and r4.get("ok") is False, r4
    st4 = httpx.get(BASE + f"/queue/status/{rid2}", timeout=5).json()
    assert st4["status"] == "cancelled", st4      # cancellation != failure
    assert st4["cancel_reason"] == "queue_timeout", st4

    mock.set(kv=0.0)                          # gate reopens
    time.sleep(1.0)
    r5 = post_chat(BASE, "排队超时", max_tokens=4, rid=rid2, timeout=60)
    assert r5["ok"] is True, r5
    st5 = httpx.get(BASE + f"/queue/status/{rid2}", timeout=5).json()
    assert (st5["status"], st5["attempt"]) == ("completed", 2), st5


def test_m2_terminal_rows_expire_after_ttl(pacer, tmp_path):
    """P1/M2: PACER_TERMINAL_TTL_SECONDS reclaims terminal rows (and the
    matching idempotency slot) instead of keeping pacer.db forever."""
    pacer(PACER_MAX_IN_FLIGHT=2, PACER_PACE_MS=50, PACER_TERMINAL_TTL_SECONDS=1)
    rid = "m2-ttl-1"
    r = post_chat(BASE, "TTL", max_tokens=4, rid=rid)
    assert r["ok"], r
    assert httpx.get(BASE + f"/queue/status/{rid}", timeout=5).status_code == 200
    deadline = time.time() + 15
    while time.time() < deadline:
        if httpx.get(BASE + f"/queue/status/{rid}", timeout=5).status_code == 404:
            break
        time.sleep(0.5)
    else:
        pytest.fail("terminal row was not purged by PACER_TERMINAL_TTL_SECONDS")
    # the id is free again: a fresh submit starts at attempt 1
    r2 = post_chat(BASE, "TTL", max_tokens=4, rid=rid)
    assert r2["ok"] is True, r2
    st = httpx.get(BASE + f"/queue/status/{rid}", timeout=5).json()
    assert st["attempt"] == 1, st


def test_m2_purge_terminal_only_touches_terminal_rows(tmp_path):
    """Store-level: live rows (queued/released) are never purged."""
    import asyncio
    import time as _time

    from pacer.queueing import Task as QTask
    from pacer.store import Store

    def mk(rid):
        return QTask(request_id=rid, tier=0, path="/v1/chat/completions",
                     body=b"{}", headers={}, max_tokens=4)

    async def scenario():
        st = Store(str(tmp_path / "ttl.db"))
        await st.open()
        try:
            for rid in ("c-old", "f-old", "x-old", "orphan-now", "c-new",
                        "keep-queued"):
                await st.insert(mk(rid), "{}")
            old = _time.time() - 100.0
            await st.mark_completed("c-old", old)
            await st.mark_failed("f-old", "engine_502", ts=old)
            await st.mark_cancelled("x-old", "queue_timeout", ts=old)
            await st.mark_released("orphan-now", old)     # released -> orphaned
            assert await st.orphan_released() == 1
            # a live released row must never be touched by the TTL sweep
            await st.insert(mk("keep-released"), "{}")
            await st.mark_released("keep-released", _time.time())
            orphan = await st.get("orphan-now")
            assert orphan["status"] == "orphaned"
            assert orphan["done_ts"], "orphaned rows need a done_ts (M2 TTL)"
            await st.mark_completed("c-new", _time.time())

            assert await st.purge_terminal(10.0) == 3      # c-old / f-old / x-old
            for rid, status in (("orphan-now", "orphaned"), ("c-new", "completed"),
                                ("keep-queued", None), ("keep-released", "released")):
                row = await st.get(rid)
                assert row is not None, f"{rid} purged too early"
                if status:
                    assert row["status"] == status, row

            # ttl=0 expires everything terminal, including the orphan
            # (sleep: Windows' time.time() is tick-quantized, ~15.6 ms)
            await asyncio.sleep(0.05)
            assert await st.purge_terminal(0.0) == 2
            for rid in ("orphan-now", "c-new"):
                assert await st.get(rid) is None, f"{rid} not purged"
            assert (await st.get("keep-queued"))["status"] == "queued"
            assert (await st.get("keep-released"))["status"] == "released"
        finally:
            await st.close()

    asyncio.run(scenario())


def test_stream_finalize_on_proactive_client_close(pacer, tmp_path):
    """Regression (found via T9): Node/undici closes the connection right after
    [DONE]; Starlette then cancels the response task group. The stream's
    finalize (in-flight decrement) must still run, or slots leak forever."""
    import socket
    pacer(PACER_MAX_IN_FLIGHT=2, PACER_PACE_MS=100)
    body = (b'{"model":"mock","messages":[{"role":"user","content":"hi"}],'
            b'"max_tokens":4,"stream":true}')
    s = socket.create_connection(("127.0.0.1", PACER_PORT), timeout=10)
    s.sendall(b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\n"
              b"Content-Type: application/json\r\nContent-Length: "
              + str(len(body)).encode() + b"\r\nConnection: close\r\n\r\n" + body)
    buf = b""
    s.settimeout(10)
    while b"[DONE]" not in buf:                 # close the moment [DONE] lands
        chunk = s.recv(4096)
        assert chunk, "server closed before [DONE]"
        buf += chunk
    s.close()                                    # proactive close, like undici
    deadline = time.time() + 10
    while time.time() < deadline:
        st = httpx.get(BASE + "/queue/status", timeout=5).json()
        events = parse_pacer_log(tmp_path / "pacer.log")
        if st["in_flight"] == 0 and any(e["event"] == "complete" for e in events):
            return
        time.sleep(0.5)
    pytest.fail("in_flight leaked after proactive client close")


def test_r8_recovery_requeue_and_orphan(pacer, tmp_path):
    db = tmp_path / "pacer.db"
    log = tmp_path / "pacer.log"
    pacer(PACER_MAX_IN_FLIGHT=1, PACER_PACE_MS=100, PACER_DB_PATH=str(db),
          PACER_LOG_FILE=str(log))
    mock.set(delay_ms=8000)
    threading.Thread(target=lambda: post_chat(
        BASE, "占位", max_tokens=6, rid="rec-block")).start()
    time.sleep(0.6)                      # blocker in flight
    for rid, prio in (("rec-q20", "20"), ("rec-q10", "10")):
        threading.Thread(target=lambda r=rid, p=prio: post_chat(
            BASE, "排队", max_tokens=4, rid=r,
            headers={"X-Pacer-Priority": p})).start()
    time.sleep(1.0)                      # both queued
    # hard-kill pacer (no cleanup), then restart on the same db
    import subprocess
    out = subprocess.run(["netstat", "-ano"], capture_output=True, text=True)
    pid = None
    for line in out.stdout.splitlines():
        if f":{PACER_PORT}" in line and "LISTENING" in line:
            pid = int(line.split()[-1])
            break
    assert pid, "pacer pid not found"
    subprocess.run(["taskkill", "/F", "/PID", str(pid)], check=True)
    time.sleep(1.0)
    # restart on same db/log
    p2 = PacerProc(f"unit-rec-{time.time_ns()}", fresh=False,
                   PACER_PORT=PACER_PORT, PACER_ENGINE_BASE=ENGINE,
                   PACER_KV_POLL_SECONDS=0.5, PACER_MAX_IN_FLIGHT=1,
                   PACER_PACE_MS=100, PACER_DB_PATH=str(db),
                   PACER_LOG_FILE=str(tmp_path / "pacer2.log")).start()
    try:
        st = httpx.get(BASE + "/queue/status", timeout=5).json()
        assert st["recovered"] == 2, st
        r20 = httpx.get(BASE + "/queue/status/rec-q20", timeout=5).json()
        r10 = httpx.get(BASE + "/queue/status/rec-q10", timeout=5).json()
        assert (r20["status"], r20["tier"]) == ("queued", 20), r20
        assert (r10["status"], r10["tier"]) == ("queued", 10), r10
        blk = httpx.get(BASE + "/queue/status/rec-block", timeout=5).json()
        assert blk["status"] == "orphaned", blk      # released -> never re-run
        # recovered tasks do not auto-execute; admin delete cleans them up
        assert httpx.delete(BASE + "/queue/rec-q20", timeout=5).json()["ok"]
        assert httpx.delete(BASE + "/queue/rec-q10", timeout=5).json()["ok"]
        st2 = httpx.get(BASE + "/queue/status", timeout=5).json()
        assert st2["recovered"] == 0 and st2["queue_depth"] == 0, st2
    finally:
        p2.stop(force=True)
        mock.set(delay_ms=800)


# =====================================================================
# E122 regression: "release 后转发延迟" (released but never forwarded)
#
# Measured on the real DSH workload: 2/377 requests per round were released
# (DB release_ts written, `released` event logged) but forward() only ran
# 179–180 s later — exactly the client's own 180 s idle timeout, because the
# wake-up was the client disconnect.  `wait_and_forward()`'s cleanup
#     finally: await asyncio.gather(waiter, disconnect, return_exceptions=True)
# waited for `watch_disconnect()`, whose cancellation had been swallowed by
# the anyio CancelScope inside Starlette's `Request.is_disconnected()`.
# =====================================================================
E122_PORT = 6196
E122_BASE = f"http://127.0.0.1:{E122_PORT}"


def _serve_inprocess(app, port: int, timeout: float = 30.0):
    """Boot the FastAPI app in a daemon thread (same pattern as T12-B3)."""
    import uvicorn
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port,
                                           log_level="error"))
    th = threading.Thread(target=lambda: asyncio.run(server.serve()), daemon=True)
    th.start()
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if httpx.get(f"http://127.0.0.1:{port}/healthz",
                         timeout=2).status_code == 200:
                return server, th
        except Exception:  # noqa: BLE001 - not up yet
            pass
        time.sleep(0.2)
    raise TimeoutError("in-process pacer did not start")


def test_e122_swallowed_disconnect_cancel_does_not_block_forward(tmp_path):
    """E122 repro (pre-fix: RED / post-fix: GREEN).

    A queued request owns a `watch_disconnect()` watcher.  The release fires
    while the watcher is parked inside `Request.is_disconnected()`, whose
    `anyio.CancelScope` absorbs the cancellation (verified deterministically
    on starlette 0.41.3 / anyio 4.8.0: `task.cancel()` inside that window
    leaves the watcher alive).  Pre-fix the `finally` gather therefore never
    returned: the request sat in-flight, the engine stayed idle, and the
    client only got free when *it* timed out (E122: 179–180 s).

    Post-fix the supervisor's cleanup is bounded (and detaches a watcher that
    ignored its cancellation), so the request is forwarded and completes.
    """
    import pacer.proxy as px
    import starlette.requests as sreq
    from pacer.config import Config

    cfg = dataclasses.replace(
        Config.from_env(), port=E122_PORT, engine_base=ENGINE,
        db_path=str(tmp_path / "e122.db"), log_file=str(tmp_path / "e122.log"),
        max_in_flight=1, pace_ms=0, kv_poll_seconds=0.3,
        max_queue_wait_seconds=30.0)
    log_path = tmp_path / "e122.log"
    app = px.create_app(cfg)

    # Exact outcome of the E122 race: the watcher's cancellation is absorbed.
    swallow = {"release": False}
    orig_is_disconnected = sreq.Request.is_disconnected

    async def swallowed_is_disconnected(self):
        while not swallow["release"]:
            try:
                await asyncio.sleep(0.05)
            except asyncio.CancelledError:
                continue                  # swallowed, like anyio's CancelScope
        return True

    sreq.Request.is_disconnected = swallowed_is_disconnected
    server = th = None
    try:
        server, th = _serve_inprocess(app, E122_PORT)
        mock.set(delay_ms=1500)
        threading.Thread(
            target=lambda: post_chat(E122_BASE, "占位", max_tokens=4, timeout=60),
            daemon=True).start()
        time.sleep(0.5)                   # blocker owns the only slot
        t0 = time.time()
        victim = post_chat(E122_BASE, "排队", max_tokens=4, timeout=8)
        elapsed = time.time() - t0
        assert victim["ok"], (
            "released request was never forwarded — the cancelled disconnect "
            f"watcher blocked the forward path (E122 defect): {victim}")
        assert elapsed < 7.0, elapsed
        events = parse_pacer_log(log_path)
        # the swallowed cancel is now reported instead of silently hanging
        assert any(e["event"] == "warn"
                   and e.get("code") == "supervisor_detached" for e in events), \
            [e for e in events if e["event"] == "warn"]
        # a healthy forward must not trip the 5 s watchdog
        assert not any(e["event"] == "forward_stall" for e in events), \
            [e for e in events if e["event"] == "forward_stall"]
        metrics_txt = httpx.get(E122_BASE + "/metrics", timeout=5).text
        assert "pacer_forward_start_delay_ms_count" in metrics_txt, \
            metrics_txt[-800:]
        st = httpx.get(E122_BASE + "/queue/status", timeout=5).json()
        assert st["in_flight"] == 0, st
    finally:
        swallow["release"] = True         # unblock any watcher still parked
        time.sleep(0.3)
        if server is not None:
            server.should_exit = True
            th.join(timeout=10)
        sreq.Request.is_disconnected = orig_is_disconnected
        mock.set(delay_ms=200)
        reset_state()


def test_e122_release_and_disconnect_in_the_same_instant_forwards(tmp_path):
    """release 与断连同刻：release 必须赢，且监督收尾不得拖延转发 (<0.5 s)."""
    import pacer.proxy as px
    import starlette.requests as sreq
    from pacer.queueing import Task

    task = Task(request_id="e122-race", tier=0, path="/v1/chat/completions",
                body=b"{}", headers={}, max_tokens=8)

    class RaceReceive:
        """The ASGI receive yields http.disconnect the moment release fires."""
        async def __call__(self):
            await task.released.wait()
            return {"type": "http.disconnect"}

    scope = {"type": "http", "method": "POST", "path": "/v1/chat/completions",
             "headers": [], "query_string": b"", "http_version": "1.1",
             "scheme": "http", "server": ("127.0.0.1", 80),
             "client": ("127.0.0.1", 12345), "root_path": ""}
    request = sreq.Request(scope, RaceReceive())

    async def scenario():
        t0 = time.monotonic()
        sup = asyncio.create_task(
            px.supervise_release_or_disconnect(request, task, 5.0))
        await asyncio.sleep(0.05)         # watcher parks in is_disconnected()
        task.released.set()               # release at the same instant
        outcome = await asyncio.wait_for(sup, 2.0)
        elapsed = time.monotonic() - t0
        assert "release" in outcome, outcome
        assert elapsed < 0.5, f"supervision delayed the forward path: {elapsed:.3f}s"

    asyncio.run(scenario())


def test_e122_forward_watchdog_reclaims_a_stalled_slot():
    """E122 defence layer: released but never forwarded -> forward_stall + reclaim."""
    from types import SimpleNamespace

    from pacer.metrics import Metrics
    from pacer.queueing import Scheduler, Task

    class _Log:
        def __init__(self):
            self.events = []

        def log(self, event, **kw):
            self.events.append((event, kw))

    async def scenario():
        log, metrics = _Log(), Metrics()
        cfg = SimpleNamespace(max_in_flight=2, pace_ms=0, aging_seconds=60.0,
                              max_wait_seconds=600.0, stall_seconds=60.0,
                              forward_stall_seconds=0.2)
        reclaimed = []

        async def on_release(task, mode):
            return None

        async def on_forward_stall(task, delay):
            reclaimed.append((task.request_id, delay))
            await sched.complete(task, ok=False, stats=None)

        sched = Scheduler(cfg, log, metrics, on_release, on_forward_stall)

        def mk(rid):
            return Task(request_id=rid, tier=0, path="/v1/chat/completions",
                        body=b"{}", headers={}, max_tokens=8)

        stuck = mk("stuck")
        await sched.submit(stuck)         # released, forward() never entered
        healthy = mk("healthy")
        await sched.submit(healthy)
        healthy.forward_start_mono = time.monotonic()   # forwarded in time
        assert sched.in_flight == 2

        wd = asyncio.create_task(sched.forward_watchdog_loop())
        try:
            await asyncio.sleep(0.9)
            assert [r[0] for r in reclaimed] == ["stuck"], reclaimed
            assert not sched.is_inflight("stuck"), "stalled slot not reclaimed"
            assert sched.is_inflight("healthy"), "healthy forward was reclaimed"
            assert sched.in_flight == 1, sched.in_flight
            text = metrics.render()
            assert 'pacer_forward_stalls_total{stage="watchdog"} 1.0' in text, text
            assert "pacer_forward_start_delay_ms_count 1" in text, text
            # ms-sized buckets, not the default seconds set
            assert 'pacer_forward_start_delay_ms_bucket{le="120000.0"} 1' in text, text
            assert any(e == "forward_stall" for e, _ in log.events), log.events
            # one report per stalled task, never a re-report loop
            await sched._check_forward_stalls()
            assert len(reclaimed) == 1, reclaimed
        finally:
            sched.stop()
            wd.cancel()
            await asyncio.gather(wd, return_exceptions=True)

    asyncio.run(scenario())
