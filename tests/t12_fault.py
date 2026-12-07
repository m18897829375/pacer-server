"""T12 regression tests: fault semantics (P0 B3 / M3 / M5 / M6 / M9 / M12).

Everything runs against the deterministic mock engine and a private Pacer
subprocess (ports 6248/6249); one test boots the FastAPI app in-process so it
can inject a failing SQLite write (B3).  The real GPU engine is never touched.

Run:  cd workspace/pacer && python -m pytest tests/t12_fault.py -q
"""
from __future__ import annotations

import asyncio
import dataclasses
import json
import socket
import sqlite3
import sys
import threading
import time
from pathlib import Path

import httpx
import pytest

PACER_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PACER_DIR))
sys.path.insert(0, str(PACER_DIR / "tests"))

from harness import PacerProc, parse_pacer_log  # noqa: E402
from mock_engine import MockEngine, reset_state  # noqa: E402

PORT = 6248
BASE = f"http://127.0.0.1:{PORT}"
ENGINE = "http://127.0.0.1:6249"
mock = MockEngine(port=6249)


def setup_module():
    mock.start_and_wait()


def teardown_module():
    mock.stop()


@pytest.fixture()
def pacer(tmp_path):
    procs = []

    def make(**env):
        env.setdefault("PACER_PORT", PORT)
        env.setdefault("PACER_ENGINE_BASE", ENGINE)
        env.setdefault("PACER_KV_POLL_SECONDS", "0.3")
        env.setdefault("PACER_PACE_MS", "0")
        env.setdefault("PACER_DB_PATH", str(tmp_path / "pacer.db"))
        env.setdefault("PACER_LOG_FILE", str(tmp_path / "pacer.log"))
        p = PacerProc(f"t12-{time.time_ns()}", **env).start()
        procs.append(p)
        return p

    yield make
    for p in procs:
        p.stop(force=True)
    mock.set(kv=0.0, delay_ms=200, metrics_ok=True, stream_error_after=None,
             status_code=200, pre_response_ms=0)
    reset_state()


def post(base: str = BASE, content: str = "hi", *, max_tokens: int = 4,
         stream: bool = True, headers: dict | None = None, **overrides):
    body = {"model": "mock",
            "messages": [{"role": "user", "content": content}],
            "max_tokens": max_tokens, "stream": stream}
    if stream:
        body["stream_options"] = {"include_usage": True}
    body.update(overrides)
    return httpx.post(base + "/v1/chat/completions", json=body,
                      headers=headers, timeout=60)


def status(base: str = BASE) -> dict:
    return httpx.get(base + "/queue/status", timeout=5).json()


def wait_inflight0(base: str = BASE, timeout: float = 20.0) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = status(base)
        if st["in_flight"] == 0:
            return st
        time.sleep(0.2)
    raise AssertionError(f"in_flight did not return to 0: {status(base)}")


def wait_event(log_path: Path, event: str, timeout: float = 10.0) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        for e in parse_pacer_log(log_path):
            if e["event"] == event:
                return e
        time.sleep(0.2)
    raise AssertionError(f"event {event!r} not found in {log_path}")


def read_row(db: Path, rid: str, timeout: float = 10.0) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            con = sqlite3.connect(str(db), timeout=5)
            try:
                con.row_factory = sqlite3.Row
                row = con.execute("SELECT * FROM tasks WHERE request_id = ?",
                                  (rid,)).fetchone()
            finally:
                con.close()
            if row is not None:
                return dict(row)
        except sqlite3.OperationalError:
            pass
        time.sleep(0.2)
    raise AssertionError(f"row {rid!r} not found in {db}")


# --------------------------------------------------------------- M5 / T12-E
def test_m5_queue_deadline_returns_503_with_retry_after(pacer, tmp_path):
    pacer(PACER_MAX_IN_FLIGHT=1, PACER_MAX_QUEUE_WAIT_SECONDS=1.5,
          PACER_QUEUE_RETRY_AFTER_SECONDS=3)
    log_path = tmp_path / "pacer.log"
    mock.set(kv=0.9)                       # KV high -> gate closes, request queues
    wait_event(log_path, "gate_close")

    t0 = time.time()
    r = post(BASE, "gated")
    elapsed = time.time() - t0
    assert r.status_code == 503, (r.status_code, r.text[:300])
    assert r.headers.get("retry-after") == "3"
    err = r.json()["error"]
    assert err["type"] == "queue_timeout", err
    assert 1.0 <= elapsed <= 15.0, elapsed

    events = parse_pacer_log(log_path)
    assert any(e["event"] == "queue_timeout" for e in events)
    assert any(e["event"] == "cancel" and e.get("reason") == "queue_timeout"
               for e in events)
    metrics = httpx.get(BASE + "/metrics", timeout=5).text
    assert 'pacer_cancelled_total{reason="queue_timeout"}' in metrics
    assert "pacer_oldest_queue_wait_seconds" in metrics
    st = status()
    assert st["in_flight"] == 0 and st["queue_depth"] == 0, st
    mock.set(kv=0.0)


# --------------------------------------------------------------- M6 / T12-B
def test_m6_midstream_engine_failure_emits_error_frame_and_done(pacer, tmp_path):
    pacer(PACER_MAX_IN_FLIGHT=2)
    log_path = tmp_path / "pacer.log"
    mock.set(stream_error_after=2, delay_ms=120)

    rid = "m6-stream-err"
    r = post(BASE, headers={"X-Request-Id": rid})
    text = r.text
    assert r.status_code == 200, (r.status_code, text[:300])
    assert '"upstream_stream_error"' in text, text[-400:]
    assert text.rstrip().endswith("data: [DONE]"), text[-200:]
    assert "finish_reason" not in text

    wait_inflight0()
    events = parse_pacer_log(log_path)
    fails = [e for e in events if e["event"] == "fail"]
    assert any(e.get("stage") == "stream" and e.get("error") for e in fails), fails
    metrics = httpx.get(BASE + "/metrics", timeout=5).text
    assert 'pacer_stream_errors_total{stage="stream"}' in metrics

    row = read_row(tmp_path / "pacer.db", rid)
    assert row["status"] == "failed", row
    # whatever transport-level error Pacer observed must be recorded
    assert row["error"], row
    assert ("RemoteProtocolError" in row["error"]
            or "engine exploded" in row["error"]), row["error"]
    assert row["body_json"] == ""


# --------------------------------------------------------------- M3 / T11-A
def test_m3_body_limit_returns_413_json(pacer):
    pacer(PACER_MAX_BODY_BYTES=1024)
    r = post(BASE, "x" * 5000)
    assert r.status_code == 413, (r.status_code, r.text[:200])
    assert r.json()["error"]["type"] == "payload_too_large"
    st = status()
    assert st["in_flight"] == 0 and st["queue_depth"] == 0
    # normal-sized bodies still work
    r2 = post(BASE, "ok")
    assert r2.status_code == 200, r2.text[:200]
    wait_inflight0()


# --------------------------------------------------------------- M3 / T13-F
def test_m3_auth_headers_not_persisted_and_terminal_body_cleared(pacer, tmp_path):
    rid = "sec-1"
    pacer(PACER_MAX_IN_FLIGHT=2)
    r = post(BASE, "top secret prompt", headers={
        "X-Request-Id": rid,
        "Authorization": "Bearer sekret-token",
        "X-Api-Key": "api-key-123",
        "Cookie": "session=abc",
    })
    assert r.status_code == 200
    wait_inflight0()
    # the credential still reaches the engine (forward path unchanged) ...
    assert mock.get()["auth_headers"][-1]["authorization"] == "Bearer sekret-token"
    # ... but is never written to SQLite, and the prompt is dropped at terminal
    row = read_row(tmp_path / "pacer.db", rid)
    headers_json = row["headers_json"].lower()
    for secret in ("sekret-token", "api-key-123", "session=abc"):
        assert secret not in headers_json
    assert "authorization" not in headers_json
    assert "x-api-key" not in headers_json
    assert "cookie" not in headers_json
    assert row["status"] == "completed"
    assert row["body_json"] == ""
    # /queue/status never exposes the prompt
    assert "top secret prompt" not in httpx.get(
        BASE + f"/queue/status/{rid}", timeout=5).text


# --------------------------------------------------------------- M8 cold start
# The 15 families the review's M8 probe found missing on a cold start: every
# counter and both histograms (13 + 2) had no series until real traffic wrote
# them, so rate()/histogram_quantile() reported "no data" after each restart.
M8_COLD_START_FAMILIES = (
    "pacer_enqueued_total", "pacer_released_total", "pacer_completed_total",
    "pacer_failed_total", "pacer_aging_promotions_total",
    "pacer_gate_transitions_total", "pacer_cancelled_total",
    "pacer_stream_errors_total", "pacer_accounting_violations_total",
    "pacer_loop_errors_total", "pacer_scheduler_stall_total",
    "pacer_internal_errors_total", "pacer_forward_stalls_total",
    "pacer_queue_wait_seconds", "pacer_forward_start_delay_ms",
)


def _metric_families(text: str) -> dict[str, list[str]]:
    """family -> sample lines (histogram suffixes folded back to the family)."""
    out: dict[str, list[str]] = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        token = line.split(" ", 1)[0]
        base = token.split("{", 1)[0]
        for suffix in ("_bucket", "_sum", "_count"):
            if base.endswith(suffix) and base[:-len(suffix)] in M8_COLD_START_FAMILIES:
                base = base[:-len(suffix)]
                break
        out.setdefault(base, []).append(line)
    return out


def test_m8_metrics_are_complete_on_a_cold_start(pacer):
    """P1/M8: right after startup every declared family has a series, and the
    zero-valued families really read 0 (not "no data")."""
    pacer(PACER_MAX_IN_FLIGHT=2)              # started, zero requests served
    text = httpx.get(BASE + "/metrics", timeout=5).text
    families = _metric_families(text)

    from pacer.metrics import DECLARED_FAMILIES
    missing = [f for f in DECLARED_FAMILIES if f not in families]
    assert not missing, f"declared families with no series at cold start: {missing}"
    # the review's 15 counter/histogram families, checked one by one
    for family in M8_COLD_START_FAMILIES:
        assert family in families, f"{family} has no cold-start series"
    assert len(M8_COLD_START_FAMILIES) == 15

    assert "pacer_completed_total 0.0" in text
    assert "pacer_failed_total 0.0" in text
    assert "pacer_gate_open 1.0" in text                  # open, not "unknown"
    assert "pacer_kv_usage_perc 0.0" in text
    assert "pacer_kv_degraded 0.0" in text
    assert "pacer_in_flight 0.0" in text
    assert "pacer_tasks_tracked 0.0" in text
    for tier in (0, 10, 20):
        assert f'pacer_queue_depth{{tier="{tier}"}} 0.0' in text, text
    # histograms expose the full zero bucket set + _sum/_count
    assert 'pacer_queue_wait_seconds_bucket{le="+Inf"} 0' in text
    assert "pacer_queue_wait_seconds_sum 0.0" in text
    assert "pacer_queue_wait_seconds_count 0" in text
    assert "pacer_forward_start_delay_ms_count 0" in text
    assert ('pacer_cancelled_total{reason="client_closed"} 0.0' in text)
    assert ('pacer_cancelled_total{reason="queue_timeout"} 0.0' in text)

    st = status()
    assert st["in_flight"] == 0 and st["queue_depth"] == 0, st


# --------------------------------------------------------------- M7 cancel
def test_m7_client_close_after_content_is_cancelled_not_failed(pacer, tmp_path):
    """P1/M4: a client that closes after receiving content is a cancellation.

    It must show up as `cancelled(client_closed)` (row status + metric) and
    must NOT be counted as an engine failure - the failure rate used to lie
    about healthy clients closing their stream.
    """
    pacer(PACER_MAX_IN_FLIGHT=2)
    log_path = tmp_path / "pacer.log"
    mock.set(delay_ms=400, stream_error_after=None, status_code=200)
    rid = "m7-client-closed"
    body = json.dumps({"model": "mock", "stream": True, "max_tokens": 6,
                       "messages": [{"role": "user", "content": "hi"}]}).encode()
    s = socket.create_connection(("127.0.0.1", PORT), timeout=20)
    try:
        s.sendall(b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\n"
                  b"Content-Type: application/json\r\nX-Request-Id: "
                  + rid.encode() + b"\r\nContent-Length: "
                  + str(len(body)).encode() + b"\r\nConnection: close\r\n\r\n"
                  + body)
        buf = b""
        s.settimeout(20)
        while b'"content"' not in buf:        # close once content has arrived
            chunk = s.recv(4096)
            assert chunk, "server closed before the first content chunk"
            buf += chunk
    finally:
        s.close()

    wait_inflight0()
    row = read_row(tmp_path / "pacer.db", rid)
    assert row["status"] == "cancelled", row
    assert row["error"] == "client_closed", row
    assert row["body_json"] == "", row
    one = httpx.get(BASE + f"/queue/status/{rid}", timeout=5).json()
    assert one["status"] == "cancelled", one
    assert one["cancel_reason"] == "client_closed", one

    metrics = httpx.get(BASE + "/metrics", timeout=5).text
    assert 'pacer_cancelled_total{reason="client_closed"} 1.0' in metrics, metrics
    assert "pacer_failed_total 0.0" in metrics, "client close counted as failure"
    assert 'pacer_stream_errors_total{stage="stream"} 0.0' in metrics
    events = parse_pacer_log(log_path)
    assert any(e["event"] == "cancel" and e.get("reason") == "client_closed"
               for e in events), [e for e in events if e["event"] in ("cancel", "fail")]
    # the engine-side stream error path still records `failed` (unchanged)
    assert not any(e["event"] == "fail" for e in events), \
        [e for e in events if e["event"] == "fail"]


# --------------------------------------------------------------- M9 / T12-E
def test_m9_readyz_reports_functional_health(pacer):
    pacer(PACER_MAX_IN_FLIGHT=2)
    r = httpx.get(BASE + "/readyz", timeout=5)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["ok"] is True
    for name in ("release_loop", "aging_loop", "gate_poll", "store",
                 "queue_depth", "scheduler_stall"):
        assert name in body["checks"], body["checks"]
        assert body["checks"][name]["ok"] is True, body["checks"][name]


def test_m9_readyz_fails_on_scheduler_stall(pacer, tmp_path):
    pacer(PACER_MAX_IN_FLIGHT=1, PACER_STALL_SECONDS=1, PACER_PACE_MS=0)
    log_path = tmp_path / "pacer.log"
    mock.set(delay_ms=8000)                 # hold the only slot for a while
    threads = [threading.Thread(target=post, args=(BASE, "blocker")),
               threading.Thread(target=post, args=(BASE, "queued"))]
    threads[0].start()
    time.sleep(0.5)
    threads[1].start()
    try:
        deadline = time.time() + 8
        body = None
        while time.time() < deadline:
            r = httpx.get(BASE + "/readyz", timeout=5)
            body = r.json()
            if r.status_code == 503:
                break
            time.sleep(0.3)
        assert body is not None and body["checks"]["scheduler_stall"]["ok"] is False, body
        assert body["checks"]["release_loop"]["ok"] is True
        assert any(e["event"] == "scheduler_stall" for e in parse_pacer_log(log_path))
        assert "pacer_scheduler_stalled 1.0" in httpx.get(
            BASE + "/metrics", timeout=5).text
    finally:
        mock.set(delay_ms=200)
        for t in threads:
            t.join(timeout=40)
    deadline = time.time() + 8
    while time.time() < deadline:
        r = httpx.get(BASE + "/readyz", timeout=5)
        if r.status_code == 200:
            return
        time.sleep(0.3)
    pytest.fail("readyz did not recover after the stall cleared")


# --------------------------------------------------------------- M12
def test_m12_unexpected_exception_is_json_not_plain_text(pacer):
    pacer(PACER_MAX_IN_FLIGHT=2)
    r = httpx.post(BASE + "/v1/chat/completions", json={
        "model": "mock", "stream": True, "max_tokens": "abc",
        "messages": [{"role": "user", "content": "hi"}]}, timeout=30)
    assert r.status_code == 500
    assert r.headers["content-type"].startswith("application/json")
    assert r.json()["error"]["type"] == "internal_error"
    assert status()["in_flight"] == 0


# --------------------------------------------------------------- B3 / T10-C
def serve_inprocess(app, port: int, timeout: float = 30.0):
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
        except Exception:
            pass
        time.sleep(0.2)
    raise TimeoutError("in-process pacer did not start")


def test_b3_finalize_completes_even_when_db_write_fails(tmp_path):
    """Probe C: mark_completed raises -> the slot must still be released."""
    import pacer.proxy as px
    from pacer.config import Config

    port = 6251
    base = f"http://127.0.0.1:{port}"
    cfg = dataclasses.replace(
        Config.from_env(), port=port, engine_base=ENGINE,
        db_path=str(tmp_path / "b3.db"), log_file=str(tmp_path / "b3.log"),
        max_in_flight=2, pace_ms=0, kv_poll_seconds=0.3,
        max_queue_wait_seconds=30.0)
    orig_store = px.Store

    class FailingStore(orig_store):
        def __init__(self, path):
            super().__init__(path)
            self.fail_completed = True

        async def mark_completed(self, request_id, ts):
            if self.fail_completed:
                raise RuntimeError("disk full")
            return await super().mark_completed(request_id, ts)

    px.Store = FailingStore
    app = px.create_app(cfg)
    server, th = serve_inprocess(app, port)
    try:
        mock.set(delay_ms=150, stream_error_after=None, status_code=200)
        r = post(base)
        assert r.status_code == 200, r.text[:300]
        wait_inflight0(base)
        events = parse_pacer_log(tmp_path / "b3.log")
        assert any(e["event"] == "fail" and e.get("stage") == "finalize"
                   for e in events), events
        metrics = httpx.get(base + "/metrics", timeout=5).text
        assert 'pacer_stream_errors_total{stage="finalize"}' in metrics
        # complete() ran anyway: the task is gone from the scheduler
        st = status(base)
        assert st["in_flight"] == 0, st
    finally:
        server.should_exit = True
        th.join(timeout=15)
        px.Store = orig_store
