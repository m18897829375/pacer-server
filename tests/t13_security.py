"""T13 security regression tests: P0/M1 priority-header spoofing.

A client must not be able to override the engine priority that Pacer injects.
Before the fix a client-sent `x-vllm-priority` produced TWO headers and the
engine (Starlette `.get()` -> first) honoured the client's value.

Run:  cd workspace/pacer && python -m pytest tests/t13_security.py -q
"""
from __future__ import annotations

import json
import socket
import sys
import time
from pathlib import Path

import httpx
import pytest

PACER_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PACER_DIR))
sys.path.insert(0, str(PACER_DIR / "tests"))

from harness import PacerProc  # noqa: E402
from mock_engine import MockEngine, reset_state  # noqa: E402

PORT = 6258
BASE = f"http://127.0.0.1:{PORT}"
ENGINE = "http://127.0.0.1:6259"
mock = MockEngine(port=6259)

CHAT = {"model": "mock", "stream": True, "max_tokens": 4,
        "messages": [{"role": "user", "content": "hi"}],
        "stream_options": {"include_usage": True}}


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
        env.setdefault("PACER_KV_POLL_SECONDS", "0.5")
        env.setdefault("PACER_PACE_MS", "0")
        env.setdefault("PACER_MAX_IN_FLIGHT", "2")
        env.setdefault("PACER_DB_PATH", str(tmp_path / "pacer.db"))
        env.setdefault("PACER_LOG_FILE", str(tmp_path / "pacer.log"))
        p = PacerProc(f"t13-{time.time_ns()}", **env).start()
        procs.append(p)
        return p

    yield make
    for p in procs:
        p.stop(force=True)
    mock.set(delay_ms=200, status_code=200, stream_error_after=None)
    reset_state()


def _wait_idle():
    deadline = time.time() + 15
    while time.time() < deadline:
        st = httpx.get(BASE + "/queue/status", timeout=5).json()
        if st["in_flight"] == 0:
            return
        time.sleep(0.2)
    raise AssertionError("in_flight did not drain")


@pytest.mark.parametrize("headers,expected", [
    ([("x-vllm-priority", "20")], "0"),                       # lowercase spoof
    ([("X-Vllm-Priority", "20")], "0"),                       # canonical case
    ([("X-Vllm-Priority", "99")], "0"),                       # bogus value
    ([("x-vllm-priority", "20"), ("X-Vllm-Priority", "99")], "0"),  # duplicate
    ([("X-Pacer-Priority", "20")], "20"),                     # legitimate tier
    ([("X-Pacer-Priority", "10"), ("x-vllm-priority", "20")], "10"),
])
def test_m1_client_cannot_spoof_engine_priority(pacer, headers, expected):
    pacer()
    mock.set(delay_ms=120)
    r = httpx.post(BASE + "/v1/chat/completions", json=CHAT, headers=headers,
                   timeout=30)
    assert r.status_code == 200, r.text[:300]
    assert "data: [DONE]" in r.text
    _wait_idle()
    seen = mock.get()["priority_headers"][-1]
    # exactly one injected header, value = Pacer's tier
    assert seen == [expected], f"client headers {headers} -> engine saw {seen}"


def test_m1_duplicate_headers_on_the_wire(pacer):
    """Raw socket: two differently-cased headers in one request."""
    pacer()
    mock.set(delay_ms=120)
    body = json.dumps(CHAT).encode()
    req = (b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\n"
           b"Content-Type: application/json\r\nConnection: close\r\n"
           b"X-Vllm-Priority: 20\r\nx-vllm-priority: 99\r\n"
           b"Content-Length: " + str(len(body)).encode() + b"\r\n\r\n" + body)
    s = socket.create_connection(("127.0.0.1", PORT), timeout=30)
    try:
        s.sendall(req)
        buf = b""
        while True:
            chunk = s.recv(65536)
            if not chunk:
                break
            buf += chunk
    finally:
        s.close()
    assert b"data: [DONE]" in buf
    _wait_idle()
    seen = mock.get()["priority_headers"][-1]
    assert seen == ["0"], f"engine saw duplicate priority headers: {seen}"


def test_m3_status_endpoint_does_not_echo_prompt(pacer, tmp_path):
    pacer()
    mock.set(delay_ms=100)
    rid = "sec-status-1"
    prompt = "TOP-SECRET-PROMPT"
    r = httpx.post(BASE + "/v1/chat/completions", json=dict(
        CHAT, messages=[{"role": "user", "content": prompt}]),
        headers={"X-Request-Id": rid}, timeout=30)
    assert r.status_code == 200
    _wait_idle()
    text = httpx.get(BASE + f"/queue/status/{rid}", timeout=5).text
    assert prompt not in text
    assert "body" not in httpx.get(
        BASE + f"/queue/status/{rid}", timeout=5).json()
