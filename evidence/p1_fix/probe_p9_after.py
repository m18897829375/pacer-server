"""Re-run the review's P9 (same X-Request-Id after a 502) after the P1/M2 fix.

Before (review, pacer_code_review.md M2):
    P9_first        : 502 engine_unreachable
    P9_retry_same_id: 409 duplicate_request_id  (existing_status=failed)
    P9_status       : {"status": "failed", ...}

Runs its own mock engine (6297) and its own isolated Pacer (6299); the
production instance on 6020 is not touched.
"""
import asyncio
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
PACER_DIR = HERE.parent.parent
sys.path.insert(0, str(PACER_DIR / "tests"))
sys.path.insert(0, str(PACER_DIR))

import httpx  # noqa: E402

from harness import PacerProc  # noqa: E402
from mock_engine import MockEngine  # noqa: E402

BASE = "http://127.0.0.1:6299"
RID = "p9-same-id"


def post(stream=True):
    body = {"model": "mock", "stream": stream, "max_tokens": 4,
            "messages": [{"role": "user", "content": "hello"}]}
    return httpx.post(BASE + "/v1/chat/completions", json=body,
                      headers={"X-Request-Id": RID}, timeout=60)


mock = MockEngine(port=6297).start_and_wait()
pacer = PacerProc("p1-p9", PACER_PORT=6299, PACER_ENGINE_BASE="http://127.0.0.1:6297",
                  PACER_DB_PATH=str(HERE / "p9.db"),
                  PACER_LOG_FILE=str(HERE / "p9.log"),
                  PACER_MAX_IN_FLIGHT=2, PACER_PACE_MS=0,
                  PACER_KV_POLL_SECONDS=0.3).start()
try:
    mock.set(status_code=502, delay_ms=100)
    r1 = post()
    st1 = httpx.get(BASE + f"/queue/status/{RID}", timeout=5).json()
    print("P9_first        :", r1.status_code, r1.json().get("error", {}).get("type"))

    mock.set(status_code=200, delay_ms=100)
    r2 = post()
    st2 = httpx.get(BASE + f"/queue/status/{RID}", timeout=5).json()
    print("P9_retry_same_id:", r2.status_code,
          "(before fix: 409 duplicate_request_id)")

    r3 = post()
    st3 = httpx.get(BASE + f"/queue/status/{RID}", timeout=5).json()
    print("P9_third_completed:", r3.status_code,
          r3.json().get("error", {}).get("type") if r3.status_code != 200 else None)

    print("P9_status_first :", {k: st1.get(k) for k in ("status", "attempt")})
    print("P9_status_retry :", {k: st2.get(k) for k in ("status", "attempt")})
    print("P9_status_third :", {k: st3.get(k) for k in ("status", "attempt")})
    metrics = httpx.get(BASE + "/metrics", timeout=5).text
    for line in metrics.splitlines():
        if line.startswith(("pacer_completed_total ", "pacer_failed_total ",
                            "pacer_retention_purged_total ")):
            print("metric:", line)
finally:
    pacer.stop(force=True)
    mock.stop()
