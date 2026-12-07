"""Deterministic mock vLLM engine for unit tests (thread-hosted uvicorn)."""
from __future__ import annotations

import asyncio
import json
import threading
import time

import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, PlainTextResponse, StreamingResponse

STATE = {
    "kv": 0.0, "active": 0, "peak": 0, "delay_ms": 800, "metrics_ok": True,
    "priorities": [], "priority_headers": [], "auth_headers": [],
    "stream_error_after": None, "status_code": 200, "pre_response_ms": 0,
    # E127/S4: engine prefix-cache counters.  Set `prefix_queries_step` to a
    # positive value and every /metrics scrape advances the counters by that
    # many queries at `prefix_hit_ratio` hits - i.e. a synthetic rolling hit
    # rate the cold-prefix monitor can observe without any real traffic.
    "prefix_hits": 0.0, "prefix_queries": 0.0,
    "prefix_queries_step": 0.0, "prefix_hit_ratio": 0.5,
    # prompt tokens advance per scrape (drives the cold ETA prefill rate)
    "prompt_tokens": 0.0, "prompt_tokens_step": 0.0,
    # E129 drain-gate: the engine's own queue.  `engine_waiting` is what the
    # cold drain-gate follows (`vllm:num_requests_waiting`); `engine_running`
    # defaults to None = "report the live active count".
    "engine_waiting": 0.0, "engine_running": None,
    "lock": threading.Lock(),
}


def reset_state():
    with STATE["lock"]:
        STATE.update({"kv": 0.0, "active": 0, "peak": 0, "delay_ms": 800,
                      "metrics_ok": True, "priorities": [],
                      "priority_headers": [], "auth_headers": [],
                      "stream_error_after": None, "status_code": 200,
                      "pre_response_ms": 0,
                      "prefix_hits": 0.0, "prefix_queries": 0.0,
                      "prefix_queries_step": 0.0, "prefix_hit_ratio": 0.5,
                      "prompt_tokens": 0.0, "prompt_tokens_step": 0.0,
                      "engine_waiting": 0.0, "engine_running": None})


def _sse(obj) -> str:
    return "data: " + json.dumps(obj) + "\n\n"


def create_mock() -> FastAPI:
    app = FastAPI()

    @app.post("/v1/chat/completions")
    async def chat(request: Request):
        body = await request.json()
        prio_all = [v for k, v in request.headers.items()
                    if k.lower() == "x-vllm-priority"]
        with STATE["lock"]:
            STATE["priorities"].append(
                {"prio": request.headers.get("x-vllm-priority"),
                 "all": prio_all, "ts": time.time()})
            STATE["priority_headers"].append(prio_all)
            STATE["auth_headers"].append({
                "authorization": request.headers.get("authorization"),
                "x-api-key": request.headers.get("x-api-key"),
                "cookie": request.headers.get("cookie"),
            })
            STATE["active"] += 1
            STATE["peak"] = max(STATE["peak"], STATE["active"])
        if STATE["pre_response_ms"]:
            await asyncio.sleep(STATE["pre_response_ms"] / 1000.0)
        if STATE["status_code"] >= 400:
            with STATE["lock"]:
                STATE["active"] -= 1
            return JSONResponse({"error": {"message": "engine exploded",
                                           "type": "InternalServerError"}},
                                status_code=STATE["status_code"])
        n = min(int(body.get("max_tokens") or 8), 6)

        async def gen():
            try:
                fail_at = STATE["stream_error_after"]
                for i in range(n):
                    await asyncio.sleep(STATE["delay_ms"] / 1000.0 / n)
                    if fail_at is not None and i >= fail_at:
                        raise RuntimeError("engine exploded mid-stream")
                    yield _sse({"choices": [{"delta": {"content": f"tok{i} "},
                                             "index": 0}]})
                yield _sse({"choices": [{"delta": {}, "finish_reason": "stop",
                                         "index": 0}],
                            "usage": {"prompt_tokens": 10, "completion_tokens": n,
                                      "total_tokens": 10 + n}})
                yield "data: [DONE]\n\n"
            finally:
                with STATE["lock"]:
                    STATE["active"] -= 1

        if body.get("stream"):
            return StreamingResponse(gen(), media_type="text/event-stream")
        await asyncio.sleep(STATE["delay_ms"] / 1000.0)
        with STATE["lock"]:
            STATE["active"] -= 1
        return JSONResponse({
            "choices": [{"index": 0, "finish_reason": "stop",
                         "message": {"role": "assistant", "content": "ok"}}],
            "usage": {"prompt_tokens": 10, "completion_tokens": n,
                      "total_tokens": 10 + n}})

    @app.get("/v1/models")
    async def models():
        return {"object": "list", "data": [{"id": "mock-moe", "object": "model"}]}

    @app.get("/metrics")
    async def metrics():
        if not STATE["metrics_ok"]:
            return PlainTextResponse("boom", status_code=500)
        with STATE["lock"]:
            kv, active = STATE["kv"], STATE["active"]
            step = STATE["prefix_queries_step"]
            if step:
                STATE["prefix_queries"] += step
                STATE["prefix_hits"] += step * STATE["prefix_hit_ratio"]
            if STATE["prompt_tokens_step"]:
                STATE["prompt_tokens"] += STATE["prompt_tokens_step"]
            hits = STATE["prefix_hits"]
            queries = STATE["prefix_queries"]
            prompt_tokens = STATE["prompt_tokens"]
            # vLLM 0.31 also exposes `prompt_tokens_by_source_total`; the mock
            # reports the computed share as `local_compute` and the cached share
            # as `local_cache_hit`, so `prompt_tokens_total` = computed + cached
            # exactly like the real engine (D26: 11,244,109 = 7,258,045 + 3,986,064).
            cached_ratio = STATE["prefix_hit_ratio"] if step else 0.0
            cached = prompt_tokens * cached_ratio
            # E129: deterministic engine queue for the drain-gate tests
            eng_waiting = STATE["engine_waiting"]
            eng_running = STATE["engine_running"]
            running = float(active) if eng_running is None else float(eng_running)
            waiting = 0.0 if eng_waiting is None else float(eng_waiting)
        return PlainTextResponse(
            'vllm:kv_cache_usage_perc{engine="0",model_name="mock"} %s\n'
            'vllm:num_requests_running{engine="0",model_name="mock"} %s\n'
            'vllm:num_requests_waiting{engine="0",model_name="mock"} %s\n'
            'vllm:prefix_cache_hits_total{engine="0",model_name="mock"} %s\n'
            'vllm:prefix_cache_queries_total{engine="0",model_name="mock"} %s\n'
            'vllm:prompt_tokens_total{engine="0",model_name="mock"} %s\n'
            'vllm:prompt_tokens_cached_total{engine="0",model_name="mock"} %s\n'
            'vllm:prompt_tokens_by_source_total'
            '{engine="0",model_name="mock",source="local_compute"} %s\n'
            'vllm:prompt_tokens_by_source_total'
            '{engine="0",model_name="mock",source="local_cache_hit"} %s\n'
            % (kv, running, waiting, hits, queries, prompt_tokens + cached,
               cached, prompt_tokens, cached))

    @app.post("/control")
    async def control(request: Request):
        body = await request.json()
        with STATE["lock"]:
            for k in ("kv", "delay_ms", "metrics_ok", "stream_error_after",
                      "status_code", "pre_response_ms", "prefix_hits",
                      "prefix_queries", "prefix_queries_step",
                      "prefix_hit_ratio", "prompt_tokens",
                      "prompt_tokens_step", "engine_waiting",
                      "engine_running"):
                if k in body:
                    STATE[k] = body[k]
            out = {k: STATE[k] for k in ("kv", "active", "peak", "delay_ms",
                                         "metrics_ok", "stream_error_after",
                                         "status_code", "pre_response_ms",
                                         "prefix_hits", "prefix_queries",
                                         "prefix_queries_step",
                                         "prefix_hit_ratio", "prompt_tokens",
                                         "prompt_tokens_step", "engine_waiting",
                                         "engine_running")}
            out["priorities"] = list(STATE["priorities"])
            out["priority_headers"] = list(STATE["priority_headers"])
            out["auth_headers"] = list(STATE["auth_headers"])
        return out

    return app


class MockEngine(threading.Thread):
    def __init__(self, port: int = 6199):
        super().__init__(daemon=True)
        self.port = port
        self.base = f"http://127.0.0.1:{port}"
        self.server = uvicorn.Server(uvicorn.Config(
            create_mock(), host="127.0.0.1", port=port, log_level="error"))

    def run(self):
        asyncio.run(self.server.serve())

    def start_and_wait(self, timeout: float = 15):
        import httpx
        self.start()
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                if httpx.get(self.base + "/v1/models", timeout=2).status_code == 200:
                    return self
            except Exception:
                pass
            time.sleep(0.2)
        raise TimeoutError("mock engine did not start")

    def set(self, **kw):
        import httpx
        return httpx.post(self.base + "/control", json=kw, timeout=5).json()

    def get(self):
        import httpx
        return httpx.post(self.base + "/control", json={}, timeout=5).json()

    def stop(self):
        self.server.should_exit = True
