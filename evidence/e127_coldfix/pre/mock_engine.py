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
    "lock": threading.Lock(),
}


def reset_state():
    with STATE["lock"]:
        STATE.update({"kv": 0.0, "active": 0, "peak": 0, "delay_ms": 800,
                      "metrics_ok": True, "priorities": [],
                      "priority_headers": [], "auth_headers": [],
                      "stream_error_after": None, "status_code": 200,
                      "pre_response_ms": 0})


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
        return PlainTextResponse(
            'vllm:kv_cache_usage_perc{engine="0",model_name="mock"} %s\n'
            'vllm:num_requests_running{engine="0",model_name="mock"} %s\n'
            'vllm:num_requests_waiting{engine="0",model_name="mock"} 0.0\n'
            % (kv, float(active)))

    @app.post("/control")
    async def control(request: Request):
        body = await request.json()
        with STATE["lock"]:
            for k in ("kv", "delay_ms", "metrics_ok", "stream_error_after",
                      "status_code", "pre_response_ms"):
                if k in body:
                    STATE[k] = body[k]
            out = {k: STATE[k] for k in ("kv", "active", "peak", "delay_ms",
                                         "metrics_ok", "stream_error_after",
                                         "status_code", "pre_response_ms")}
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
