"""FastAPI surface: queued OpenAI-compatible proxy + observability endpoints."""
from __future__ import annotations

import asyncio
import json
import os
import re
import time
import uuid
from contextlib import asynccontextmanager

import aiosqlite
import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, PlainTextResponse, Response, StreamingResponse

from .cold import ColdPrefixMonitor
from .gate import KvGate
from .logging_util import JsonLogger
from .metrics import DECLARED_FAMILIES, Metrics
from .queueing import TIERS, Scheduler, Task
from .store import Store

HOP_BY_HOP = frozenset({
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailers", "transfer-encoding", "upgrade", "host", "content-length",
})
# M1: x-vllm-priority is stripped from client requests and re-injected with a
# case-insensitive overwrite, otherwise a client can send the header twice and
# the engine (Starlette .get -> first value) honours the client's value.
STRIP_REQUEST = HOP_BY_HOP | {"x-pacer-priority", "x-request-id", "x-vllm-priority"}
# M3: credentials must never be persisted (the in-memory headers still forward
# them to the engine; a recovery reattach cannot reuse an expired token anyway).
PERSIST_STRIP = frozenset({
    "authorization", "x-api-key", "cookie", "proxy-authorization",
})
SYNC_DIR_MARKERS = ("onedrive", "dropbox", "google drive", "googledrive",
                    "icloud", "nutstore", "baidunetdisk", "坚果云")
USAGE_RE = re.compile(rb'"completion_tokens"\s*:\s*(\d+)')
CONTENT_RE = re.compile(rb'"content"\s*:\s*"[^"]')
TOKEN_PER_CHAR = 1.6          # Qwen3 Chinese fill: ~1.6 chars per token
ROUTE_LOW = 2000              # < 2K tokens   -> tier 0  (interactive)
ROUTE_HIGH = 16000            # 2K-16K        -> tier 10 (doc); >16K -> tier 20
LOOP_READY_MAX_AGE_MS = 5000  # B2/M9: release/aging heartbeat must be this fresh
# M2: terminal states that produced no result for the client.  Re-submitting the
# same X-Request-Id is a retry (new attempt), not a replay of a completed call.
RETRYABLE_STATUSES = frozenset({"failed", "orphaned", "cancelled"})


def estimate_tokens(body_json: dict) -> int:
    total = 0
    for m in body_json.get("messages") or []:
        c = m.get("content")
        if isinstance(c, str):
            total += len(c)
        elif isinstance(c, list):
            total += sum(len(p.get("text") or "") for p in c if isinstance(p, dict))
    if not total and isinstance(body_json.get("prompt"), str):
        total = len(body_json["prompt"])
    return int(total / TOKEN_PER_CHAR)


def determine_tier(cfg, headers, body_json: dict) -> int:
    hp = headers.get("x-pacer-priority")
    if hp is not None:
        try:
            t = int(hp)
        except (TypeError, ValueError):
            raise ValueError("X-Pacer-Priority must be an integer in {0, 10, 20}")
        if t not in TIERS:
            raise ValueError("X-Pacer-Priority must be one of {0, 10, 20}")
        return t
    if cfg.length_routing:
        est = estimate_tokens(body_json)
        if est < ROUTE_LOW:
            return 0
        if est <= ROUTE_HIGH:
            return 10
        return 20
    return 0


def _err(status: int, type_: str, msg: str, headers: dict | None = None,
         **extra) -> JSONResponse:
    return JSONResponse(
        {"error": {"type": type_, "message": msg[:500], **extra}},
        status_code=status,
        headers=headers,
    )


def _sync_dir_marker(path: str) -> str | None:
    low = os.path.abspath(path).lower()
    for marker in SYNC_DIR_MARKERS:
        if marker in low:
            return marker
    return None


# ---------------------------------------------------------------------------
# E122: "released but never forwarded" supervision
#
# Starlette's `Request.is_disconnected()` awaits the ASGI receive inside an
# `anyio.CancelScope` that is cancelled immediately.  A `task.cancel()` that
# happens to land inside that window is *swallowed* by anyio (reproduced
# deterministically on starlette 0.41.3 / anyio 4.8.0) and the watcher keeps
# polling.  The old code awaited the cancelled watcher in a `finally` via
# `asyncio.gather(...)`, so the released request sat unforwarded until the
# *client* gave up (E122: 2/377 requests per round, 179–180 s each).
#
# Rules enforced below, so no cancellation quirk can wedge the forward path:
#   1. a single disconnect poll is bounded;
#   2. the watcher can always be stopped through an Event (never relies on
#      cancellation being delivered);
#   3. cleanup of the helper tasks is bounded, and a helper that ignores its
#      cancellation is detached (and reported) instead of awaited forever.
# ---------------------------------------------------------------------------
DISCONNECT_POLL_SECONDS = 0.5      # watcher poll cadence (< 1 s by design)
DISCONNECT_POLL_TIMEOUT = 1.0      # hard cap for one is_disconnected() call
SUPERVISE_JOIN_TIMEOUT = 0.1       # bounded cleanup of the two helper tasks


async def watch_disconnect(request: Request, stop: asyncio.Event,
                           log: JsonLogger | None = None) -> bool:
    """Return True when the client disconnected, False when `stop` was set.

    Self-protected (E122): every poll is time-bounded, every probe error is
    contained, and `stop` is checked around each await so the owner can make
    this coroutine exit without depending on cancellation delivery.
    """
    poll_failed = False
    while not stop.is_set():
        gone = False
        try:
            async with asyncio.timeout(DISCONNECT_POLL_TIMEOUT):
                gone = await request.is_disconnected()
        except TimeoutError:
            gone = False                      # slow probe: just poll again
        except asyncio.CancelledError:
            raise                             # real cancellation propagates
        except Exception as e:  # noqa: BLE001 - a probe error is not a disconnect
            if log is not None and not poll_failed:
                poll_failed = True            # warn once, not every 0.5 s
                log.log("warn", code="disconnect_poll_failed",
                        error=f"{type(e).__name__}: {e}"[:200])
            gone = False
        if gone:
            return True
        try:
            await asyncio.wait_for(stop.wait(), timeout=DISCONNECT_POLL_SECONDS)
            return False                      # owner stopped the watcher
        except TimeoutError:
            continue
    return False


def _detach_supervisor(fut: asyncio.Future, request_id: str, label: str,
                       log: JsonLogger | None) -> None:
    """Never await a helper whose cancellation was swallowed; observe it."""
    if log is not None:
        log.log("warn", code="supervisor_detached", request_id=request_id,
                helper=label,
                hint="helper ignored cancellation (anyio CancelScope); "
                     "forward path continued")

    def _done(f):
        if f.cancelled():
            return
        exc = f.exception()
        if exc is not None and log is not None:
            log.log("loop_error", loop="disconnect_watch", request_id=request_id,
                    error=f"{type(exc).__name__}: {exc}"[:200])

    fut.add_done_callback(_done)


async def supervise_release_or_disconnect(request: Request, task: Task,
                                          remaining: float,
                                          log: JsonLogger | None = None
                                          ) -> set[str]:
    """Wait for release / client disconnect / deadline; always return promptly.

    Returns the set of outcomes that happened: {"release", "disconnect"}.
    Cleanup is bounded: the helper tasks are cancelled and awaited for at most
    `SUPERVISE_JOIN_TIMEOUT`; a helper that survives its cancellation is
    detached and reported, never awaited (E122 root cause).
    """
    stop = asyncio.Event()
    waiter = asyncio.ensure_future(task.released.wait())
    disconnect = asyncio.ensure_future(watch_disconnect(request, stop, log))
    helpers = ((waiter, "released_wait"), (disconnect, "disconnect_watch"))
    done: set = set()
    try:
        done, _ = await asyncio.wait(
            {waiter, disconnect}, timeout=remaining,
            return_when=asyncio.FIRST_COMPLETED)
    finally:
        stop.set()                            # watcher exits without cancel
        for fut, _label in helpers:
            if not fut.done():
                fut.cancel()
        try:
            _, pending = await asyncio.wait({waiter, disconnect},
                                            timeout=SUPERVISE_JOIN_TIMEOUT)
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - cleanup must not break forwarding
            pending = set()
        for fut, label in helpers:
            if fut in pending:
                _detach_supervisor(fut, task.request_id, label, log)
    outcome: set[str] = set()
    if waiter in done:
        outcome.add("release")
    if disconnect in done and not disconnect.cancelled():
        try:
            if disconnect.result():
                outcome.add("disconnect")
        except Exception:  # noqa: BLE001 - a probe failure is not a disconnect
            pass
    return outcome


def create_app(cfg):
    log = JsonLogger(cfg.log_file)
    metrics = Metrics()
    store = Store(cfg.db_path)
    started = time.time()
    state: dict = {}
    finalizers: set = set()          # keep detached finalize tasks alive

    async def on_release(task: Task, mode: str) -> None:
        # B1: Scheduler._do_release already set task.released synchronously
        # before awaiting us, so nothing here can gate the release signal.
        await store.mark_released(task.request_id, time.time())

    async def on_forward_stall(task: Task, delay: float) -> None:
        """E122 watchdog: released but forward() never started -> fail the
        request and free the slot exactly once (persist first, then complete)."""
        err = f"forward_stall: {delay:.1f}s released without forward_start"
        try:
            await store.mark_failed(task.request_id, err)
        except Exception as e:  # noqa: BLE001 - complete() must still run
            log.log("fail", request_id=task.request_id, stage="persist",
                    error=f"{type(e).__name__}: {e}"[:200])
        if task.forward_start_mono:
            # forward() started while the failure was being persisted: it owns
            # the slot now, so reclaiming it would double-account the request.
            log.log("warn", code="forward_stall_race_cleared",
                    request_id=task.request_id,
                    delay_ms=round(delay * 1000.0, 1))
            return
        await sched.complete(task, ok=False, stats=None)
        log.log("fail", request_id=task.request_id, stage="forward_stall",
                error=err[:200])

    sched = Scheduler(cfg, log, metrics, on_release, on_forward_stall)

    forward_stall_ms = cfg.forward_stall_seconds * 1000.0

    async def retention_loop() -> None:
        """M2: expire terminal rows (`PACER_TERMINAL_TTL_SECONDS`).

        Terminal rows are what make a completed id return 409 and a
        failed/cancelled id retryable, so they cannot be dropped immediately -
        but keeping them forever made `pacer.db` and /queue/status/{id} drift
        with uptime.  The sweep interval follows the TTL (a 24h TTL is swept
        every 5 min, a 1s test TTL every second) and the first sweep runs at
        startup.
        """
        ttl = max(1.0, float(cfg.terminal_ttl_seconds))
        interval = max(1.0, min(300.0, ttl / 10.0))
        while True:
            try:
                purged = await store.purge_terminal(ttl)
                if purged:
                    metrics.inc("pacer_retention_purged_total", value=purged)
                    log.log("retention_purge", rows=purged, ttl_seconds=ttl)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 - never die silently
                metrics.inc("pacer_loop_errors_total", {"loop": "retention"})
                log.log("loop_error", loop="retention",
                        error=f"{type(e).__name__}: {e}"[:200])
                await asyncio.sleep(1.0)
            await asyncio.sleep(interval)

    @asynccontextmanager
    async def lifespan(app):
        client = httpx.AsyncClient(
            timeout=httpx.Timeout(cfg.upstream_timeout, connect=10.0),
            trust_env=False,
            limits=httpx.Limits(max_connections=256, max_keepalive_connections=64),
        )
        await store.open()
        # E127/S4: cold-prefix monitor owns the prefix-hit rolling window and the
        # prefill-rate EWMA; it pushes both into the scheduler (cap + cold ETA).
        # E129: the same per-poll sample also feeds the live `/queue/status`
        # mirrors (E128 §6.1) and the cold drain-gate state machine.
        cold = ColdPrefixMonitor(cfg, log, metrics,
                                 on_change=sched.apply_cold_state,
                                 on_sample=sched.observe_engine_sample)
        gate = KvGate(cfg, client, sched, metrics, log, cold=cold)
        state.update(client=client, gate=gate, cold=cold)
        n_orphan = await store.orphan_released()
        rows = await store.load_queued()
        for row in rows:
            sched.requeue_recovered(Task(
                request_id=row["request_id"], tier=row["tier"], path=row["path"],
                body=row["body_json"].encode(), headers=json.loads(row["headers_json"]),
                max_tokens=row["max_tokens"], promotions=row["promotions"],
                attempt=int(row.get("attempt") or 1),
                recovered=True,
            ))
        if rows or n_orphan:
            log.log("recover", requeued=len(rows), orphaned=n_orphan)
        # M8: a scrape right after startup must already show every declared
        # family (rate()/histogram_quantile()/gate_open otherwise report "no
        # data" until the first real request).  Log the outcome once.
        missing = metrics.selfcheck()
        if missing:
            log.log("warn", code="metrics_selfcheck_failed", missing=missing)
        log.log("metrics_initialized", families=len(DECLARED_FAMILIES))
        loops = [asyncio.create_task(sched.run()),
                 asyncio.create_task(sched.aging_loop()),
                 asyncio.create_task(sched.forward_watchdog_loop()),
                 asyncio.create_task(gate.run()),
                 asyncio.create_task(retention_loop())]
        db_abs = os.path.abspath(cfg.db_path)
        log.log("startup", host=cfg.host, port=cfg.port, engine=cfg.engine_base,
                max_in_flight=cfg.max_in_flight, pace_ms=cfg.pace_ms,
                aging_seconds=cfg.aging_seconds, kv_high=cfg.kv_high,
                kv_low=cfg.kv_low, length_routing=cfg.length_routing,
                db_path=db_abs,
                max_body_bytes=cfg.max_body_bytes,
                max_queue_wait_seconds=cfg.max_queue_wait_seconds,
                stall_seconds=cfg.stall_seconds,
                forward_stall_seconds=cfg.forward_stall_seconds,
                terminal_ttl_seconds=cfg.terminal_ttl_seconds,
                cold_adapt_enabled=cfg.cold_adapt_enabled,
                cold_hit_threshold=cfg.cold_hit_threshold,
                cold_hit_recover=cfg.cold_hit_recover,
                cold_max_in_flight=cfg.cold_max_in_flight,
                cold_window_seconds=cfg.cold_window_seconds,
                cold_windows=cfg.cold_windows,
                drain_gate_enabled=cfg.drain_gate_enabled,
                drain_max_hold_seconds=cfg.drain_max_hold_seconds,
                drain_waiting_threshold=cfg.drain_waiting_threshold)
        marker = _sync_dir_marker(db_abs)
        if marker:
            log.log("warn", code="db_path_on_sync_dir", db_path=db_abs,
                    marker=marker,
                    hint="put PACER_DB_PATH on a local, non-synced disk; "
                         "SQLite on OneDrive/Dropbox is a known lock/corruption risk")
        try:
            yield
        finally:
            for t in loops:
                t.cancel()
            await asyncio.gather(*loops, return_exceptions=True)
            # B3: drain detached finalizers before the store is closed.
            pending = list(finalizers)
            if pending:
                _, still = await asyncio.wait(pending, timeout=5.0)
                for f in still:
                    f.cancel()
                if still:
                    await asyncio.gather(*still, return_exceptions=True)
            await client.aclose()
            await store.close()
            log.log("shutdown")
            log.close()

    app = FastAPI(title="pacer", version="0.1.0", lifespan=lifespan)

    # ---------------- observability ----------------
    @app.get("/healthz")
    async def healthz():
        """Liveness only (M9): stay 200 while the process can serve requests.
        Functional health is /readyz."""
        return {"ok": True, "uptime_s": round(time.time() - started, 1),
                "in_flight": sched.in_flight,
                "queue_depth": sched.queue_depth(),
                "loops": sched.loop_beats(), "stalled": sched.stalled}

    @app.get("/readyz")
    async def readyz():
        """Readiness (M9): loop heartbeats, gate poll age, DB read, queue depth
        and the scheduler stall detector.  503 when any check fails."""
        checks: dict = {}
        for name in ("release", "aging"):
            age = sched.loop_age_ms(name)
            checks[f"{name}_loop"] = {
                "ok": age is not None and age < LOOP_READY_MAX_AGE_MS,
                "age_ms": age,
            }
        gate = state.get("gate")
        if gate is None:
            checks["gate_poll"] = {"ok": False, "age_ms": None,
                                   "detail": "not started"}
        else:
            age = gate.poll_age_ms()
            limit = max(LOOP_READY_MAX_AGE_MS,
                        int(cfg.kv_poll_seconds * 3000))
            checks["gate_poll"] = {
                "ok": age is not None and age < limit,
                "age_ms": age, "limit_ms": limit, "degraded": gate.degraded,
            }
        try:
            await store.ping()
            checks["store"] = {"ok": True}
        except Exception as e:  # noqa: BLE001 - readiness must report, not raise
            checks["store"] = {"ok": False, "error": str(e)[:200]}
        depth = sched.queue_depth()
        checks["queue_depth"] = {
            "ok": depth <= cfg.ready_max_queue_depth,
            "value": depth, "limit": cfg.ready_max_queue_depth,
        }
        checks["scheduler_stall"] = {
            "ok": not sched.stalled, "stalled": sched.stalled,
            "in_flight": sched.in_flight,
            "max_in_flight": sched.effective_max_in_flight,
            "configured_max_in_flight": sched.configured_max_in_flight,
            "cold_mode": sched.cold_mode,
        }
        ok = all(c["ok"] for c in checks.values())
        body = {
            "ok": ok, "uptime_s": round(time.time() - started, 1),
            "in_flight": sched.in_flight, "queue_depth": depth,
            "oldest_wait_seconds": sched.oldest_wait_seconds(),
            "release_rate_per_min": sched.release_rate_per_min(),
            "effective_max_in_flight": sched.effective_max_in_flight,
            "cold_mode": sched.cold_mode,
            # E129: informational - a deliberate hold is not a readiness fault
            "drain_hold": sched.drain_hold,
            "engine_waiting": sched.engine_waiting,
            "checks": checks,
        }
        return JSONResponse(body, status_code=200 if ok else 503)

    @app.get("/metrics")
    async def prom():
        return PlainTextResponse(metrics.render())

    @app.get("/queue/status")
    async def queue_status():
        gate = state["gate"]
        depths = sched.depth_by_tier()
        # E129 fix (E128 §6.1): these two fields used to be written only by
        # `apply_cold_state()`, i.e. on a mode change, so a whole cold window
        # reported the switch-time snapshot (0.5977 / 5,781 for 1,232 s) while
        # the real hit rate was 0.19-0.26.  Read the monitor's *current* values
        # on every response instead (live in hot mode too).  `cold_mode` /
        # `effective_max_in_flight` still come from the scheduler, because they
        # are supposed to change only on a transition.
        cold = state.get("cold")
        live_hit_rate = cold.hit_rate if cold is not None else sched.cold_hit_rate
        live_prefill = (cold.prefill_rate
                        if cold is not None and cold.prefill_rate > 0
                        else sched.cold_prefill_rate)
        return {
            "uptime_s": round(time.time() - started, 1),
            "in_flight": sched.in_flight,
            "max_in_flight": sched.configured_max_in_flight,
            # E127/S4: what admission actually uses right now, and why
            "effective_max_in_flight": sched.effective_max_in_flight,
            "cold_mode": sched.cold_mode,
            "eta_model": sched.eta_model,
            "prefix_hit_rate": round(live_hit_rate, 4),
            "prefill_tokens_per_sec": round(live_prefill, 1),
            # E129: cold drain-gate state + the engine queue it follows
            "drain_hold": sched.drain_hold,
            "engine_waiting": sched.engine_waiting,
            "engine_running": sched.engine_running,
            "drain": sched.drain_state(),
            "queue_depth": sched.queue_depth(),
            "recovered": sched.recovered_count(),
            "tiers": {str(t): depths.get(t, 0) for t in TIERS},
            "release_rate_per_min": sched.release_rate_per_min(),
            "oldest_wait_seconds": sched.oldest_wait_seconds(),
            "loops": sched.loop_beats(),
            "stalled": sched.stalled,
            "gate": {
                "open": gate.open, "kv_usage_perc": round(gate.kv, 4),
                "kv_high": cfg.kv_high, "kv_low": cfg.kv_low,
                "degraded": gate.degraded,
            },
            "config": {
                "pace_ms": cfg.pace_ms, "aging_seconds": cfg.aging_seconds,
                "max_wait_seconds": cfg.max_wait_seconds,
                "max_queue_wait_seconds": cfg.max_queue_wait_seconds,
                "max_body_bytes": cfg.max_body_bytes,
                "length_routing": cfg.length_routing,
                "engine_base": cfg.engine_base,
                "cold_adapt_enabled": cfg.cold_adapt_enabled,
                "cold_hit_threshold": cfg.cold_hit_threshold,
                "cold_hit_recover": cfg.cold_hit_recover,
                "cold_max_in_flight": cfg.cold_max_in_flight,
                "cold_window_seconds": cfg.cold_window_seconds,
                "cold_windows": cfg.cold_windows,
                "drain_gate_enabled": cfg.drain_gate_enabled,
                "drain_max_hold_seconds": cfg.drain_max_hold_seconds,
                "drain_waiting_threshold": cfg.drain_waiting_threshold,
            },
        }

    @app.get("/queue/status/{request_id}")
    async def queue_status_one(request_id: str):
        rec = await store.get(request_id)
        if rec is None:
            return _err(404, "not_found", f"unknown request_id {request_id}")
        out = {
            "request_id": request_id,
            "tier": rec["tier"], "status": rec["status"],
            "promotions": rec["promotions"],
            "attempt": int(rec.get("attempt") or 1),
            "enqueue_ts": rec["enqueue_ts"], "release_ts": rec["release_ts"],
            "done_ts": rec["done_ts"], "error": rec["error"],
        }
        # M2/M7: a cancelled row is terminal but *not* a failure; say so
        # explicitly so clients/operators do not read it as an engine error.
        if rec["status"] == "cancelled":
            out["cancel_reason"] = rec["error"]
            out["terminal"] = True
        t = sched.get_task(request_id)
        if t is not None and t.state == "queued" and not t.recovered:
            out["position"] = sched.position(request_id)
            out["waited_seconds"] = round(time.monotonic() - t.enqueue_ts, 2)
            out["eta_seconds"] = sched.eta_seconds(t)
            # E127/S4: which slot-time model produced the number ("cold"/"hot")
            out["eta_model"] = sched.eta_model
            out["max_queue_wait_seconds"] = cfg.max_queue_wait_seconds
        return out

    @app.delete("/queue/{request_id}")
    async def queue_delete(request_id: str):
        t = sched.get_task(request_id)
        rec = await store.get(request_id)
        if rec is None:
            return _err(404, "not_found", f"unknown request_id {request_id}")
        if t is None or t.state != "queued":
            return _err(409, "not_queued",
                        f"request {request_id} is not queued (status={rec['status']})")
        if not await sched.cancel(t, reason="admin_delete"):
            return _err(409, "not_queued",
                        f"request {request_id} was released before cancel")
        # M2/M7: cancellation is its own terminal state (retryable, not failed)
        try:
            await store.mark_cancelled(request_id, "cancelled_by_admin")
        except Exception as e:  # noqa: BLE001 - the semantic answer is already set
            log.log("warn", code="cancel_persist_failed", request_id=request_id,
                    error=f"{type(e).__name__}: {e}"[:200])
        log.log("cancel", request_id=request_id, reason="admin_delete", tier=t.tier)
        return {"ok": True, "request_id": request_id}

    # ---------------- engine passthrough (unqueued) ----------------
    @app.get("/v1/models")
    async def models():
        try:
            r = await state["client"].get(cfg.engine_base + "/v1/models", timeout=10.0)
        except Exception as e:  # noqa: BLE001 - always a JSON error
            return _err(502, "engine_unreachable", str(e))
        return Response(r.content, r.status_code,
                        media_type=r.headers.get("content-type", "application/json"))

    # ---------------- queued forwarding ----------------
    async def _persist_failed(task: Task, error: str) -> None:
        """Persistence is best-effort; complete() runs in `finally` (B3)."""
        try:
            await store.mark_failed(task.request_id, error)
        except Exception as e:  # noqa: BLE001
            log.log("fail", request_id=task.request_id, stage="persist",
                    error=f"{type(e).__name__}: {e}"[:200])
        finally:
            await sched.complete(task, ok=False, stats=None)

    async def _persist_completed(task: Task, stats: dict | None = None) -> None:
        try:
            await store.mark_completed(task.request_id, time.time())
        except Exception as e:  # noqa: BLE001
            metrics.inc("pacer_stream_errors_total", {"stage": "finalize"})
            log.log("fail", request_id=task.request_id, stage="finalize",
                    error=f"{type(e).__name__}: {e}"[:200])
        finally:
            await sched.complete(task, ok=True, stats=stats)

    async def _fail(task: Task, stage: str, error: str, *, status: int = 502,
                    type_: str = "engine_unreachable",
                    metrics_stage: str | None = None) -> Response:
        """Log + persist + release the slot exactly once, then JSON error."""
        if metrics_stage:
            metrics.inc("pacer_stream_errors_total", {"stage": metrics_stage})
        await _persist_failed(task, error)
        log.log("fail", request_id=task.request_id, stage=stage,
                error=error[:200])
        return _err(status, type_, error)

    async def forward(task: Task, body_json: dict) -> Response:
        client: httpx.AsyncClient = state["client"]
        # M1: httpx.Headers is case-insensitive; assigning deletes any
        # same-name variant, so the engine sees exactly ONE priority header.
        headers = httpx.Headers(task.headers)
        headers["x-vllm-priority"] = str(task.tier)   # R5: engine priority hint
        stream = bool(body_json.get("stream"))
        # E122: release -> forward() is the delay that used to reach 180 s
        # silently (released, DB written, nothing forwarded, engine idle).
        started = time.monotonic()
        release_mono = task.release_mono or started
        delay_ms = max(0.0, (started - release_mono) * 1000.0)
        task.forward_start_mono = started
        metrics.observe("pacer_forward_start_delay_ms", delay_ms)
        reclaimed = (task.state != "released"
                     or not sched.is_inflight(task.request_id))
        if delay_ms >= forward_stall_ms or reclaimed:
            log.log("warn", code="release_forward_delay",
                    request_id=task.request_id, delay_ms=round(delay_ms, 1),
                    limit_ms=round(forward_stall_ms, 1), reclaimed=reclaimed)
        if reclaimed:
            # The E122 watchdog already failed this task and freed its slot;
            # never touch the engine or account for it twice.
            metrics.inc("pacer_forward_stalls_total", {"stage": "late_forward"})
            log.log("fail", request_id=task.request_id, stage="forward_stall",
                    error=f"slot reclaimed after {delay_ms / 1000:.1f}s "
                          f"without forward_start")
            return _err(504, "forward_stall",
                        f"request {task.request_id} stalled for "
                        f"{delay_ms / 1000:.1f}s before forwarding")
        try:
            req = client.build_request("POST", cfg.engine_base + task.path,
                                       content=task.body, headers=headers)
            resp = await client.send(req, stream=True)
        except httpx.HTTPError as e:
            return await _fail(task, "connect", f"upstream_connect: {e}",
                               status=502, type_="engine_unreachable")
        except Exception as e:  # noqa: BLE001 - M12: never leak the slot
            return await _fail(task, "connect",
                               f"internal_connect: {type(e).__name__}: {e}",
                               status=500, type_="internal_error")
        resp_ct = resp.headers.get("content-type", "application/json")
        try:
            if resp.status_code >= 400:
                try:
                    content = await resp.aread()
                except Exception:  # noqa: BLE001 - still return an error body
                    content = json.dumps({"error": {
                        "type": "upstream_error",
                        "message": f"engine returned {resp.status_code}"}}).encode()
                try:
                    await resp.aclose()
                except Exception:  # noqa: BLE001
                    pass
                await _persist_failed(task, f"engine_{resp.status_code}")
                log.log("fail", request_id=task.request_id, stage="engine_status",
                        status=resp.status_code)
                return Response(content, resp.status_code, media_type=resp_ct)
            if not stream:
                try:
                    content = await resp.aread()
                except Exception as e:  # noqa: BLE001 - M6: explicit 502
                    try:
                        await resp.aclose()
                    except Exception:  # noqa: BLE001
                        pass
                    return await _fail(
                        task, "stream",
                        f"upstream_read: {type(e).__name__}: {e}",
                        status=502, type_="upstream_stream_error",
                        metrics_stage="stream")
                try:
                    await resp.aclose()
                except Exception:  # noqa: BLE001
                    pass
                await _persist_completed(task, stats=None)
                log.log("complete", request_id=task.request_id, stream=False)
                return Response(content, resp.status_code, media_type=resp_ct)
        except Exception as e:  # noqa: BLE001 - M12: JSON 500 + slot released
            try:
                await resp.aclose()
            except Exception:  # noqa: BLE001
                pass
            return await _fail(task, "stream",
                               f"internal: {type(e).__name__}: {e}",
                               status=500, type_="internal_error",
                               metrics_stage="stream")

        async def finalize(ok: bool, first, out_tokens: int,
                           error: str | None = None) -> None:
            """Accounting after a stream ends. MUST run detached: Starlette
            cancels the response task group when the client closes the
            connection right after [DONE] (Node/undici does), and a finally
            block inside the generator would then be cancelled mid-flight,
            leaking the in-flight slot (found via T9).

            P1/M4: a generator that ends without a completed upstream stream
            and without a transport error means the *client* closed after it
            already received content.  That is a cancellation, not an engine
            failure: it is recorded as `cancelled(client_closed)` so the
            failure-rate metric stops lying about healthy clients.
            """
            try:
                await resp.aclose()
            except Exception:  # noqa: BLE001
                pass
            e2e = time.monotonic() - release_mono
            stats = None
            if first is not None:
                stats = {"ttft": first - release_mono, "e2e": e2e,
                         "out_tokens": out_tokens}
                if out_tokens > 1:
                    stats["tpot"] = (e2e - (first - release_mono)) / (out_tokens - 1)
            served = out_tokens or task.served_tokens
            client_closed = (not ok) and error is None and served > 0
            outcome = None
            if client_closed:
                task.cancel_reason = "client_closed"
                outcome = "cancelled"
            # B3: persistence failures must never skip complete().
            try:
                if ok:
                    await store.mark_completed(task.request_id, time.time())
                elif client_closed:
                    await store.mark_cancelled(task.request_id, "client_closed")
                else:
                    await store.mark_failed(
                        task.request_id, (error or "stream_ended_early")[:300])
            except Exception as e:  # noqa: BLE001
                metrics.inc("pacer_stream_errors_total", {"stage": "finalize"})
                log.log("fail", request_id=task.request_id, stage="finalize",
                        error=f"{type(e).__name__}: {e}"[:200])
            finally:
                await sched.complete(task, ok=ok, stats=stats, outcome=outcome)
            fields = {"request_id": task.request_id, "stream": True,
                      "e2e_ms": round(e2e * 1000, 1), "out_tokens": out_tokens}
            if client_closed:
                fields.update(reason="client_closed", served_tokens=served,
                              stage="stream")
                log.log("cancel", **fields)
                return
            if not ok:
                fields["stage"] = "stream"
                fields["error"] = (error or "stream_ended_early")[:200]
            log.log("complete" if ok else "fail", **fields)

        async def gen():
            first = None
            out_tokens = 0
            ok = False
            err: str | None = None
            try:
                async for chunk in resp.aiter_raw():
                    now = time.monotonic()
                    if first is None:
                        first = now
                        task.first_byte_mono = now
                        ttft = first - release_mono
                        log.log("first_byte", request_id=task.request_id,
                                ttft_ms=round(ttft * 1000, 1))
                        try:
                            await store.mark_first_byte(task.request_id, time.time())
                        except Exception as e:  # noqa: BLE001 - never delay data
                            log.log("warn", code="mark_first_byte_failed",
                                    request_id=task.request_id,
                                    error=f"{type(e).__name__}: {e}"[:200])
                    m = USAGE_RE.search(chunk)
                    if m:
                        out_tokens = int(m.group(1))
                    elif CONTENT_RE.search(chunk):
                        task.served_tokens += 1    # feeds the ETA estimator
                    yield chunk
                ok = True
            except Exception as e:  # noqa: BLE001 - never hang the client
                # M6: a truncated upstream stream must not look like success.
                err = f"{type(e).__name__}: {e}"
                metrics.inc("pacer_stream_errors_total", {"stage": "stream"})
                log.log("stream_error", request_id=task.request_id,
                        stage="stream", error=err[:200])
                frame = ("data: " + json.dumps({"error": {
                    "type": "upstream_stream_error",
                    "message": err[:200]}}, ensure_ascii=False) + "\n\n").encode()
                try:
                    yield frame
                    yield b"data: [DONE]\n\n"
                except Exception:  # noqa: BLE001 - client is gone
                    pass
            finally:
                f = asyncio.ensure_future(finalize(ok, first, out_tokens, err))
                finalizers.add(f)
                f.add_done_callback(_finalizer_done)

        hdrs = {k: v for k, v in resp.headers.items()
                if k.lower() not in HOP_BY_HOP and k.lower() != "content-length"}
        hdrs["Cache-Control"] = "no-cache"
        hdrs["X-Pacer-Request-Id"] = task.request_id
        return StreamingResponse(gen(), status_code=resp.status_code,
                                 headers=hdrs, media_type=resp_ct)

    def _finalizer_done(fut) -> None:
        finalizers.discard(fut)
        if fut.cancelled():
            return
        exc = fut.exception()          # B3: never leave a silent orphan task
        if exc is not None:
            metrics.inc("pacer_accounting_violations_total",
                        {"reason": "finalizer_error"})
            log.log("finalizer_error", error=f"{type(exc).__name__}: {exc}"[:200])

    async def queue_timeout(task: Task, body_json: dict) -> Response:
        """M5: server-side deadline for a queued request."""
        if not await sched.cancel(task, reason="queue_timeout"):
            # lost the race to the release loop -> the slot is ours, forward it
            return await forward(task, body_json)
        waited = time.monotonic() - task.enqueue_ts
        try:
            # M2/M7: cancelled (retryable), not failed: the request never ran.
            await store.mark_cancelled(task.request_id, "queue_timeout")
        except Exception as e:  # noqa: BLE001
            log.log("fail", request_id=task.request_id, stage="persist",
                    error=f"{type(e).__name__}: {e}"[:200])
        # pacer_cancelled_total{reason="queue_timeout"} is counted by cancel()
        metrics.set_gauge("pacer_oldest_queue_wait_seconds",
                          sched.oldest_wait_seconds())
        log.log("queue_timeout", request_id=task.request_id, tier=task.tier,
                waited_s=round(waited, 2),
                max_queue_wait_seconds=cfg.max_queue_wait_seconds)
        log.log("cancel", request_id=task.request_id, reason="queue_timeout",
                tier=task.tier, waited_s=round(waited, 2))
        retry_after = max(1, int(round(cfg.queue_retry_after_seconds)))
        return _err(503, "queue_timeout",
                    f"queued longer than PACER_MAX_QUEUE_WAIT_SECONDS "
                    f"({cfg.max_queue_wait_seconds}s)",
                    headers={"Retry-After": str(retry_after),
                             "X-Pacer-Request-Id": task.request_id},
                    retry_after=retry_after,
                    waited_seconds=round(waited, 2),
                    max_queue_wait_seconds=cfg.max_queue_wait_seconds)

    async def wait_and_forward(request: Request, task: Task, body_json: dict):
        if task.released.is_set():            # immediate release / lost race
            return await forward(task, body_json)
        deadline = task.enqueue_ts + cfg.max_queue_wait_seconds
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return await queue_timeout(task, body_json)
            # E122: bounded supervision.  Never await a helper whose
            # cancellation may have been swallowed by is_disconnected().
            outcome = await supervise_release_or_disconnect(
                request, task, remaining, log)
            if task.released.is_set():
                # B1: release always wins, even if the client vanished in
                # the same instant - the slot is already ours, forward it.
                return await forward(task, body_json)
            if "disconnect" in outcome:       # client left while still queued
                if await sched.cancel(task, reason="client_disconnected"):
                    try:
                        # M2/M7: a queued task that never ran is cancelled,
                        # not failed (and stays retryable with the same id).
                        await store.mark_cancelled(
                            task.request_id, "client_disconnected_while_queued")
                    except Exception as e:  # noqa: BLE001
                        log.log("fail", request_id=task.request_id,
                                stage="persist",
                                error=f"{type(e).__name__}: {e}"[:200])
                    log.log("cancel", request_id=task.request_id,
                            reason="client_disconnected_while_queued",
                            tier=task.tier)
                    return Response(status_code=499)
                return await forward(task, body_json)
            return await queue_timeout(task, body_json)

    async def queued_call(request: Request) -> Response:
        path = request.url.path
        # M3: reject oversized bodies BEFORE reading them into memory.
        cl = request.headers.get("content-length")
        if cl is not None:
            try:
                declared = int(cl)
            except (TypeError, ValueError):
                return _err(400, "bad_request", "invalid Content-Length header")
            if declared > cfg.max_body_bytes:
                log.log("reject", request_id=request.headers.get("x-request-id"),
                        path=path, reason="body_too_large",
                        content_length=declared,
                        max_body_bytes=cfg.max_body_bytes)
                return _err(413, "payload_too_large",
                            f"request body exceeds PACER_MAX_BODY_BYTES "
                            f"({cfg.max_body_bytes})",
                            max_body_bytes=cfg.max_body_bytes)
        body = await request.body()
        if len(body) > cfg.max_body_bytes:
            log.log("reject", request_id=request.headers.get("x-request-id"),
                    path=path, reason="body_too_large", body_bytes=len(body),
                    max_body_bytes=cfg.max_body_bytes)
            return _err(413, "payload_too_large",
                        f"request body exceeds PACER_MAX_BODY_BYTES "
                        f"({cfg.max_body_bytes})",
                        max_body_bytes=cfg.max_body_bytes)
        try:
            body_json = json.loads(body)
            if not isinstance(body_json, dict):
                raise ValueError("not an object")
        except Exception:
            return _err(400, "bad_request", "request body must be a JSON object")
        rid = request.headers.get("x-request-id") or uuid.uuid4().hex
        try:
            tier = determine_tier(cfg, request.headers, body_json)
        except ValueError as e:
            return _err(400, "bad_priority", str(e))
        fwd_headers = {k: v for k, v in request.headers.items()
                       if k.lower() not in STRIP_REQUEST}
        # M3: credentials keep flowing to the engine (in memory) but are never
        # written to SQLite.
        persisted_headers = {k: v for k, v in fwd_headers.items()
                             if k.lower() not in PERSIST_STRIP}
        headers_json = json.dumps(persisted_headers, ensure_ascii=False)
        task: Task | None = None
        attempt = 1
        try:
            max_tokens = int(body_json.get("max_tokens")
                             or body_json.get("max_completion_tokens") or 2048)
            existing = await store.get(rid)
            if existing is not None:
                prev_status = existing["status"]
                t = sched.get_task(rid)
                if prev_status == "queued" and t is not None and t.recovered:
                    await sched.reattach(t, path, body, fwd_headers, max_tokens,
                                         est_tokens=estimate_tokens(body_json))
                    await store.update_payload(rid, path, body, headers_json,
                                               time.time())
                    log.log("reattach", request_id=rid, tier=t.tier)
                    return await wait_and_forward(request, t, body_json)
                # M2: a *terminal* row must not poison the idempotency key
                # forever.  `completed` is a real duplicate (409); failed /
                # orphaned / cancelled mean the request never produced a
                # result, so the same key is retried as a new attempt (the
                # attempt counter is persisted and exposed by /queue/status).
                live = (t is not None and t.state in ("queued", "released")) \
                    or sched.is_inflight(rid) or prev_status == "released"
                if prev_status in RETRYABLE_STATUSES and not live:
                    attempt = int(existing.get("attempt") or 1) + 1
                    try:
                        await store.delete(rid)
                    except Exception as e:  # noqa: BLE001 - keep the old row
                        log.log("fail", request_id=rid, stage="persist",
                                error=f"{type(e).__name__}: {e}"[:200])
                        return _err(409, "duplicate_request_id",
                                    f"request_id {rid} could not be retried",
                                    existing_status=prev_status)
                    log.log("retry", request_id=rid, previous_status=prev_status,
                            attempt=attempt)
                else:
                    return _err(409, "duplicate_request_id",
                                f"request_id {rid} already submitted",
                                existing_status=prev_status,
                                existing_attempt=int(existing.get("attempt") or 1))

            est = estimate_tokens(body_json)
            task = Task(request_id=rid, tier=tier, path=path, body=body,
                        headers=fwd_headers, max_tokens=max_tokens,
                        attempt=attempt, est_tokens=est)
            try:
                await store.insert(task, headers_json)
            except aiosqlite.IntegrityError:
                return _err(409, "duplicate_request_id",
                            f"request_id {rid} already submitted",
                            existing_status="queued")
            log.log("enqueue", request_id=rid, tier=tier, est_tokens=est,
                    stream=bool(body_json.get("stream")), attempt=attempt)
            await sched.submit(task)
            return await wait_and_forward(request, task, body_json)
        except Exception as e:  # noqa: BLE001 - M12: JSON 500 + slot released
            log.log("fail", request_id=rid, stage="internal",
                    error=f"{type(e).__name__}: {e}"[:200])
            try:
                await store.mark_failed(rid, f"internal: {type(e).__name__}: {e}")
            except Exception:  # noqa: BLE001
                pass
            if task is not None:
                if sched.is_inflight(rid):
                    await sched.complete(task, ok=False, stats=None)
                elif task.state == "queued":
                    await sched.cancel(task, reason="internal_error")
            metrics.inc("pacer_internal_errors_total")
            return _err(500, "internal_error", f"{type(e).__name__}: {e}")

    app.post("/v1/chat/completions")(queued_call)
    app.post("/v1/completions")(queued_call)

    @app.exception_handler(Exception)
    async def _unhandled(request: Request, exc: Exception) -> JSONResponse:
        # M12: last-resort JSON error body instead of Starlette plain-text 500.
        log.log("fail", stage="internal", path=request.url.path,
                error=f"{type(exc).__name__}: {exc}"[:200])
        metrics.inc("pacer_internal_errors_total")
        return _err(500, "internal_error", f"{type(exc).__name__}: {exc}")

    return app
