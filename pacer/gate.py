"""KV-cache hysteresis gate: polls engine /metrics, closes/opens release gate."""
from __future__ import annotations

import asyncio
import re
import time

import httpx

_KV_RE = re.compile(r"^vllm:kv_cache_usage_perc\{[^}]*\}\s+([0-9.eE+-]+)\s*$", re.M)


class KvGate:
    """Hysteresis: close above kv_high, reopen below kv_low.

    If the engine /metrics endpoint is unreachable the gate degrades to
    'concurrency-cap only' mode (forced open) with a warning; it never
    blocks service in that state.
    """

    def __init__(self, cfg, client: httpx.AsyncClient, scheduler, metrics, log,
                 cold=None):
        self.cfg = cfg
        self._client = client
        self._sched = scheduler
        self.metrics = metrics
        self.log = log
        # E127/S4: prefix-cache observer fed from the same scrape (the gate loop
        # already polls /metrics every PACER_KV_POLL_SECONDS).
        self.cold = cold
        self.open = True
        self.kv = 0.0
        self.degraded = False
        self.last_error: str | None = None
        # M9: readiness uses the age of the last poll attempt as the gate
        # loop's heartbeat (a failed poll still proves the loop is alive).
        self.last_poll_mono = time.monotonic()
        # M8: publish the initial valve state immediately.  `_set_open()` only
        # writes on a transition, so before this `pacer_gate_open` had no
        # series at all and "gate open" was indistinguishable from "no data".
        self.metrics.set_gauge("pacer_gate_open", 1)
        self.metrics.set_gauge("pacer_kv_usage_perc", self.kv)
        self.metrics.set_gauge("pacer_kv_degraded", 0)

    def poll_age_ms(self) -> float | None:
        if not self.last_poll_mono:
            return None
        return round((time.monotonic() - self.last_poll_mono) * 1000.0, 1)

    def _set_open(self, open_: bool, reason: str) -> None:
        if self.open == open_:
            return
        self.open = open_
        state = "open" if open_ else "closed"
        self.metrics.set_gauge("pacer_gate_open", 1 if open_ else 0)
        self.metrics.inc("pacer_gate_transitions_total", {"to": state})
        self.log.log("gate_open" if open_ else "gate_close",
                     kv=round(self.kv, 4), kv_high=self.cfg.kv_high,
                     kv_low=self.cfg.kv_low, reason=reason)
        self._sched.set_gate(open_)

    async def poll_once(self) -> None:
        try:
            await self._poll_once()
        finally:
            self.last_poll_mono = time.monotonic()

    async def _poll_once(self) -> None:
        try:
            r = await self._client.get(self.cfg.engine_base + "/metrics", timeout=5.0)
            if r.status_code == 200 and self.cold is not None:
                # E127/S4: same scrape, one extra consumer.  A prefix-cache
                # collapse (many distinct prompts) is invisible to the KV valve
                # but turns the engine prefill-bound, so the in-flight cap has
                # to follow it.
                self.cold.observe(r.text)
            m = _KV_RE.search(r.text) if r.status_code == 200 else None
            if m is None:
                raise ValueError(f"bad metrics response (status={r.status_code})")
            kv = float(m.group(1))
        except Exception as e:  # noqa: BLE001 - degrade, never block
            self.last_error = str(e)[:200]
            if not self.degraded:
                self.degraded = True
                self.log.log("gate_degraded", reason=self.last_error,
                             detail="engine /metrics unreachable; "
                                    "safety valve degraded to concurrency-cap only")
            self.metrics.set_gauge("pacer_kv_degraded", 1)
            self._set_open(True, reason="degraded")
            return
        if self.degraded:
            self.log.log("gate_recovered", kv=round(kv, 4))
        self.degraded = False
        self.kv = kv
        self.metrics.set_gauge("pacer_kv_degraded", 0)
        self.metrics.set_gauge("pacer_kv_usage_perc", kv)
        if self.open and kv > self.cfg.kv_high:
            self._set_open(False, reason=f"kv {kv:.4f} > kv_high {self.cfg.kv_high}")
        elif not self.open and kv < self.cfg.kv_low:
            self._set_open(True, reason=f"kv {kv:.4f} < kv_low {self.cfg.kv_low}")

    async def run(self) -> None:
        while True:
            try:
                await self.poll_once()
            except Exception as e:  # noqa: BLE001 - the poller must never die
                self.log.log("gate_poll_error", error=str(e)[:200])
            await asyncio.sleep(self.cfg.kv_poll_seconds)
