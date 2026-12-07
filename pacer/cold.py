"""E127/S4: cold-prefix detection from the engine's prefix-cache counters.

Why this module exists
----------------------
S4 (`runs/b-moe-20261117/d26_meeting_burst.md`) put 50 *distinct* 8K documents
through the full chain.  The 50 unique prefixes (50 x ~9.4K = 470K tokens) do
not fit the 278K KV pool, so prefix reuse collapsed from 96.66% (E118) to
24.91% and the engine switched from decode-bound to **prefill-bound**:

* prefill mean 2 395 ms (x9.9 vs E118), decode mean 14 711 ms;
* engine `num_requests_waiting` peaked at **6** (222/1,101 samples, 282.9 s
  cumulative) even though Pacer held `in_flight = 16`;
* 16 concurrent cold prefills no longer fit one scheduling step, so the extra
  in-flight requests were simply parked *inside* the engine - Pacer's slot cap
  cannot see or bound that queue.

Pacer therefore samples the engine `/metrics` prefix counters on the existing
gate poll (every `PACER_KV_POLL_SECONDS`, 2 s by default), keeps a rolling
window (`PACER_COLD_WINDOW_SECONDS`, 60 s) and, when the hit rate stays below
`PACER_COLD_HIT_THRESHOLD` (0.60) for `PACER_COLD_WINDOWS` (2) consecutive
windows, lowers the in-flight cap to `PACER_COLD_MAX_IN_FLIGHT` (12 - the E120
compromise that keeps waiting at 0).  Recovery needs the mirror condition:
above `PACER_COLD_HIT_RECOVER` (0.80) for the same number of windows.

Debounce
--------
The hysteresis band `[threshold, recover]` *resets* both streaks, so a hit rate
that jitters around the thresholds (0.55/0.65, 0.4/0.7 per window) can never
accumulate the required consecutive windows - the mode does not flap.

Hot paths are untouched: without the counters (older engine / mock engine) the
monitor stays `unavailable` and Pacer behaves exactly as before.

E129 addendum (drain-gate)
--------------------------
The same 2 s scrape also carries `vllm:num_requests_waiting` and
`vllm:num_requests_running`.  E128 proved the cap is *not* what makes the
engine park requests (cap 16 -> waiting 0.39, cap 12 -> 0.41): the engine parks
whatever does not fit one prefill step (mnbt 8192, one 8-9K cold document eats a
whole step).  So the fix cannot be a smaller cap; the release rhythm itself has
to follow the engine's prefill drain.  The monitor therefore publishes the
hardest possible signal - `engine_waiting` - to the scheduler through
`on_sample(...)`, once per poll, and `queueing.Scheduler` holds new releases
while the engine still reports parked requests (see `_drain_blocks`).
"""
from __future__ import annotations

import collections
import re
import time

# Counters exposed by vLLM 0.31 (`vllm:prefix_cache_*_total`,
# `vllm:prompt_tokens_total`).  Both the labelled and the bare exposition forms
# are accepted, and several label sets are summed (multi-engine exposition).
_HITS = "prefix_cache_hits_total"
_QUERIES = "prefix_cache_queries_total"
_PROMPT_TOKENS = "prompt_tokens_total"
# vLLM 0.31 also breaks prompt tokens down by source.  D26 proves why that
# matters: `prompt_tokens_total` 11,244,109 = local_compute 7,258,045 +
# local_cache_hit 3,986,064, i.e. the plain counter counts *cached* prompt tokens
# too, so its delta is an arrival rate, not a prefill-compute rate.  When the
# breakdown exists we use `source="local_compute"` (the tokens really computed);
# otherwise we approximate it as `prompt_tokens_total x (1 - hit_rate)`.
_PROMPT_BY_SOURCE = "prompt_tokens_by_source_total"
_PROMPT_COMPUTE_LABEL = ("source", "local_compute")
# E129 drain-gate: the engine's own queue, read from the very same scrape.  These
# are vLLM 0.31 gauges (`num_requests_waiting` is the parked-request count that
# E127/E128 measured at 0.39-0.41 mean under a cold burst).  A missing series
# (older engine) leaves the drain-gate fail-open, never blocking.
_WAITING = "num_requests_waiting"
_RUNNING = "num_requests_running"

_COUNTER_RE = {
    name: re.compile(rf"^vllm:{name}(?:\{{[^}}]*\}})?\s+([0-9.eE+-]+)\s*$", re.M)
    for name in (_HITS, _QUERIES, _PROMPT_TOKENS, _PROMPT_BY_SOURCE,
                 _WAITING, _RUNNING)
}

# EWMA weight for the measured prefill rate (tokens/s); 0.6/0.4 matches the
# blend used for the decode EWMAs in queueing.py.
PREFILL_EWMA_ALPHA = 0.4
# A delta measured over a shorter interval than this is too noisy to use
# (two polls of the same scrape can be <50 ms apart).
MIN_RATE_DT_S = 0.05
# Without a measured rate the cold ETA uses this prior (tokens/s of *computed*
# prefill work).  Derived from S4: 7,258,045 `local_compute` prompt tokens over
# the 1,368.8 s busy window = ~5.3K tok/s; the prior is set below that so a cold
# ETA errs on the pessimistic side while the engine has not finished anything
# yet (a cold burst's first seconds have no completed prefill to measure).
PREFILL_RATE_PRIOR = 3000.0


def counter_value(text: str, name: str) -> float | None:
    """Sum one vLLM counter over every label set; None when not exposed."""
    pat = _COUNTER_RE.get(name)
    if pat is None or not text:
        return None
    total = None
    for m in pat.finditer(text):
        try:
            v = float(m.group(1))
        except ValueError:
            continue
        total = v if total is None else total + v
    return total


def counter_value_with_label(text: str, name: str,
                             label: tuple[str, str]) -> float | None:
    """Sum one counter over the series carrying `label=(k, v)` exactly."""
    pat = _COUNTER_RE.get(name)
    if pat is None or not text:
        return None
    want = f'{label[0]}="{label[1]}"'
    total = None
    for line in text.splitlines():
        if not pat.match(line):
            continue
        head = line.split("}", 1)[0]
        if want not in head.split("{", 1)[-1]:
            continue
        try:
            v = float(line.rsplit(" ", 1)[1])
        except (ValueError, IndexError):
            continue
        total = v if total is None else total + v
    return total


class ColdPrefixMonitor:
    """Rolling prefix-hit-rate detector with hysteresis + prefill-rate EWMA.

    One instance per process; fed by the gate poll loop (it already scrapes
    `/metrics` every `PACER_KV_POLL_SECONDS`) and wired to the scheduler through
    `on_change(cold, hit_rate, prefill_rate, cold_max)`, so `queueing.py` stays
    free of HTTP/parsing concerns.
    """

    def __init__(self, cfg, log, metrics, on_change=None, on_sample=None):
        self.log = log
        self.metrics = metrics
        self._on_change = on_change
        # E129: per-poll sample callback `(hit_rate, prefill_rate, waiting,
        # running, now)`.  Once per gate poll; the scheduler keeps the live
        # mirrors (`/queue/status` + cold ETA) and the drain state machine from
        # it, so there is still exactly ONE `/metrics` consumer.
        self._on_sample = on_sample
        self.enabled = bool(getattr(cfg, "cold_adapt_enabled", True))
        self.threshold = float(getattr(cfg, "cold_hit_threshold", 0.60))
        self.recover = float(getattr(cfg, "cold_hit_recover", 0.80))
        self.cold_max = max(1, int(getattr(cfg, "cold_max_in_flight", 12)))
        self.window = max(0.1, float(getattr(cfg, "cold_window_seconds", 60.0)))
        self.windows_needed = max(1, int(getattr(cfg, "cold_windows", 2)))
        self.configured_max = max(1, int(getattr(cfg, "max_in_flight", 12)))

        self.cold = False
        self.hit_rate = 0.0
        self.prefill_rate = 0.0
        self.available = False
        # E129: latest engine queue snapshot from the same scrape (None = the
        # engine does not expose it -> drain-gate stays fail-open).
        self.engine_waiting: float | None = None
        self.engine_running: float | None = None
        self.samples = 0                      # /metrics scrapes consumed
        self._samples: collections.deque = collections.deque()   # (ts, dh, dq)
        self._prev: tuple | None = None       # (hits, queries, computed, total, ts)
        self._next_eval = 0.0
        self._below = 0
        self._above = 0
        self._unavailable_logged = False

        # M8-style cold start: publish the series before the first poll.
        self.metrics.set_gauge("pacer_cold_mode", 0)
        self.metrics.set_gauge("pacer_prefix_hit_rate", 0.0)
        self.metrics.set_gauge("pacer_prefill_tokens_per_sec", 0.0)
        # The scheduler writes this too (same value); publishing it here keeps
        # the metric correct even before the first scheduler callback.
        self.metrics.set_gauge("pacer_effective_max_in_flight",
                               self.effective_max_in_flight)
        # E129: publish the engine-queue gauges before the first poll so a
        # scrape right after startup is distinguishable from "no data".
        self.metrics.set_gauge("pacer_engine_waiting", 0.0)
        self.metrics.set_gauge("pacer_engine_running", 0.0)

    # ---------------- introspection ----------------
    @property
    def effective_max_in_flight(self) -> int:
        if self.cold and self.enabled:
            return min(self.configured_max, self.cold_max)
        return self.configured_max

    def state(self) -> dict:
        return {
            "enabled": self.enabled,
            "available": self.available,
            "cold_mode": self.cold,
            "prefix_hit_rate": round(self.hit_rate, 4),
            "prefill_tokens_per_sec": round(self.prefill_rate, 1),
            "cold_hit_threshold": self.threshold,
            "cold_hit_recover": self.recover,
            "cold_max_in_flight": self.cold_max,
            "cold_window_seconds": self.window,
            "cold_windows": self.windows_needed,
            "effective_max_in_flight": self.effective_max_in_flight,
            "streak_below": self._below,
            "streak_above": self._above,
            # E129 drain-gate inputs (same scrape, no extra polling)
            "engine_waiting": self.engine_waiting,
            "engine_running": self.engine_running,
            "samples": self.samples,
        }

    # ---------------- sampling ----------------
    def observe(self, text: str, now: float | None = None) -> None:
        """Feed one `/metrics` scrape (called from the gate poll loop)."""
        now = time.monotonic() if now is None else now
        self.samples += 1
        # E129: the engine's own queue, read from the same body.  Parsed before
        # the prefix-cache early-returns so the drain-gate keeps a fresh
        # `waiting` snapshot even on engines without the cold counters.
        self.engine_waiting = counter_value(text, _WAITING)
        self.engine_running = counter_value(text, _RUNNING)
        if self.engine_waiting is not None:
            self.metrics.set_gauge("pacer_engine_waiting", self.engine_waiting)
        if self.engine_running is not None:
            self.metrics.set_gauge("pacer_engine_running", self.engine_running)
        hits = counter_value(text, _HITS)
        queries = counter_value(text, _QUERIES)
        if hits is None or queries is None:
            if not self._unavailable_logged:
                self._unavailable_logged = True
                self.log.log(
                    "warn", code="cold_metrics_unavailable",
                    detail="engine /metrics has no vllm:prefix_cache_*_total; "
                           "cold-prefix adaptation disabled (hot behaviour)")
            self._notify_sample(now)
            return
        self.available = True
        prev = self._prev
        if prev is None:
            prev_hits, prev_queries, prev_computed, prev_total = hits, queries, None, None
            dt = 0.0
        else:
            prev_hits, prev_queries, prev_computed, prev_total, prev_ts = prev
            dt = now - prev_ts
        dh = hits - prev_hits
        dq = queries - prev_queries
        if dh < 0 or dq < 0:
            # engine restarted: re-baseline, never count a negative delta
            self._prev = (hits, queries, None, None, now)
            self._notify_sample(now)
            return
        self._samples.append((now, dh, dq))
        self._prune(now)
        hr = self._window_hit_rate()
        if hr is not None:
            self.hit_rate = hr
            self.metrics.set_gauge("pacer_prefix_hit_rate", round(hr, 4))

        # Computed prefill tokens: the by-source counter when the engine has it,
        # else prompt_tokens_total's delta weighted by the current miss rate
        # (see the module docstring: prompt_tokens_total includes cached tokens).
        computed = counter_value_with_label(text, _PROMPT_BY_SOURCE,
                                            _PROMPT_COMPUTE_LABEL)
        prompt_total = counter_value(text, _PROMPT_TOKENS)
        d_computed = None
        if computed is not None and prev_computed is not None:
            d_computed = computed - prev_computed
        elif prompt_total is not None and prev_total is not None:
            d_computed = (prompt_total - prev_total) * (1.0 - self.hit_rate)
        if (d_computed is not None and d_computed >= 0
                and dt >= MIN_RATE_DT_S):
            inst = d_computed / dt
            self.prefill_rate = (inst if self.prefill_rate <= 0
                                 else (1.0 - PREFILL_EWMA_ALPHA) * self.prefill_rate
                                 + PREFILL_EWMA_ALPHA * inst)
            self.metrics.set_gauge("pacer_prefill_tokens_per_sec",
                                   round(self.prefill_rate, 1))
        self._prev = (hits, queries, computed, prompt_total, now)
        self._maybe_evaluate(now)
        # E129: after the mode decision, so a cold entry caused by this very
        # poll already sees `cold=True` together with this scrape's `waiting`.
        self._notify_sample(now)

    def _prune(self, now: float) -> None:
        cutoff = now - self.window
        while self._samples and self._samples[0][0] < cutoff:
            self._samples.popleft()

    def _window_hit_rate(self) -> float | None:
        """Token-weighted hit rate over the rolling window (None = no queries)."""
        dq = sum(s[2] for s in self._samples)
        if dq <= 0:
            return None
        dh = sum(s[1] for s in self._samples)
        return max(0.0, min(1.0, dh / dq))

    # ---------------- state machine ----------------
    def _maybe_evaluate(self, now: float) -> None:
        if not self.enabled:
            return
        if self._next_eval == 0.0:
            # First evaluation only after a full window of samples, otherwise a
            # single cold delta at startup would look like "the window".
            self._next_eval = now + self.window
            return
        if now < self._next_eval:
            return
        self._next_eval = now + self.window
        hr = self._window_hit_rate()
        if hr is None:                    # idle window: hold state, hold streaks
            return
        if not self.cold:
            if hr < self.threshold:
                self._below += 1
                self._above = 0
                if self._below >= self.windows_needed:
                    self._enter(hr)
            else:
                self._below = 0           # hysteresis band resets the streak
        else:
            if hr > self.recover:
                self._above += 1
                self._below = 0
                if self._above >= self.windows_needed:
                    self._exit(hr)
            else:
                self._above = 0

    def _enter(self, hr: float) -> None:
        self.cold = True
        self._below = 0
        self.metrics.set_gauge("pacer_cold_mode", 1)
        self.metrics.set_gauge("pacer_effective_max_in_flight",
                               self.effective_max_in_flight)
        self.metrics.inc("pacer_cold_mode_transitions_total", {"to": "on"})
        self.log.log("cold_mode_on", prefix_hit_rate=round(hr, 4),
                     threshold=self.threshold, windows=self.windows_needed,
                     window_seconds=self.window,
                     configured_max_in_flight=self.configured_max,
                     effective_max_in_flight=self.effective_max_in_flight,
                     prefill_tokens_per_sec=round(self.prefill_rate, 1))
        self._notify()

    def _exit(self, hr: float) -> None:
        self.cold = False
        self._above = 0
        self.metrics.set_gauge("pacer_cold_mode", 0)
        self.metrics.set_gauge("pacer_effective_max_in_flight",
                               self.effective_max_in_flight)
        self.metrics.inc("pacer_cold_mode_transitions_total", {"to": "off"})
        self.log.log("cold_mode_off", prefix_hit_rate=round(hr, 4),
                     recover=self.recover, windows=self.windows_needed,
                     window_seconds=self.window,
                     configured_max_in_flight=self.configured_max,
                     effective_max_in_flight=self.effective_max_in_flight,
                     prefill_tokens_per_sec=round(self.prefill_rate, 1))
        self._notify()

    def _notify(self) -> None:
        if self._on_change is None:
            return
        try:
            self._on_change(self.cold, self.hit_rate, self.prefill_rate,
                            self.cold_max)
        except Exception as e:  # noqa: BLE001 - a callback must not kill the poll
            self.log.log("loop_error", loop="cold_prefix",
                         error=f"{type(e).__name__}: {e}"[:200])

    def _notify_sample(self, now: float) -> None:
        """E129: hand one poll's (hit rate, prefill rate, engine queue) over.

        The scheduler uses it for two things that must not wait for a mode
        change: the live `/queue/status` + cold-ETA mirrors (the E128 §6.1
        frozen-field bug) and the drain-gate state machine.
        """
        if self._on_sample is None:
            return
        try:
            self._on_sample(self.hit_rate, self.prefill_rate,
                            self.engine_waiting, self.engine_running, now)
        except Exception as e:  # noqa: BLE001 - a callback must not kill the poll
            self.log.log("loop_error", loop="drain_gate",
                         error=f"{type(e).__name__}: {e}"[:200])
