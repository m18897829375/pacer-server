"""Three-tier priority queue: paced release, aging, starvation watch, ETA."""
from __future__ import annotations

import asyncio
import collections
import heapq
import itertools
import time
from dataclasses import dataclass, field

TIERS = (0, 10, 20)

# B2: loops must never die silently.  The release loop wakes at least once a
# second (its wait timeout), so a beat older than this means the loop is gone
# or wedged in an await.
LOOP_READY_MAX_AGE_S = 5.0

# E122: a released task must enter forward() quickly.  The watchdog ticks well
# below the default 5 s threshold so a stuck release is reclaimed promptly.
FORWARD_WATCHDOG_TICK_S = 0.5
FORWARD_STALL_DEFAULT_S = 5.0

# M4: rebuild the heap once stale entries outnumber live queued tasks by this
# much.  Slack keeps the amortized cost negligible for small queues while
# bounding the per-iteration work of _peek()/position() on long runs.
HEAP_SLACK = 64

# E127/S4: cold-prefix ETA defaults.  `COLD_OUT_TOKENS_PRIOR` is the output
# horizon assumed before a single completion has been measured - using
# `max_tokens` there (often a loose 4-8K upper bound) made the deep-queue ETA
# explode (S4: 330 s for a 52.7 s wait).  `COLD_PREFILL_RATE_PRIOR` is the
# fallback prompt-token ingestion rate (tokens/s) until the engine's
# `prompt_tokens_total` delta gives a measured one.
COLD_OUT_TOKENS_PRIOR = 256.0
COLD_PREFILL_RATE_PRIOR = 3000.0

# E129: cold drain-gate defaults.  E128 measured the engine `waiting` mean at
# 0.39 with cap 16 and 0.41 with cap 12, i.e. the cap is NOT what parks
# requests - the engine parks whatever does not fit one prefill step (mnbt
# 8192; one 8-9K cold document eats a whole step).  The release rhythm therefore
# follows the engine's prefill drain: while `vllm:num_requests_waiting` > 0 no
# NEW request is released (in-flight work is never interrupted), and releasing
# resumes on the first poll that reports waiting == 0, still under `pace_ms`.
DRAIN_MAX_HOLD_DEFAULT_S = 30.0   # anti-deadlock: a task is drain-held <= this
DRAIN_RECHECK_S = 0.25            # release-loop wake granularity while holding
DRAIN_STALE_MIN_S = 6.0           # telemetry older than this -> fail open
DRAIN_STALE_POLLS = 3.0           # ... or this many gate polls, if larger


@dataclass
class Task:
    request_id: str
    tier: int
    path: str
    body: bytes
    headers: dict
    max_tokens: int
    enqueue_ts: float = 0.0            # time.monotonic() at enqueue
    enqueue_wall: float = 0.0          # time.time() at enqueue
    promotions: int = 0
    initial_tier: int = 0
    state: str = "queued"              # queued | released | cancelled | done
    recovered: bool = False            # re-queued after restart; waits for reattach
    starve_warned: bool = False
    served_tokens: int = 0             # streamed content chunks so far
    first_byte_mono: float = 0.0       # monotonic ts of first streamed chunk
    release_mono: float = 0.0          # E122: monotonic ts of the release signal
    forward_start_mono: float = 0.0    # E122: monotonic ts of forward() entry
    forward_stalled: bool = False      # E122: watchdog already reclaimed it
    seq: int = 0                       # heap tiebreak (equal ts on coarse clocks)
    attempt: int = 1                   # M2: retry counter for the same request_id
    cancel_reason: str = ""            # M7/M4: why the task ended as cancelled
    # E127/S4: estimated prompt tokens (proxy.estimate_tokens at enqueue).  Only
    # the cold-prefix ETA needs it: prefill_est = tokens*(1-hit)/prefill_rate.
    est_tokens: int = 0
    released: asyncio.Event = field(default_factory=asyncio.Event)

    def __post_init__(self):
        if not self.enqueue_ts:
            self.enqueue_ts = time.monotonic()
        if not self.enqueue_wall:
            self.enqueue_wall = time.time()
        if not self.initial_tier:
            self.initial_tier = self.tier


class Scheduler:
    """Owns the queue, the in-flight count and the paced release loop."""

    def __init__(self, cfg, log, metrics, on_release, on_forward_stall=None):
        self.cfg = cfg
        self.log = log
        self.metrics = metrics
        self.on_release = on_release    # async callback(task, mode): persistence
        # E122: async callback(task, delay_s) that persists a forward stall and
        # releases the slot (fail + complete) when forward() never started.
        self.on_forward_stall = on_forward_stall
        self._heap: list[tuple] = []    # (tier, enqueue_ts, seq, request_id)
        self._tasks: dict[str, Task] = {}
        self._seq = itertools.count()
        self.in_flight = 0
        self.last_release = 0.0
        self.gate_open = True
        self._wake = asyncio.Event()
        self._stopped = False
        self._release_times: collections.deque = collections.deque(maxlen=512)
        self._inflight: dict[str, dict] = {}
        # B2/M9: per-loop heartbeats and stall detector state
        self._beat: dict[str, float] = {"release": 0.0, "aging": 0.0}
        self._last_invariant_check = 0.0
        self._stalled = False
        self._saturated_since: float | None = None
        # EWMA seeds calibrated to the B-MoE engine (Qwen3-30B-A3B @ RTX 3090,
        # 12-way 8K/256 with distinct prompts); they are only priors - every
        # completion refines them online (0.6/0.4 blend).
        self.ewma_tpot = 0.020          # s per generated token
        self.ewma_prefill = 2.5         # s release -> first byte
        self.ewma_lifetime = 8.0        # s release -> done
        self.ewma_out_tokens = 0.0      # actual completion size (0 = unknown)
        # E127/S4: cold-prefix state.  `effective_max_in_flight` is what every
        # admission check uses; it equals the configured cap unless the cold
        # monitor lowers it.  Already-released requests are never interrupted.
        self._configured_max_in_flight = max(
            1, int(getattr(cfg, "max_in_flight", 12) or 12))
        self.cold_max_in_flight = max(
            1, int(getattr(cfg, "cold_max_in_flight", 12) or 12))
        self.cold_out_tokens_prior = float(
            getattr(cfg, "cold_out_tokens_prior", COLD_OUT_TOKENS_PRIOR)
            or COLD_OUT_TOKENS_PRIOR)
        self._effective_max_in_flight = self._configured_max_in_flight
        self.cold_mode = False
        self.cold_hit_rate = 0.0
        self.cold_prefill_rate = 0.0
        # E129: cold drain-gate ("prefill-rhythm admission").  `engine_waiting`
        # is the latest `vllm:num_requests_waiting` from the gate's /metrics
        # poll (None = engine does not expose it -> fail open, never hold).
        self.drain_gate_enabled = bool(getattr(cfg, "drain_gate_enabled", True))
        self.drain_max_hold_seconds = max(
            0.1, float(getattr(cfg, "drain_max_hold_seconds",
                               DRAIN_MAX_HOLD_DEFAULT_S)
                       or DRAIN_MAX_HOLD_DEFAULT_S))
        self.drain_waiting_threshold = max(
            0, int(getattr(cfg, "drain_waiting_threshold", 0) or 0))
        _poll = float(getattr(cfg, "kv_poll_seconds", 2.0) or 2.0)
        # A hold is only meaningful on fresh telemetry: when /metrics goes away
        # the gate degrades to "concurrency cap only" exactly like the KV valve.
        self.drain_stale_seconds = max(DRAIN_STALE_MIN_S,
                                       _poll * DRAIN_STALE_POLLS)
        self.engine_waiting: float | None = None
        self.engine_running: float | None = None
        self.engine_sample_mono = 0.0
        self.drain_hold = False
        self.drain_hold_since = 0.0
        self.drain_holds = 0
        self.drain_escapes = 0
        # M8: publish the "no traffic yet" gauges once, so a scrape right after
        # startup sees in_flight=0 / queue_depth{tier}=0 instead of no series.
        self.metrics.set_gauge("pacer_effective_max_in_flight",
                               self._effective_max_in_flight)
        self.metrics.set_gauge("pacer_drain_hold", 0)
        self.metrics.set_gauge("pacer_engine_waiting", 0.0)
        self.metrics.set_gauge("pacer_engine_running", 0.0)
        self._sync_gauges()

    # ---------------- introspection ----------------
    def get_task(self, request_id: str) -> Task | None:
        return self._tasks.get(request_id)

    def is_inflight(self, request_id: str) -> bool:
        return request_id in self._inflight

    @property
    def stalled(self) -> bool:
        return self._stalled

    @property
    def stall_seconds(self) -> float:
        return float(getattr(self.cfg, "stall_seconds", 60.0))

    @property
    def forward_stall_seconds(self) -> float:
        """E122: release -> forward() must start within this budget."""
        return float(getattr(self.cfg, "forward_stall_seconds",
                             FORWARD_STALL_DEFAULT_S))

    # ---------------- cold-prefix admission (E127/S4) ----------------
    @property
    def configured_max_in_flight(self) -> int:
        return self._configured_max_in_flight

    @property
    def effective_max_in_flight(self) -> int:
        """Admission cap actually used (configured, or the cold cap)."""
        return self._effective_max_in_flight

    @property
    def eta_model(self) -> str:
        """Which slot-time model /queue/status/{id} is currently reporting."""
        return "cold" if self.cold_mode else "hot"

    @property
    def aging_seconds(self) -> float:
        return float(getattr(self.cfg, "aging_seconds", 60.0) or 60.0)

    def apply_cold_state(self, cold: bool, hit_rate: float,
                         prefill_rate: float, cold_max: int | None = None) -> None:
        """Called by ColdPrefixMonitor when the engine's prefix hit rate moves.

        Only the admission cap changes: requests already released keep running
        (S4's waiting queue is caused by *new* cold prefills piling into the
        engine, and interrupting in-flight work would waste the prefill it has
        already computed).
        """
        if cold_max is not None:
            self.cold_max_in_flight = max(1, int(cold_max))
        try:
            hr = float(hit_rate)
        except (TypeError, ValueError):
            hr = self.cold_hit_rate
        self.cold_hit_rate = max(0.0, min(1.0, hr))
        if prefill_rate and prefill_rate > 0:
            self.cold_prefill_rate = float(prefill_rate)
        self.cold_mode = bool(cold)
        new_cap = (min(self._configured_max_in_flight, self.cold_max_in_flight)
                   if self.cold_mode else self._configured_max_in_flight)
        if new_cap != self._effective_max_in_flight:
            self._effective_max_in_flight = new_cap
            self.metrics.set_gauge("pacer_effective_max_in_flight", new_cap)
            self.log.log("effective_max_in_flight", value=new_cap,
                         configured=self._configured_max_in_flight,
                         cold_mode=self.cold_mode,
                         prefix_hit_rate=round(self.cold_hit_rate, 4),
                         in_flight=self.in_flight,
                         queue_depth=self.queue_depth())
        # E129: leaving cold mode (or the gate being switched off) must release
        # a hold immediately, otherwise the hot path would inherit a delay.
        self._update_drain_hold(time.monotonic())
        self._wake.set()

    # ---------------- E129: cold drain-gate ----------------
    def observe_engine_sample(self, hit_rate=None, prefill_rate=None,
                              waiting=None, running=None,
                              now: float | None = None) -> None:
        """One gate `/metrics` poll: live mirrors + the drain state machine.

        Called once per poll by `ColdPrefixMonitor` (same scrape as the KV
        valve - no extra polling).  Two jobs:

        1. **live mirrors** (E128 §6.1): `cold_hit_rate` / `cold_prefill_rate`
           used to be written only on a mode change, so `/queue/status`
           returned the frozen switch-time snapshot for the whole cold window
           (0.5977 / 5,781 for 1,232 s) and the cold ETA systematically
           under-estimated prefill.  They now track every poll.
        2. **drain state machine** (E128 §4): while the engine reports
           `num_requests_waiting > threshold`, new releases are held.
        """
        now = time.monotonic() if now is None else now
        if hit_rate is not None:
            try:
                self.cold_hit_rate = max(0.0, min(1.0, float(hit_rate)))
            except (TypeError, ValueError):
                pass
        if prefill_rate:
            try:
                if float(prefill_rate) > 0:
                    self.cold_prefill_rate = float(prefill_rate)
            except (TypeError, ValueError):
                pass
        if waiting is not None:
            try:
                self.engine_waiting = float(waiting)
                self.metrics.set_gauge("pacer_engine_waiting", self.engine_waiting)
            except (TypeError, ValueError):
                self.engine_waiting = None
        if running is not None:
            try:
                self.engine_running = float(running)
                self.metrics.set_gauge("pacer_engine_running", self.engine_running)
            except (TypeError, ValueError):
                pass
        self.engine_sample_mono = now
        self._update_drain_hold(now)

    def _update_drain_hold(self, now: float) -> None:
        """Arm / disarm the hold from the latest engine-queue snapshot."""
        if not self.drain_gate_enabled:
            if self.drain_hold:
                self._end_drain_hold(now, reason="disabled")
            return
        if not self.cold_mode:
            # Hot mode must behave exactly as before the drain-gate existed.
            if self.drain_hold:
                self._end_drain_hold(now, reason="hot_mode")
            return
        if self.engine_waiting is None:
            if self.drain_hold:
                self._end_drain_hold(now, reason="no_engine_waiting")
            return
        # Only fresh telemetry may arm a hold (a mode change can arrive with an
        # older sample; poll loss must never freeze releases).
        if (self.engine_sample_mono
                and now - self.engine_sample_mono > self.drain_stale_seconds):
            if self.drain_hold:
                self._end_drain_hold(
                    now, reason="stale_sample",
                    sample_age_s=round(now - self.engine_sample_mono, 1))
            return
        want = self.engine_waiting > float(self.drain_waiting_threshold)
        if want and not self.drain_hold:
            self._start_drain_hold(now)
        elif not want and self.drain_hold:
            # waiting == 0 on this poll -> resume (the spec's "one poll" rule:
            # a single zero sample is enough, the hold is re-armed by the next
            # sample that shows a parked request again).
            self._end_drain_hold(now, reason="engine_waiting_zero")

    def _start_drain_hold(self, now: float) -> None:
        self.drain_hold = True
        self.drain_hold_since = now
        self.drain_holds += 1
        self.metrics.set_gauge("pacer_drain_hold", 1)
        self.log.log("drain_hold_start",
                     engine_waiting=self.engine_waiting,
                     engine_running=self.engine_running,
                     drain_waiting_threshold=self.drain_waiting_threshold,
                     cold_mode=self.cold_mode,
                     effective_max_in_flight=self._effective_max_in_flight,
                     in_flight=self.in_flight,
                     queue_depth=self.queue_depth())

    def _end_drain_hold(self, now: float, reason: str, **fields) -> None:
        held = max(0.0, now - self.drain_hold_since)
        self.drain_hold = False
        self.drain_hold_since = 0.0
        self.metrics.set_gauge("pacer_drain_hold", 0)
        if held > 0:
            self.metrics.inc("pacer_drain_hold_seconds_total",
                             value=round(held, 3))
        self.log.log("drain_hold_end", reason=reason,
                     engine_waiting=self.engine_waiting,
                     engine_running=self.engine_running,
                     held_seconds=round(held, 3),
                     in_flight=self.in_flight,
                     queue_depth=self.queue_depth(), **fields)
        # A resumed release must not wait for the loop's next tick.
        self._wake.set()

    def _escape_drain_hold(self, task: Task, now: float, held_s: float) -> None:
        """Anti-deadlock: one forced release, then the hold may block again."""
        self.drain_escapes += 1
        # Restart the hold clock: at most `drain_max_hold_seconds` of zero
        # releases, then one release is guaranteed, and the next escape is at
        # least another full window away.
        self.drain_hold_since = now
        self.metrics.inc("pacer_drain_hold_escapes_total")
        self.log.log("drain_hold_escape", request_id=task.request_id,
                     tier=task.tier,
                     waited_s=round(now - task.enqueue_ts, 1),
                     held_s=round(held_s, 1),
                     max_hold_seconds=self.drain_max_hold_seconds,
                     engine_waiting=self.engine_waiting,
                     engine_running=self.engine_running,
                     position=self.position(task.request_id),
                     in_flight=self.in_flight,
                     queue_depth=self.queue_depth())

    def _drain_blocks(self, task: Task, now: float | None = None) -> bool:
        """True when the cold drain-gate must hold this release back.

        Order of precedence (E129 spec): **aging > drain-gate > escape**.  A
        promoted task - or one that already passed `PACER_AGING_SECONDS` and
        whose promotion the 1 s aging loop has not applied yet - is released
        even while the engine still reports parked requests.  Otherwise a task
        may be held by the gate for at most `PACER_DRAIN_MAX_HOLD_SECONDS`;
        that timer runs from `max(enqueue, hold start)`, i.e. it measures *time
        held by the gate*, not total queue wait (E128's mean queue wait is
        already 42 s under a cold burst, so a total-wait reading would bypass
        the gate for essentially every head and make it inert).
        """
        if not self.drain_hold:
            return False
        now = time.monotonic() if now is None else now
        # Fail open on dead telemetry: never hold on a sample we cannot trust.
        if (self.engine_sample_mono
                and now - self.engine_sample_mono > self.drain_stale_seconds):
            self._end_drain_hold(
                now, reason="stale_sample",
                sample_age_s=round(now - self.engine_sample_mono, 1))
            return False
        # aging outranks the drain-gate
        if task.promotions > 0 or now - task.enqueue_ts >= self.aging_seconds:
            return False
        held = now - max(task.enqueue_ts, self.drain_hold_since)
        if held >= self.drain_max_hold_seconds:
            self._escape_drain_hold(task, now, held)
            return False
        return True

    def drain_state(self) -> dict:
        return {
            "enabled": self.drain_gate_enabled,
            "holding": self.drain_hold,
            "hold_seconds": (round(time.monotonic() - self.drain_hold_since, 2)
                             if self.drain_hold else 0.0),
            "holds_total": self.drain_holds,
            "escapes_total": self.drain_escapes,
            "max_hold_seconds": self.drain_max_hold_seconds,
            "waiting_threshold": self.drain_waiting_threshold,
            "engine_waiting": self.engine_waiting,
            "engine_running": self.engine_running,
            "sample_age_s": (round(time.monotonic() - self.engine_sample_mono, 2)
                             if self.engine_sample_mono else None),
        }

    def cold_state(self) -> dict:
        return {
            "cold_mode": self.cold_mode,
            "eta_model": self.eta_model,
            "prefix_hit_rate": round(self.cold_hit_rate, 4),
            "prefill_tokens_per_sec": round(self.cold_prefill_rate, 1),
            "max_in_flight": self._configured_max_in_flight,
            "effective_max_in_flight": self._effective_max_in_flight,
            "cold_max_in_flight": self.cold_max_in_flight,
        }

    def loop_age_ms(self, name: str) -> float | None:
        ts = self._beat.get(name) or 0.0
        if not ts:
            return None
        return round((time.monotonic() - ts) * 1000.0, 1)

    def loop_beats(self) -> dict[str, float | None]:
        return {name: self.loop_age_ms(name) for name in self._beat}

    def _peek(self):
        """Min releasable (non-recovered) queued entry; drops stale heap entries."""
        skipped = []
        try:
            while self._heap:
                entry = self._heap[0]
                tier, _, _, rid = entry
                t = self._tasks.get(rid)
                if t is None or t.state != "queued" or t.tier != tier:
                    heapq.heappop(self._heap)
                    continue
                if t.recovered:
                    skipped.append(heapq.heappop(self._heap))
                    continue
                return entry, t
            return None
        finally:
            for e in skipped:
                heapq.heappush(self._heap, e)

    def queue_depth(self) -> int:
        return sum(1 for t in self._tasks.values()
                   if t.state == "queued" and not t.recovered)

    def recovered_count(self) -> int:
        return sum(1 for t in self._tasks.values()
                   if t.state == "queued" and t.recovered)

    def depth_by_tier(self) -> dict[int, int]:
        out: dict[int, int] = {}
        for t in self._tasks.values():
            if t.state == "queued" and not t.recovered:
                out[t.tier] = out.get(t.tier, 0) + 1
        return out

    def oldest_wait_seconds(self) -> float:
        """Age of the oldest queued (non-recovered) request; M5 alarm signal."""
        oldest = 0.0
        now = time.monotonic()
        for t in self._tasks.values():
            if t.state == "queued" and not t.recovered:
                oldest = max(oldest, now - t.enqueue_ts)
        return round(oldest, 2)

    def release_rate_per_min(self) -> int:
        cutoff = time.time() - 60.0
        return sum(1 for ts in self._release_times if ts > cutoff)

    def position(self, request_id: str) -> int | None:
        t = self._tasks.get(request_id)
        if t is None or t.state != "queued" or t.recovered:
            return None
        key = (t.tier, t.enqueue_ts, t.seq)      # same total order as the heap
        ahead = sum(
            1 for o in self._tasks.values()
            if o.state == "queued" and not o.recovered
            and o.request_id != request_id
            and (o.tier, o.enqueue_ts, o.seq) < key
        )
        return ahead + 1

    def _est_total_tokens(self, task: Task) -> float:
        """Expected generation length: actual completions stop early far more
        often than they hit max_tokens, so learn the real size online."""
        if self.ewma_out_tokens > 0:
            return float(min(task.max_tokens, self.ewma_out_tokens * 1.5))
        return float(task.max_tokens)

    def _est_remaining(self, info: dict) -> float:
        """Predicted seconds until this in-flight task frees its slot.

        Once streaming, each task measures its OWN decode rate
        (elapsed / chunks served) - self-correcting under contention;
        the token horizon comes from measured completion sizes, not
        max_tokens (which is often a loose upper bound).
        """
        t: Task = info["task"]
        elapsed = time.monotonic() - info["release_mono"]
        total = self._est_total_tokens(t)
        if t.served_tokens > 5 and t.first_byte_mono:
            rate = (time.monotonic() - t.first_byte_mono) / t.served_tokens
            return max(0.2, (total - t.served_tokens) * rate)
        if t.served_tokens > 0:
            return max(0.2, (total - t.served_tokens) * self.ewma_tpot)
        return (max(0.0, self.ewma_prefill - elapsed)
                + total * self.ewma_tpot)

    def _est_total_tokens_cold(self, task: Task) -> float:
        """Output horizon for the cold ETA.

        Same learned size as the hot path, but before anything has completed the
        hot path falls back to `max_tokens` - the loose upper bound that made
        S4's deep-queue ETA 330 s for a 52.7 s wait.  Cold mode starts from a
        conservative prior instead and converges to the measured size after the
        first completion.
        """
        if self.ewma_out_tokens > 0:
            return float(min(task.max_tokens, self.ewma_out_tokens * 1.5))
        return float(min(task.max_tokens, self.cold_out_tokens_prior))

    def _cold_prefill_est(self, task: Task) -> float:
        """E127/S4: seconds of *uncached* prefill for this task's prompt.

        prefill_est = tokens x (1 - hit_rate) / prefill_rate, where
        `prefill_rate` is the engine's measured prompt-token ingestion rate
        (`vllm:prompt_tokens_total` delta / dt, EWMA).  Under a cold burst this
        is the term the hot model is blind to: it assumed every in-flight
        request was already decode-bound.
        """
        rate = self.cold_prefill_rate or 0.0
        if rate <= 0:
            rate = COLD_PREFILL_RATE_PRIOR
        tokens = float(task.est_tokens or 0)
        if tokens <= 0:
            return 0.0
        return tokens * (1.0 - self.cold_hit_rate) / rate

    def _est_remaining_cold(self, info: dict) -> float:
        """Cold-mode slot time: prefill_est + decode_est (decode stays EWMA)."""
        t: Task = info["task"]
        elapsed = time.monotonic() - info["release_mono"]
        total = self._est_total_tokens_cold(t)
        if t.first_byte_mono:
            prefill = 0.0                       # its prefill already landed
        else:
            prefill = max(0.0, self._cold_prefill_est(t) - elapsed)
        if t.served_tokens > 5 and t.first_byte_mono:
            rate = (time.monotonic() - t.first_byte_mono) / t.served_tokens
            decode = max(0.2, (total - t.served_tokens) * rate)
        elif t.served_tokens > 0:
            decode = max(0.2, (total - t.served_tokens) * self.ewma_tpot)
        else:
            decode = max(0.0, total * self.ewma_tpot)
        return max(0.2, prefill + decode)

    def _cold_drain_rate(self, slots: int, mean_prompt_tokens: float) -> float:
        """Requests per second the cold queue actually drains at.

        Two ceilings, whichever is lower:

        * **slot turnover** - `slots` concurrent requests with mean lifetime
          `ewma_lifetime`: throughput = slots / lifetime (S4: 16 / 18.1 s =
          0.88 req/s against 0.871 req/s observed).
        * **prefill capacity** - in a prefill-bound regime the engine can only
          ingest `prefill_rate / (tokens x (1 - hit))` requests per second, which
          is the piece the hot formula misses entirely.

        The hot path instead multiplied a *whole* lifetime once per extra queue
        slot; at S4's position 35 that alone accounted for ~150 s of the 330 s
        ETA (actual wait 52.7 s).
        """
        by_slots = max(slots, 1) / max(0.5, self.ewma_lifetime)
        uncached = max(0.0, mean_prompt_tokens) * (1.0 - self.cold_hit_rate)
        if uncached <= 0:
            return by_slots
        prefill_rate = self.cold_prefill_rate or COLD_PREFILL_RATE_PRIOR
        by_prefill = prefill_rate / uncached
        return max(1e-3, min(by_slots, by_prefill))

    def eta_seconds(self, task: Task) -> float:
        """ETA for a queued task, modelling both release constraints:
          - slots: the k-th release of a drain needs the k-th free slot
            (current free slots, then completions in remaining-time order);
          - pace floor: release k happens >= release(k-1) + pace_ms.
        ETA(p) recurses: eta(1) = max(slot_time(1), tick_from_last_release),
        eta(k) = max(slot_time(k), eta(k-1) + pace_ms).

        E127/S4: in cold-prefix mode (prefix hit rate collapsed, engine is
        prefill-bound) `slot_time` becomes `prefill_est + decode_est` and the
        beyond-the-last-slot tail drains at the measured slot rate instead of
        serialising a full lifetime per extra slot.  Hot mode keeps the
        original formula bit for bit.
        """
        pos = self.position(task.request_id)
        if pos is None:
            return 0.0
        pace_s = self.cfg.pace_ms / 1000.0
        cold = self.cold_mode
        cap = self._effective_max_in_flight
        free = max(0, cap - self.in_flight)
        rem = sorted(((self._est_remaining_cold(i) if cold
                       else self._est_remaining(i))
                      for i in self._inflight.values()))
        drain = 0.0
        if cold and rem:
            tokens = [float(i["task"].est_tokens or 0)
                      for i in self._inflight.values()]
            mean_tokens = sum(tokens) / len(tokens) if tokens else 0.0
            drain = self._cold_drain_rate(len(rem), mean_tokens)

        def slot_time(k: int) -> float:
            if k <= free:
                return 0.0
            need = k - free
            if not rem:
                return 0.0
            if need <= len(rem):
                return rem[need - 1]
            if cold and drain > 0:
                return rem[-1] + (need - len(rem)) / drain
            return rem[-1] + (need - len(rem)) * self.ewma_lifetime

        eta = max(slot_time(1),
                  max(0.0, self.last_release + pace_s - time.monotonic()))
        for k in range(2, pos + 1):
            eta = max(slot_time(k), eta + pace_s)
        return round(eta, 2)

    def _sync_gauges(self) -> None:
        self.metrics.set_gauge("pacer_in_flight", self.in_flight)
        depths = self.depth_by_tier()
        for tier in TIERS:
            self.metrics.set_gauge("pacer_queue_depth", depths.get(tier, 0),
                                   {"tier": tier})
        self.metrics.set_gauge("pacer_oldest_queue_wait_seconds",
                               self.oldest_wait_seconds())
        # M4: tracks how many Task objects (with their body bytes) are retained.
        self.metrics.set_gauge("pacer_tasks_tracked", len(self._tasks))

    # ---------------- heap hygiene (M4) ----------------
    def _prune_heap(self) -> None:
        """Drop stale heap entries when they outnumber the live queue.

        `_peek()` only discards entries that reach the top, so every cancelled
        task used to leave one zombie entry behind (long-run CPU + memory leak).
        Rebuilding is O(n) but rare: the threshold is far above the live queue,
        and each rebuild collapses the heap back to exactly the queued tasks.
        """
        depth = self.queue_depth()
        if len(self._heap) > 2 * depth + HEAP_SLACK:
            self._rebuild_heap()

    def _rebuild_heap(self) -> None:
        live = [(t.tier, t.enqueue_ts, t.seq, t.request_id)
                for t in self._tasks.values() if t.state == "queued"]
        before, after = len(self._heap), len(live)
        self._heap = live
        heapq.heapify(self._heap)
        self.metrics.inc("pacer_heap_rebuilds_total")
        self.log.log("heap_rebuild", before=before, after=after,
                     queue_depth=self.queue_depth(),
                     tasks_tracked=len(self._tasks))

    # ---------------- accounting invariants ----------------
    def _violation(self, reason: str, **fields) -> None:
        self.metrics.inc("pacer_accounting_violations_total", {"reason": reason})
        self.log.log("accounting_violation", reason=reason,
                     in_flight=self.in_flight, **fields)

    def _check_invariants(self) -> None:
        """B1/B4: every in-flight id must still be a released, tracked task.

        If the invariant is broken (a slot whose task was cancelled/lost), the
        fail-safe is to reclaim the slot instead of silently deadlocking the
        whole scheduler at max_in_flight."""
        for rid in list(self._inflight):
            t = self._tasks.get(rid)
            if t is not None and t.state == "released":
                continue
            info = self._inflight.pop(rid, None)
            if info is None:
                continue
            self.in_flight = max(0, self.in_flight - 1)
            self._tasks.pop(rid, None)
            self._violation("in_flight_not_released", request_id=rid,
                            task_state=(t.state if t is not None else None))
        self._prune_heap()

    # ---------------- submission ----------------
    def _push(self, task: Task) -> None:
        """Push with a monotonic sequence: Windows' coarse clock gives
        near-simultaneous arrivals identical enqueue_ts, and the heap order
        must stay the same total order position() uses."""
        task.seq = next(self._seq)
        heapq.heappush(self._heap,
                       (task.tier, task.enqueue_ts, task.seq, task.request_id))

    async def submit(self, task: Task) -> str:
        """Enqueue or immediately release. Returns 'immediate' or 'queued'."""
        self._tasks[task.request_id] = task
        # E129: the drain-gate also covers the "empty queue, free slot" fast
        # path - a release during a hold is exactly what parks requests inside
        # the engine.  Hot mode / no hold leaves this predicate unchanged.
        if (self.gate_open and self.in_flight < self._effective_max_in_flight
                and self._peek() is None
                and not self._drain_blocks(task)):
            await self._do_release(task, "immediate")
            return "immediate"
        self._push(task)
        self.metrics.inc("pacer_enqueued_total", {"tier": task.tier})
        self._sync_gauges()
        self._wake.set()
        return "queued"

    def requeue_recovered(self, task: Task) -> None:
        """Startup recovery: original tier, paused until a client reattaches."""
        self._tasks[task.request_id] = task
        self._push(task)
        self._sync_gauges()

    async def reattach(self, task: Task, path: str, body: bytes, headers: dict,
                       max_tokens: int, est_tokens: int | None = None) -> None:
        """A client re-submitted the id of a recovered task: make it live again."""
        task.path, task.body, task.headers, task.max_tokens = path, body, headers, max_tokens
        if est_tokens is not None:
            task.est_tokens = int(est_tokens)
        task.recovered = False
        task.enqueue_ts = time.monotonic()
        task.enqueue_wall = time.time()
        self._push(task)
        self._wake.set()

    async def _do_release(self, task: Task, mode: str) -> None:
        # B1: signal the release BEFORE any await.  Persistence can be slow or
        # fail (SQLite on a synced desktop, disk full); the client must never
        # see "not released" after the slot was already taken, because that
        # made wait_and_forward() cancel a *released* task and leak the slot.
        task.state = "released"
        task.release_mono = time.monotonic()   # E122: watchdog/forward-delay base
        task.released.set()
        self.in_flight += 1
        self.last_release = time.monotonic()
        self._release_times.append(time.time())
        self._inflight[task.request_id] = {
            "release_mono": task.release_mono, "task": task,
        }
        wait = time.monotonic() - task.enqueue_ts
        self.metrics.inc("pacer_released_total", {"tier": task.tier, "mode": mode})
        self.metrics.observe("pacer_queue_wait_seconds", wait, {"tier": task.tier})
        self.log.log("release", request_id=task.request_id, tier=task.tier, mode=mode,
                     wait_ms=round(wait * 1000, 1), in_flight=self.in_flight,
                     queue_depth=self.queue_depth())
        self._sync_gauges()
        try:
            # Persistence is now decoupled from the release signal: a DB
            # failure must not kill the release loop (B2) nor leak the slot.
            await self.on_release(task, mode)
        except Exception as e:  # noqa: BLE001 - persistence is best-effort
            self.metrics.inc("pacer_loop_errors_total", {"loop": "release_persist"})
            self.log.log("loop_error", loop="release_persist",
                         request_id=task.request_id, error=str(e)[:200])

    async def complete(self, task: Task, ok: bool, stats: dict | None,
                       outcome: str | None = None) -> None:
        """A released request finished (or failed / disconnected / cancelled).

        B4: idempotent.  A second call for the same task (finalize + error
        path, watchdog, ...) is ignored and counted, and in_flight is never
        allowed to go negative.

        `outcome` (M2/M7) separates the terminal states: "completed" / "failed"
        increment their own counter, "cancelled" increments
        `pacer_cancelled_total{reason=task.cancel_reason}` so a client that got
        its content and then closed the stream is not counted as an engine
        failure.  Default None keeps the historical ok->counter mapping.
        """
        info = self._inflight.pop(task.request_id, None)
        if info is None:
            self._violation("duplicate_complete", request_id=task.request_id,
                            task_state=task.state)
            return
        task.state = "done"
        if self.in_flight <= 0:
            self._violation("negative_in_flight", request_id=task.request_id)
        self.in_flight = max(0, self.in_flight - 1)
        self._tasks.pop(task.request_id, None)
        self._prune_heap()
        if stats and info is not None:
            life = time.monotonic() - info["release_mono"]
            self.ewma_lifetime = 0.7 * self.ewma_lifetime + 0.3 * life
            if stats.get("ttft"):
                self.ewma_prefill = 0.6 * self.ewma_prefill + 0.4 * stats["ttft"]
            if stats.get("tpot"):
                self.ewma_tpot = 0.6 * self.ewma_tpot + 0.4 * stats["tpot"]
            if stats.get("out_tokens"):
                o = float(stats["out_tokens"])
                self.ewma_out_tokens = (o if not self.ewma_out_tokens
                                        else 0.7 * self.ewma_out_tokens + 0.3 * o)
        kind = outcome or ("completed" if ok else "failed")
        if kind == "completed":
            self.metrics.inc("pacer_completed_total")
        elif kind == "failed":
            self.metrics.inc("pacer_failed_total")
        elif kind == "cancelled":
            self.metrics.inc("pacer_cancelled_total",
                             {"reason": task.cancel_reason or "unknown"})
        else:                                   # defensive: never lose a terminal
            self.metrics.inc("pacer_failed_total")
        self._check_invariants()
        self._sync_gauges()
        self._wake.set()

    async def cancel(self, task: Task, reason: str = "cancelled") -> bool:
        """Cancel a still-queued task.  Returns False when it already got a
        slot (B1: the caller must then forward instead of returning 499).

        M4: the task is dropped from `_tasks` (it holds the full request body),
        the stale heap entry is pruned and the cancellation is counted here -
        every cancellation path therefore shows up in
        `pacer_cancelled_total{reason}` exactly once.
        """
        if task.state != "queued":
            return False
        task.state = "cancelled"
        task.cancel_reason = reason
        self._tasks.pop(task.request_id, None)
        self._prune_heap()
        self.metrics.inc("pacer_cancelled_total", {"reason": reason})
        self._sync_gauges()
        self._wake.set()
        return True

    # ---------------- gate ----------------
    def set_gate(self, open_: bool) -> None:
        self.gate_open = open_
        if open_:
            self._wake.set()

    # ---------------- stall detector (M9) ----------------
    def _update_stall(self) -> None:
        """Saturated (in_flight == cap, queue non-empty) with no release for
        stall_seconds -> scheduler_stall.  Reported by /readyz as 503."""
        if self.in_flight < self._effective_max_in_flight or self.queue_depth() == 0:
            self._saturated_since = None
            if self._stalled:
                self._stalled = False
                self.metrics.set_gauge("pacer_scheduler_stalled", 0)
                self.log.log("scheduler_stall_recovered",
                             in_flight=self.in_flight,
                             queue_depth=self.queue_depth())
            return
        now = time.monotonic()
        if self._saturated_since is None:
            self._saturated_since = now
        quiet_since = max(self._saturated_since, self.last_release)
        if not self._stalled and now - quiet_since >= self.stall_seconds:
            self._stalled = True
            self.metrics.set_gauge("pacer_scheduler_stalled", 1)
            self.metrics.inc("pacer_scheduler_stall_total")
            self.log.log("scheduler_stall", in_flight=self.in_flight,
                         max_in_flight=self._effective_max_in_flight,
                         configured_max_in_flight=self._configured_max_in_flight,
                         cold_mode=self.cold_mode,
                         queue_depth=self.queue_depth(),
                         release_rate_per_min=self.release_rate_per_min(),
                         stall_seconds=self.stall_seconds)

    # ---------------- loops ----------------
    async def run(self) -> None:
        """Paced release loop.  B2: the body is supervised - any exception is
        logged/counted with a short backoff instead of killing the loop."""
        while not self._stopped:
            self._beat["release"] = time.monotonic()
            try:
                self._update_stall()
                now = time.monotonic()
                if now - self._last_invariant_check >= 5.0:
                    self._last_invariant_check = now
                    self._check_invariants()
                head = self._peek()
                timeout = 1.0
                if (head is not None and self.gate_open
                        and self.in_flight < self._effective_max_in_flight):
                    entry, task = head
                    if self._drain_blocks(task, now):
                        # E129 cold drain-gate: the engine still parks requests,
                        # so this release waits for the engine's prefill rhythm.
                        # Re-check on a short tick (the next poll may already
                        # have ended the hold), never releasing while waiting.
                        timeout = DRAIN_RECHECK_S
                    else:
                        earliest = self.last_release + self.cfg.pace_ms / 1000.0
                        if now >= earliest:
                            try:
                                self._heap.remove(entry)
                                heapq.heapify(self._heap)
                            except ValueError:
                                pass
                            await self._do_release(task, "paced")
                            continue
                        timeout = max(0.01, earliest - now)
                self._wake.clear()
                try:
                    await asyncio.wait_for(self._wake.wait(), timeout)
                except asyncio.TimeoutError:
                    pass
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 - the release loop must survive
                self.metrics.inc("pacer_loop_errors_total", {"loop": "release"})
                self.log.log("loop_error", loop="release",
                             error=f"{type(e).__name__}: {e}"[:200])
                await asyncio.sleep(0.1)

    async def aging_loop(self) -> None:
        while not self._stopped:
            self._beat["aging"] = time.monotonic()
            try:
                now = time.monotonic()
                for t in list(self._tasks.values()):
                    if t.state != "queued" or t.recovered:
                        continue
                    waited = now - t.enqueue_ts
                    max_promos = t.initial_tier // 10
                    if (t.tier > 0 and t.promotions < max_promos
                            and waited >= self.cfg.aging_seconds * (t.promotions + 1)):
                        old = t.tier
                        t.tier = max(0, t.tier - 10)
                        t.promotions += 1
                        self._push(t)
                        self.metrics.inc("pacer_aging_promotions_total",
                                         {"from": old, "to": t.tier})
                        self.log.log("aging_promotion", request_id=t.request_id,
                                     from_tier=old, to_tier=t.tier,
                                     waited_s=round(waited, 1))
                        self._wake.set()
                    if waited > self.cfg.max_wait_seconds and not t.starve_warned:
                        t.starve_warned = True
                        self.log.log("starvation_warning", request_id=t.request_id,
                                     tier=t.tier, waited_s=round(waited, 1),
                                     max_wait_seconds=self.cfg.max_wait_seconds)
                self._prune_heap()      # aging re-pushes: keep the heap compact
                self._sync_gauges()
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 - the aging loop must survive
                self.metrics.inc("pacer_loop_errors_total", {"loop": "aging"})
                self.log.log("loop_error", loop="aging",
                             error=f"{type(e).__name__}: {e}"[:200])
                await asyncio.sleep(0.1)
            await asyncio.sleep(1.0)

    # ---------------- forward-start watchdog (E122) ----------------
    async def _check_forward_stalls(self) -> None:
        """Reclaim "released but never forwarded" tasks.

        E122 found requests that were released (slot taken, DB `release_ts`
        written, `released` event set) but whose `forward()` only ran 180 s
        later, when the client itself timed out.  Nothing else in Pacer could
        see that state: no slot leak (the task *was* in flight), no queue
        stall, loops healthy, accounting clean.  So a released task that has
        not entered `forward()` within `forward_stall_seconds` is declared
        unrecoverable here: counted, logged, and force-failed so the slot and
        the client are never held indefinitely.
        """
        limit = self.forward_stall_seconds
        now = time.monotonic()
        for rid, info in list(self._inflight.items()):
            task: Task = info["task"]
            if task.forward_start_mono or task.forward_stalled:
                continue
            delay = now - (task.release_mono or info["release_mono"])
            if delay < limit:
                continue
            task.forward_stalled = True
            self.metrics.inc("pacer_forward_stalls_total", {"stage": "watchdog"})
            self.metrics.observe("pacer_forward_start_delay_ms", delay * 1000.0)
            self.log.log("forward_stall", request_id=rid, tier=task.tier,
                         delay_ms=round(delay * 1000.0, 1),
                         limit_ms=round(limit * 1000.0, 1),
                         in_flight=self.in_flight,
                         queue_depth=self.queue_depth())
            try:
                if self.on_forward_stall is not None:
                    await self.on_forward_stall(task, delay)
                else:
                    await self.complete(task, ok=False, stats=None)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 - the watchdog must survive
                self.metrics.inc("pacer_loop_errors_total", {"loop": "watchdog"})
                self.log.log("loop_error", loop="watchdog", request_id=rid,
                             error=f"{type(e).__name__}: {e}"[:200])

    async def forward_watchdog_loop(self) -> None:
        """E122 defence layer, independent of the release/aging loops."""
        while not self._stopped:
            self._beat["watchdog"] = time.monotonic()
            try:
                await self._check_forward_stalls()
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 - never die silently
                self.metrics.inc("pacer_loop_errors_total", {"loop": "watchdog"})
                self.log.log("loop_error", loop="watchdog",
                             error=f"{type(e).__name__}: {e}"[:200])
                await asyncio.sleep(0.1)
            await asyncio.sleep(FORWARD_WATCHDOG_TICK_S)

    def stop(self) -> None:
        self._stopped = True
        self._wake.set()
