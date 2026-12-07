"""T14 (E127/S4): cold-prefix aware in-flight cap + cold/hot ETA calibration.

Why these tests exist
---------------------
S4 (`runs/b-moe-20261117/d26_meeting_burst.md`) put 50 *distinct* 8K documents
through Entry -> Pacer -> engine.  Prefix reuse collapsed 96.66% -> 24.91%
(50 x 9.4K = 470K unique prefix tokens > the 278K KV pool), the engine turned
prefill-bound (prefill mean x9.9), and `num_requests_waiting` peaked at 6 even
though Pacer held `in_flight = 16`: 16 concurrent cold prefills do not fit one
scheduling step, so the extra requests queue *inside* the engine where Pacer's
slot cap cannot see them.

Two fixes are covered here:

1. **Cold-prefix aware cap.**  The gate poll loop already scrapes engine
   `/metrics` every `PACER_KV_POLL_SECONDS`; the prefix counters are now read
   from the same scrape, a 60 s rolling hit rate is kept, and after
   `PACER_COLD_WINDOWS` (2) consecutive windows below
   `PACER_COLD_HIT_THRESHOLD` (0.60) the admission cap drops to
   `PACER_COLD_MAX_IN_FLIGHT` (12) until the rate is above
   `PACER_COLD_HIT_RECOVER` (0.80) for the same number of windows.  Decode of
   in-flight requests is never interrupted.
2. **Cold/hot ETA.**  In cold mode `slot_time = prefill_est + decode_est`, with
   `prefill_est = tokens x (1 - hit_rate) / prefill_rate` (prefill_rate = EWMA
   of the engine's `prompt_tokens_total` delta), and the deep-queue tail drains
   at `min(slots/lifetime, prefill_rate/uncached_tokens)` instead of one full
   lifetime per extra slot.  Hot mode keeps the original formula.

Run:  cd workspace/pacer && python -m pytest tests/t14_cold_prefix.py -q
Ports: pacer 6298, mock engine 6299 (never the real GPU engine).
"""
from __future__ import annotations

import asyncio
import os
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from harness import PacerProc, parse_pacer_log
from mock_engine import MockEngine, reset_state

PACER_DIR = Path(__file__).resolve().parent.parent
for p in (str(PACER_DIR), str(Path(__file__).resolve().parent)):
    if p not in sys.path:
        sys.path.insert(0, p)

from pacer.cold import ColdPrefixMonitor  # noqa: E402
from pacer.config import Config  # noqa: E402
from pacer.metrics import Metrics  # noqa: E402
from pacer.queueing import Scheduler, Task  # noqa: E402

PACER_PORT = 6298
BASE = f"http://127.0.0.1:{PACER_PORT}"
ENGINE_PORT = 6299
ENGINE = f"http://127.0.0.1:{ENGINE_PORT}"

mock = MockEngine(port=ENGINE_PORT)


def setup_module():
    mock.start_and_wait()


def teardown_module():
    mock.stop()


@pytest.fixture()
def pacer(tmp_path):
    procs = []

    def make(**env):
        env.setdefault("PACER_PORT", PACER_PORT)
        env.setdefault("PACER_ENGINE_BASE", ENGINE)
        env.setdefault("PACER_KV_POLL_SECONDS", 0.3)
        env.setdefault("PACER_DB_PATH", str(tmp_path / "pacer.db"))
        env.setdefault("PACER_LOG_FILE", str(tmp_path / "pacer.log"))
        p = PacerProc(f"cold-{time.time_ns()}", **env).start()
        procs.append(p)
        return p

    yield make
    for p in procs:
        p.stop(force=True)
    reset_state()


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
class RecLog:
    def __init__(self):
        self.events = []

    def log(self, event, **kw):
        self.events.append((event, kw))

    def names(self):
        return [e for e, _ in self.events]

    def find(self, name):
        return [kw for e, kw in self.events if e == name]


def metrics_text(hits: float, queries: float, prompt: float = 0.0) -> str:
    """A vLLM-shaped /metrics body (same labels as the real moe-a3b engine)."""
    lbl = '{engine="0",model_name="moe-a3b"}'
    return (
        f'vllm:kv_cache_usage_perc{lbl} 0.1\n'
        f'vllm:num_requests_running{lbl} 16.0\n'
        f'vllm:prefix_cache_hits_total{lbl} {hits}\n'
        f'vllm:prefix_cache_queries_total{lbl} {queries}\n'
        f'vllm:prompt_tokens_total{lbl} {prompt}\n'
    )


def make_cfg(**kw) -> SimpleNamespace:
    base = dict(
        max_in_flight=16, pace_ms=100, aging_seconds=60.0,
        max_wait_seconds=600.0, stall_seconds=60.0, forward_stall_seconds=5.0,
        cold_adapt_enabled=True, cold_hit_threshold=0.60,
        cold_hit_recover=0.80, cold_max_in_flight=12,
        cold_window_seconds=60.0, cold_windows=2, cold_out_tokens_prior=256,
    )
    base.update(kw)
    return SimpleNamespace(**base)


def mk_task(rid: str, max_tokens: int = 8900, est_tokens: int = 8736,
            tier: int = 10) -> Task:
    return Task(request_id=rid, tier=tier, path="/v1/chat/completions",
                body=b"{}", headers={}, max_tokens=max_tokens,
                est_tokens=est_tokens)


def new_sched(cfg=None, log=None):
    log = log or RecLog()
    metrics = Metrics()

    async def on_release(task, mode):
        return None

    sched = Scheduler(cfg or make_cfg(), log, metrics, on_release)
    return sched, log, metrics


class ClockFeed:
    """Drive ColdPrefixMonitor with a synthetic clock (fully deterministic)."""

    def __init__(self, monitor, poll: float = 2.0, t0: float = 0.0):
        self.m = monitor
        self.poll = poll
        self.t = t0
        self.hits = 0.0
        self.queries = 0.0
        self.prompt = 0.0

    def one(self, ratio: float, dq: float = 1000.0) -> None:
        self.t += self.poll
        self.queries += dq
        self.hits += dq * ratio
        self.prompt += 8000.0                     # 8K prompt tokens per window-ish
        self.m.observe(metrics_text(self.hits, self.queries, self.prompt),
                       now=self.t)

    def run(self, seconds: float, ratio: float, dq: float = 1000.0) -> None:
        for _ in range(max(1, int(round(seconds / self.poll)))):
            self.one(ratio, dq)


def gauge(text: str, name: str) -> float | None:
    for line in text.splitlines():
        if line.startswith(name + " ") or line.startswith(name + "{"):
            return float(line.rsplit(" ", 1)[1])
    return None


# ===========================================================================
# 1. cold/hot ETA: the actual S4 sample (position 35, ETA 330.8 s, wait 52.7 s)
# ===========================================================================
ACTUAL_WAIT_S = 52.7          # S4: position 35 released after 52.7 s of waiting


async def _s4_state(**cfg_kw):
    """Rebuild the S4 steady burst: 16 cold in flight + 35 queued (pos 35)."""
    sched, log, metrics = new_sched(make_cfg(**cfg_kw))
    for i in range(16):
        await sched.submit(mk_task(f"inflight-{i}"))
    # S4 sampled this state ~1.7 s after the first wave was released (nothing
    # had finished yet, so every EWMA was still at its seed value).
    for info in sched._inflight.values():
        info["release_mono"] -= 1.7
        info["task"].release_mono -= 1.7
    for i in range(35):
        await sched.submit(mk_task(f"queued-{i}"))
    return sched, log, metrics, sched.get_task("queued-34")


def test_cold_eta_s4_deep_queue_within_30_percent():
    """Hot ETA reproduces S4's 330.8 s; cold ETA lands within 30% of 52.7 s."""

    async def scenario():
        sched, log, _metrics, target = await _s4_state()
        assert sched.in_flight == 16 and sched.queue_depth() == 35
        assert sched.position(target.request_id) == 35

        hot = sched.eta_seconds(target)
        # exact reconstruction of the reported sample (max_tokens x seed TPOT +
        # 19 serialised lifetimes: 8900 x 0.02 + 19 x 8 = 330 s)
        assert abs(hot - 330.8) < 5.0, hot
        hot_err = abs(hot - ACTUAL_WAIT_S) / ACTUAL_WAIT_S
        assert hot_err > 5.0, hot_err            # 6.3x overestimate, as measured
        assert sched.eta_model == "hot"

        # cold-prefix detection fires: hit rate 24.91%, no measured rate yet
        sched.apply_cold_state(True, 0.2491, 0.0)
        assert sched.effective_max_in_flight == 12
        assert sched.eta_model == "cold"
        cold = sched.eta_seconds(target)
        cold_err = abs(cold - ACTUAL_WAIT_S) / ACTUAL_WAIT_S
        assert cold_err <= 0.30, (cold, cold_err)
        assert cold < hot / 5.0, (cold, hot)

        # the cold prefill term is the spec formula: tokens x (1-hit)/rate
        prefill_est = sched._cold_prefill_est(target)
        assert abs(prefill_est - 8736 * (1 - 0.2491) / 3000.0) < 1e-6

        # the cold model never reports *more* than the hot one, and stays
        # monotone in queue position (a shallow request cannot wait longer)
        shallow = sched.get_task("queued-4")
        assert sched.position(shallow.request_id) == 5
        sched.apply_cold_state(False, 0.97, 0.0)
        hot_shallow = sched.eta_seconds(shallow)
        sched.apply_cold_state(True, 0.2491, 0.0)
        cold_shallow = sched.eta_seconds(shallow)
        assert 0 < cold_shallow < cold < hot, (cold_shallow, cold, hot)
        assert cold_shallow <= hot_shallow, (hot_shallow, cold_shallow)
        print(f"\n[S4 pos 35] hot={hot:.2f}s ({hot_err * 100:.0f}% err) "
              f"cold={cold:.2f}s ({cold_err * 100:.1f}% err) actual={ACTUAL_WAIT_S}s")

    asyncio.run(scenario())


def test_cold_eta_deep_queue_uses_lifetime_spread_not_max_tokens():
    """Steady state: cold ETA converges to depth/rate, not to max_tokens."""

    async def scenario():
        sched, _log, _m, target = await _s4_state()
        # learned output size / lifetime (S4 steady state) and a measured rate
        sched.ewma_out_tokens = 49.0
        sched.ewma_tpot = 0.3203
        sched.ewma_lifetime = 18.1
        sched.apply_cold_state(True, 0.2491, 8200.0)
        # realistic spread of remaining lifetimes (2 .. 18 s)
        now = time.monotonic()
        for i, info in enumerate(sched._inflight.values()):
            t = info["task"]
            t.first_byte_mono = now - 2.4
            t.served_tokens = 1 + i
        eta = sched.eta_seconds(target)
        # depth/rate identity from the S4 report: 34 queued / 0.86 req/s ~ 40 s
        assert 20.0 <= eta <= 70.0, eta
        assert eta < 330.0 / 3, eta

    asyncio.run(scenario())


def test_cold_eta_uses_measured_prefill_rate():
    """prefill_est shrinks as the measured prefill rate grows (1/rate)."""

    async def scenario():
        sched, _log, _m, target = await _s4_state()
        sched.apply_cold_state(True, 0.50, 1000.0)
        slow = sched._cold_prefill_est(target)
        eta_slow = sched.eta_seconds(target)
        sched.apply_cold_state(True, 0.50, 8000.0)
        fast = sched._cold_prefill_est(target)
        eta_fast = sched.eta_seconds(target)
        assert slow > fast > 0, (slow, fast)
        assert abs(slow - 8736 * 0.5 / 1000.0) < 1e-6, slow
        assert abs(fast - 8736 * 0.5 / 8000.0) < 1e-6, fast
        assert eta_fast < eta_slow, (eta_slow, eta_fast)
        # hit rate is part of the same formula: a fully cached prompt costs 0
        sched.apply_cold_state(True, 1.0, 8000.0)
        assert sched._cold_prefill_est(target) == 0.0

    asyncio.run(scenario())


def reference_hot_eta(sched: Scheduler, task: Task) -> float:
    """Pre-E127 formula, verbatim: guards the hot path against regressions."""
    pos = sched.position(task.request_id)
    if pos is None:
        return 0.0
    pace_s = sched.cfg.pace_ms / 1000.0
    cap = sched.configured_max_in_flight
    free = max(0, cap - sched.in_flight)
    rem = sorted(sched._est_remaining(i) for i in sched._inflight.values())

    def slot_time(k: int) -> float:
        if k <= free:
            return 0.0
        need = k - free
        if not rem:
            return 0.0
        if need <= len(rem):
            return rem[need - 1]
        return rem[-1] + (need - len(rem)) * sched.ewma_lifetime

    eta = max(slot_time(1),
              max(0.0, sched.last_release + pace_s - time.monotonic()))
    for k in range(2, pos + 1):
        eta = max(slot_time(k), eta + pace_s)
    return round(eta, 2)


def test_hot_eta_unchanged_by_cold_code():
    """Hot-mode ETA must stay bit-for-bit the pre-E127 formula (T8 regression)."""

    async def scenario():
        # T8-like shape: full cap, mixed streaming states, learner warm
        sched, _log, _m = new_sched(make_cfg(max_in_flight=4, pace_ms=750))
        for i in range(4):
            assert await sched.submit(
                mk_task(f"inf-{i}", max_tokens=256, est_tokens=800)) == "immediate"
        now = time.monotonic()
        first = sched.get_task("inf-0")
        first.first_byte_mono = now - 1.0
        first.served_tokens = 30
        sched.ewma_out_tokens = 96.0
        sched.ewma_tpot = 0.03
        sched.ewma_lifetime = 2.4
        for i in range(8):            # positions 1..8; 5..8 need the tail term
            await sched.submit(mk_task(f"q-{i}", max_tokens=256, est_tokens=800))
        # cold state must not be active (hot default) - and cold knobs must not
        # leak into the formula
        assert sched.eta_model == "hot"
        for rid in [f"q-{i}" for i in range(8)]:
            task = sched.get_task(rid)
            got, want = sched.eta_seconds(task), reference_hot_eta(sched, task)
            assert abs(got - want) <= 0.05, (rid, got, want)
        sched.apply_cold_state(True, 0.3, 4000.0)
        sched.apply_cold_state(False, 0.95, 4000.0)
        for rid in [f"q-{i}" for i in range(8)]:
            task = sched.get_task(rid)
            got, want = sched.eta_seconds(task), reference_hot_eta(sched, task)
            assert abs(got - want) <= 0.05, (rid, got, want)

    asyncio.run(scenario())


# ===========================================================================
# 2. cold-prefix cap: detection, hysteresis, and no interruption
# ===========================================================================
def test_cold_prefix_monitor_turns_on_after_two_windows_and_off_after_two():
    """40% hit rate for 2 windows -> cold; 85% for 2 windows -> hot again."""
    log, metrics = RecLog(), Metrics()
    seen = []
    cfg = make_cfg(cold_window_seconds=10.0, cold_windows=2)
    monitor = ColdPrefixMonitor(
        cfg, log, metrics,
        on_change=lambda *a: seen.append(a))
    feed = ClockFeed(monitor, poll=2.0)

    # The first evaluation happens one window after the very first sample pair
    # (t=14 s with poll=2 s, window=10 s): a single 40% window is not enough.
    feed.run(14.0, 0.40)
    assert not monitor.cold, (monitor.state(), log.events)
    feed.run(10.0, 0.40)                 # second consecutive 40% window -> cold
    assert monitor.cold, (monitor.state(), log.events)
    assert monitor.effective_max_in_flight == 12
    assert log.names().count("cold_mode_on") == 1
    assert "cold_mode_on" in log.names()
    assert gauge(metrics.render(), "pacer_cold_mode") == 1.0
    assert gauge(metrics.render(), "pacer_effective_max_in_flight") == 12.0
    assert 0.35 <= gauge(metrics.render(), "pacer_prefix_hit_rate") <= 0.45
    assert seen and seen[-1][0] is True and abs(seen[-1][1] - 0.40) < 0.05

    feed.run(30.0, 0.85)                 # two clean high windows -> hot again
    assert not monitor.cold, (monitor.state(), log.events)
    assert monitor.effective_max_in_flight == 16
    assert log.names().count("cold_mode_off") == 1
    assert gauge(metrics.render(), "pacer_cold_mode") == 0.0
    assert gauge(metrics.render(), "pacer_effective_max_in_flight") == 16.0
    assert seen[-1][0] is False


def test_cold_prefix_monitor_debounce_near_threshold_does_not_flap():
    """Jitter across/inside the hysteresis band must not toggle the mode."""
    log = RecLog()
    monitor = ColdPrefixMonitor(
        make_cfg(cold_window_seconds=10.0, cold_windows=2), log, Metrics())
    feed = ClockFeed(monitor, poll=2.0)

    # 0.40 (below) alternating with 0.70 (band) - never two consecutive windows
    for _ in range(6):
        feed.run(10.0, 0.40)
        feed.run(10.0, 0.70)
    assert not monitor.cold, log.events
    assert monitor.effective_max_in_flight == 16
    assert log.names().count("cold_mode_on") == 0

    # jitter that straddles the threshold itself (0.55 / 0.65)
    for _ in range(6):
        feed.run(10.0, 0.55)
        feed.run(10.0, 0.65)
    assert not monitor.cold, log.events
    assert log.names().count("cold_mode_on") == 0

    # once really cold, jitter inside the band must not exit either
    feed.run(30.0, 0.40)
    assert monitor.cold, log.events
    for _ in range(6):
        feed.run(10.0, 0.75)             # band, below recover
        feed.run(10.0, 0.65)
    assert monitor.cold, log.events
    assert log.names().count("cold_mode_off") == 0
    # ... and the counters show exactly one transition, not a flap loop
    text = monitor.metrics.render()
    assert 'pacer_cold_mode_transitions_total{to="on"} 1' in text, text[-500:]


def test_cold_prefix_monitor_disabled_or_unavailable_stays_hot():
    log = RecLog()
    cfg = make_cfg(cold_adapt_enabled=False, cold_window_seconds=10.0)
    disabled = ColdPrefixMonitor(cfg, log, Metrics())
    feed = ClockFeed(disabled, poll=2.0)
    feed.run(60.0, 0.05)                 # catastrophic hit rate, flag off
    assert not disabled.cold
    assert disabled.effective_max_in_flight == 16
    assert "cold_mode_on" not in log.names()

    # engine without prefix counters (older vLLM / mock without them): warn once,
    # never change the cap - backward compatibility for hot deployments
    log2 = RecLog()
    monitor = ColdPrefixMonitor(make_cfg(cold_window_seconds=10.0), log2,
                                Metrics())
    bare = metrics_text(0, 0).split("vllm:prefix_cache_hits_total")[0]
    for i in range(10):
        monitor.observe(bare, now=float(i * 2))
    assert not monitor.cold
    assert monitor.available is False
    assert monitor.effective_max_in_flight == 16
    assert log2.names().count("warn") == 1          # warned exactly once
    assert log2.find("warn")[0]["code"] == "cold_metrics_unavailable"


def test_cold_cap_does_not_interrupt_in_flight():
    """Lowering the cap only gates *new* releases; running requests keep going."""

    async def scenario():
        sched, _log, _m = new_sched(make_cfg(max_in_flight=4, pace_ms=0,
                                            cold_max_in_flight=2))
        for i in range(4):
            assert await sched.submit(mk_task(f"run-{i}")) == "immediate"
        assert sched.in_flight == 4

        runner = asyncio.create_task(sched.run())
        try:
            sched.apply_cold_state(True, 0.35, 3000.0)
            assert sched.effective_max_in_flight == 2
            assert sched.in_flight == 4, "in-flight requests were interrupted"
            assert all(sched.is_inflight(f"run-{i}") for i in range(4))

            sched.apply_cold_state(True, 0.35, 3000.0)   # idempotent re-notify
            late = mk_task("late")
            assert await sched.submit(late) == "queued"
            await sched.complete(sched.get_task("run-0"), ok=True, stats=None)
            await sched.complete(sched.get_task("run-1"), ok=True, stats=None)
            await asyncio.sleep(0.1)
            assert sched.in_flight == 2 and not late.released.is_set(), \
                "released above the cold cap"

            await sched.complete(sched.get_task("run-2"), ok=True, stats=None)
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and not late.released.is_set():
                await asyncio.sleep(0.02)
            assert late.released.is_set(), "cold cap blocked the release forever"
            assert sched.in_flight == 2

            # recovery restores the configured cap
            sched.apply_cold_state(False, 0.95, 3000.0)
            assert sched.effective_max_in_flight == 4
        finally:
            sched.stop()
            runner.cancel()
            await asyncio.gather(runner, return_exceptions=True)

    asyncio.run(scenario())


def test_prefill_rate_prefers_the_local_compute_source():
    """`prompt_tokens_total` counts cached tokens; the computed share wins.

    D26 proves the difference: `prompt_tokens_total` 11,244,109 =
    `prompt_tokens_by_source_total{source="local_compute"}` 7,258,045 +
    `{source="local_cache_hit"}` 3,986,064.  The cold ETA needs the *computed*
    rate, so the by-source series is preferred and the plain counter is only a
    (miss-weighted) fallback.
    """
    lbl = '{engine="0",model_name="moe-a3b"}'
    src = ('{engine="0",model_name="moe-a3b",source="%s"}')

    def text(computed, cached, hits, queries):
        return (
            f"vllm:prefix_cache_hits_total{lbl} {hits}\n"
            f"vllm:prefix_cache_queries_total{lbl} {queries}\n"
            f"vllm:prompt_tokens_total{lbl} {computed + cached}\n"
            f"vllm:prompt_tokens_cached_total{lbl} {cached}\n"
            f"vllm:prompt_tokens_by_source_total{src % 'local_compute'} "
            f"{computed}\n"
            f"vllm:prompt_tokens_by_source_total{src % 'local_cache_hit'} "
            f"{cached}\n")

    log = RecLog()
    monitor = ColdPrefixMonitor(make_cfg(cold_window_seconds=10.0), log,
                                Metrics())
    # window: 400/1000 queries hit; 2 s apart, computed +1000, cached +3000
    monitor.observe(text(10_000, 30_000, 400, 1000), now=0.0)
    monitor.observe(text(11_000, 33_000, 800, 2000), now=2.0)
    assert abs(monitor.prefill_rate - 500.0) < 0.5, monitor.prefill_rate  # 1000/2s

    # fallback: no by-source series -> (total delta) x (1 - hit rate)
    log2 = RecLog()
    fb = ColdPrefixMonitor(make_cfg(cold_window_seconds=10.0), log2, Metrics())

    def bare(total, hits, queries):
        return (f"vllm:prefix_cache_hits_total{lbl} {hits}\n"
                f"vllm:prefix_cache_queries_total{lbl} {queries}\n"
                f"vllm:prompt_tokens_total{lbl} {total}\n")

    fb.observe(bare(10_000, 400, 1000), now=0.0)
    fb.observe(bare(14_000, 800, 2000), now=2.0)   # 4000 x 0.6 / 2 s = 1200/s
    assert abs(fb.prefill_rate - 1200.0) < 0.5, fb.prefill_rate
    # no counters that advance -> no invented rate (stays 0 -> prior is used)
    fb.observe(bare(14_000, 800, 2000), now=4.0)
    assert fb.prefill_rate > 0


def test_cold_state_is_reflected_in_scheduler_and_metrics():
    sched, _log, metrics = new_sched(make_cfg())
    assert sched.cold_state()["effective_max_in_flight"] == 16
    sched.apply_cold_state(True, 0.42, 5120.0, cold_max=12)
    st = sched.cold_state()
    assert st["cold_mode"] is True and st["eta_model"] == "cold"
    assert st["effective_max_in_flight"] == 12 and st["max_in_flight"] == 16
    assert st["prefix_hit_rate"] == 0.42
    assert st["prefill_tokens_per_sec"] == 5120.0
    text = sched.metrics.render()
    assert gauge(text, "pacer_effective_max_in_flight") == 12.0
    assert 'pacer_cold_mode_transitions_total{to="on"} 0' in text  # monitor owns it
    sched.apply_cold_state(False, 0.9, 5120.0)
    assert sched.cold_state()["effective_max_in_flight"] == 16
    assert gauge(sched.metrics.render(), "pacer_effective_max_in_flight") == 16.0


# ===========================================================================
# 3. end-to-end through the real code path (mock engine /metrics)
# ===========================================================================
def test_cold_mode_end_to_end_via_mock_engine(pacer, tmp_path):
    """40% prefix hit rate -> cap 12 + eta_model=cold; 85% -> back to 16."""
    pacer(PACER_MAX_IN_FLIGHT=16, PACER_COLD_MAX_IN_FLIGHT=12,
          PACER_COLD_WINDOW_SECONDS=1.5, PACER_COLD_WINDOWS=2,
          PACER_COLD_HIT_THRESHOLD=0.60, PACER_COLD_HIT_RECOVER=0.80)
    log_path = tmp_path / "pacer.log"
    mock.set(delay_ms=200, prefix_queries_step=1000, prefix_hit_ratio=0.40,
             prompt_tokens_step=8000)

    def status():
        return httpx.get(BASE + "/queue/status", timeout=5).json()

    def wait_event(name, timeout=15.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            events = parse_pacer_log(log_path)
            got = [e for e in events if e["event"] == name]
            if got:
                return got[0]
            time.sleep(0.2)
        pytest.fail(f"event {name} never logged; "
                    f"events={[e['event'] for e in parse_pacer_log(log_path)]}")

    on = wait_event("cold_mode_on")
    assert 0.3 <= on["prefix_hit_rate"] <= 0.5, on
    assert on["effective_max_in_flight"] == 12 and on["threshold"] == 0.60, on
    st = status()
    assert st["cold_mode"] is True and st["effective_max_in_flight"] == 12, st
    assert st["max_in_flight"] == 16, st
    assert st["eta_model"] == "cold", st
    assert 0.3 <= st["prefix_hit_rate"] <= 0.5, st
    assert st["config"]["cold_max_in_flight"] == 12

    text = httpx.get(BASE + "/metrics", timeout=5).text
    assert gauge(text, "pacer_cold_mode") == 1.0, text[-600:]
    assert gauge(text, "pacer_effective_max_in_flight") == 12.0
    assert 0.3 <= gauge(text, "pacer_prefix_hit_rate") <= 0.5
    assert gauge(text, "pacer_prefill_tokens_per_sec") > 1000.0
    ready = httpx.get(BASE + "/readyz", timeout=5).json()
    assert ready["cold_mode"] is True
    assert ready["checks"]["scheduler_stall"]["max_in_flight"] == 12

    # service stays healthy while the cap is lowered (no interruption)
    from harness import post_chat
    r = post_chat(BASE, "冷模式仍在服务", max_tokens=4)
    assert r["ok"], r

    mock.set(prefix_hit_ratio=0.85)
    off = wait_event("cold_mode_off")
    assert off["effective_max_in_flight"] == 16, off
    assert off["prefix_hit_rate"] > 0.80, off
    st = status()
    assert st["cold_mode"] is False and st["effective_max_in_flight"] == 16, st
    assert st["eta_model"] == "hot", st
    text = httpx.get(BASE + "/metrics", timeout=5).text
    assert gauge(text, "pacer_cold_mode") == 0.0
    assert gauge(text, "pacer_effective_max_in_flight") == 16.0
    assert 'pacer_cold_mode_transitions_total{to="on"} 1' in text, text[-800:]
    assert 'pacer_cold_mode_transitions_total{to="off"} 1' in text, text[-800:]
    events = [e["event"] for e in parse_pacer_log(log_path)]
    assert events.count("cold_mode_on") == 1, events
    assert events.count("cold_mode_off") == 1, events


def test_cold_adapt_can_be_disabled_by_env(pacer, tmp_path):
    """PACER_COLD_ADAPT_ENABLED=false is the one-flag rollback."""
    pacer(PACER_MAX_IN_FLIGHT=16, PACER_COLD_ADAPT_ENABLED="false",
          PACER_COLD_WINDOW_SECONDS=1.0)
    log_path = tmp_path / "pacer.log"
    mock.set(prefix_queries_step=1000, prefix_hit_ratio=0.05)
    time.sleep(4.0)                       # 4 windows worth of 5% hit rate
    events = parse_pacer_log(log_path)
    assert not [e for e in events if e["event"] == "cold_mode_on"], events
    st = httpx.get(BASE + "/queue/status", timeout=5).json()
    assert st["cold_mode"] is False and st["effective_max_in_flight"] == 16, st
    assert st["config"]["cold_adapt_enabled"] is False, st
    text = httpx.get(BASE + "/metrics", timeout=5).text
    assert gauge(text, "pacer_effective_max_in_flight") == 16.0
    assert gauge(text, "pacer_cold_mode") == 0.0
    # the hit rate itself is still published (observability is not gated)
    assert gauge(text, "pacer_prefix_hit_rate") <= 0.10


def test_config_parses_cold_knobs(monkeypatch):
    """New knobs have defaults and validate their relationships."""
    for k in list(os.environ):
        if k.startswith("PACER_COLD_"):
            monkeypatch.delenv(k, raising=False)
    cfg = Config.from_env()
    assert (cfg.cold_adapt_enabled, cfg.cold_hit_threshold,
            cfg.cold_hit_recover, cfg.cold_max_in_flight,
            cfg.cold_window_seconds, cfg.cold_windows,
            cfg.cold_out_tokens_prior) == (True, 0.60, 0.80, 12, 60.0, 2, 256)

    monkeypatch.setenv("PACER_COLD_ADAPT_ENABLED", "0")
    monkeypatch.setenv("PACER_COLD_HIT_THRESHOLD", "0.5")
    monkeypatch.setenv("PACER_COLD_HIT_RECOVER", "0.9")
    monkeypatch.setenv("PACER_COLD_MAX_IN_FLIGHT", "8")
    monkeypatch.setenv("PACER_COLD_WINDOW_SECONDS", "30")
    monkeypatch.setenv("PACER_COLD_WINDOWS", "3")
    cfg = Config.from_env()
    assert (cfg.cold_adapt_enabled, cfg.cold_hit_threshold,
            cfg.cold_hit_recover, cfg.cold_max_in_flight,
            cfg.cold_window_seconds, cfg.cold_windows) == (False, 0.5, 0.9, 8,
                                                           30.0, 3)

    monkeypatch.setenv("PACER_COLD_HIT_THRESHOLD", "0.9")   # >= recover
    with pytest.raises(ValueError):
        Config.from_env()
    monkeypatch.setenv("PACER_COLD_HIT_THRESHOLD", "0.6")
    monkeypatch.setenv("PACER_COLD_WINDOWS", "0")
    with pytest.raises(ValueError):
        Config.from_env()
