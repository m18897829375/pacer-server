"""T15 (E129): cold-mode prefill-rhythm drain-gate + live `/queue/status` fields.

Why these tests exist
---------------------
E128 (`runs/b-moe-20261117/d27_coldfix_retest.md`) re-ran the 50-lane cold burst
with `PACER_COLD_MAX_IN_FLIGHT=12` and measured engine `waiting` mean **0.408**
against **0.388** at cap 16 - lowering the in-flight cap does not reduce the
engine's parked requests at all.  The cause is the engine's per-step prefill
budget (mnbt 8192: one 8-9K cold document eats a whole scheduling step), so the
parked requests are simply whatever does not fit the step.

The fix is therefore *rhythm*, not *width*: in cold mode Pacer stops releasing
new work while the engine still reports `vllm:num_requests_waiting > 0` and
resumes on the first poll that reports 0, under the original `pace_ms` floor.
In-flight work is never interrupted, so total throughput is unchanged (the
bottleneck is prefill compute) and the wait moves from inside the engine to
Pacer's queue, where it is visible and comes with an ETA.

Covered here:

1. cold + `waiting=3` -> nothing new is released (`drain_hold=1`); a poll with
   `waiting=0` resumes releases under `pace_ms`.
2. hot mode -> the gate never engages (`waiting=3` is ignored, ETA untouched).
3. anti-deadlock: a task held by the gate longer than
   `PACER_DRAIN_MAX_HOLD_SECONDS` (30 s by default) is force-released with a
   `drain_hold_escape` event.
4. aging outranks the gate: a task promoted (or already past
   `PACER_AGING_SECONDS`) is released while the hold is still active.
5. E128 §6.1 frozen fields: two `/queue/status` calls at different engine hit
   rates return different live values (they used to be frozen at the
   switch-time snapshot for the whole cold window).
6. the cold ETA consumes the same live values (not the snapshot of the last
   mode change).
7. end-to-end through the real code path (mock engine `/metrics`).
8. fail-open: no `num_requests_waiting` series / stale telemetry never blocks.

Run:  cd workspace/pacer && python -m pytest tests/t15_drain_gate.py -q
Ports: pacer 6296, mock engine 6297 (never the real GPU engine).
"""
from __future__ import annotations

import asyncio
import os
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from harness import PacerProc, parse_pacer_log, post_chat
from mock_engine import MockEngine, reset_state

PACER_DIR = Path(__file__).resolve().parent.parent
for p in (str(PACER_DIR), str(Path(__file__).resolve().parent)):
    if p not in sys.path:
        sys.path.insert(0, p)

from pacer.cold import ColdPrefixMonitor  # noqa: E402
from pacer.config import Config  # noqa: E402
from pacer.metrics import Metrics  # noqa: E402
from pacer.queueing import Scheduler, Task  # noqa: E402

PACER_PORT = 6296
BASE = f"http://127.0.0.1:{PACER_PORT}"
ENGINE_PORT = 6297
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
        p = PacerProc(f"drain-{time.time_ns()}", **env).start()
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


def engine_metrics(hits: float = 0.0, queries: float = 0.0, prompt: float = 0.0,
                   waiting: float | None = 0.0, running: float = 16.0) -> str:
    """A vLLM-shaped /metrics body (same labels as the real moe-a3b engine)."""
    lbl = '{engine="0",model_name="moe-a3b"}'
    out = (f'vllm:kv_cache_usage_perc{lbl} 0.1\n'
           f'vllm:num_requests_running{lbl} {running}\n')
    if waiting is not None:
        out += f'vllm:num_requests_waiting{lbl} {waiting}\n'
    out += (f'vllm:prefix_cache_hits_total{lbl} {hits}\n'
            f'vllm:prefix_cache_queries_total{lbl} {queries}\n'
            f'vllm:prompt_tokens_total{lbl} {prompt}\n')
    return out


def make_cfg(**kw) -> SimpleNamespace:
    base = dict(
        max_in_flight=16, pace_ms=100, aging_seconds=60.0,
        max_wait_seconds=600.0, stall_seconds=60.0, forward_stall_seconds=5.0,
        cold_adapt_enabled=True, cold_hit_threshold=0.60,
        cold_hit_recover=0.80, cold_max_in_flight=12,
        cold_window_seconds=60.0, cold_windows=2, cold_out_tokens_prior=256,
        kv_poll_seconds=0.3,
        drain_gate_enabled=True, drain_max_hold_seconds=30.0,
        drain_waiting_threshold=0,
    )
    base.update(kw)
    return SimpleNamespace(**base)


def mk_task(rid: str, max_tokens: int = 8900, est_tokens: int = 8736,
            tier: int = 10) -> Task:
    return Task(request_id=rid, tier=tier, path="/v1/chat/completions",
                body=b"{}", headers={}, max_tokens=max_tokens,
                est_tokens=est_tokens)


def new_sched(cfg=None):
    log, metrics = RecLog(), Metrics()
    releases = []

    async def on_release(task, mode):
        releases.append((task.request_id, mode, time.monotonic()))

    sched = Scheduler(cfg or make_cfg(), log, metrics, on_release)
    return sched, log, metrics, releases


def gauge(text: str, name: str) -> float | None:
    for line in text.splitlines():
        if line.startswith(name + " ") or line.startswith(name + "{"):
            return float(line.rsplit(" ", 1)[1])
    return None


def counter(text: str, name: str) -> float | None:
    return gauge(text, name)


async def _wait_for(pred, timeout: float = 3.0, step: float = 0.02) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        await asyncio.sleep(step)
    return pred()


def in_memory_cold_hold(sched, waiting: float = 3.0, hits: float = 0.25,
                        prefill: float = 5000.0) -> None:
    """Put `sched` into cold mode with one engine sample reporting `waiting`."""
    sched.apply_cold_state(True, hits, prefill)
    sched.observe_engine_sample(hit_rate=hits, prefill_rate=prefill,
                                waiting=waiting, running=12.0,
                                now=time.monotonic())


# ===========================================================================
# 1. cold + waiting > 0 holds releases; waiting == 0 resumes under pace_ms
# ===========================================================================
def test_cold_drain_gate_holds_then_resumes_under_pace():
    async def scenario():
        cfg = make_cfg(max_in_flight=4, pace_ms=200, aging_seconds=600.0)
        sched, log, metrics, releases = new_sched(cfg)
        in_memory_cold_hold(sched, waiting=3.0)
        assert sched.drain_hold is True
        assert gauge(metrics.render(), "pacer_drain_hold") == 1.0
        start = log.find("drain_hold_start")
        assert start and start[0]["engine_waiting"] == 3.0, log.events

        runner = asyncio.create_task(sched.run())
        try:
            for i in range(3):
                assert await sched.submit(mk_task(f"held-{i}")) == "queued"
            await asyncio.sleep(0.6)
            assert sched.in_flight == 0, "released while the engine was waiting"
            assert not releases, releases
            assert sched.queue_depth() == 3

            # one poll with waiting == 0 is enough to resume
            sched.observe_engine_sample(hit_rate=0.25, prefill_rate=5000.0,
                                        waiting=0.0, running=12.0,
                                        now=time.monotonic())
            assert sched.drain_hold is False
            assert await _wait_for(lambda: sched.in_flight == 3, timeout=3.0), \
                f"releases did not resume: in_flight={sched.in_flight}"
            end = log.find("drain_hold_end")
            assert end and end[0]["reason"] == "engine_waiting_zero", log.events
            assert end[0]["held_seconds"] > 0
            # the original pace_ms rhythm is still enforced (200 ms apart)
            gaps = [releases[i + 1][2] - releases[i][2]
                    for i in range(len(releases) - 1)]
            assert len(releases) == 3, releases
            assert all(m == "paced" for _, m, _ in releases), releases
            assert min(gaps) >= 0.15, f"releases were not paced: {gaps}"
            assert max(gaps) < 1.2, gaps
            text = metrics.render()
            assert gauge(text, "pacer_drain_hold") == 0.0
            assert counter(text, "pacer_drain_hold_seconds_total") > 0.0
            assert counter(text, "pacer_drain_hold_escapes_total") == 0.0
        finally:
            sched.stop()
            runner.cancel()
            await asyncio.gather(runner, return_exceptions=True)

    asyncio.run(scenario())


# ===========================================================================
# 2. hot mode: the gate never engages (T8/ETA regression guard)
# ===========================================================================
def test_hot_mode_ignores_engine_waiting():
    async def scenario():
        sched, log, metrics, releases = new_sched(make_cfg(max_in_flight=4))
        assert sched.eta_model == "hot"
        sched.observe_engine_sample(hit_rate=0.95, prefill_rate=5300.0,
                                    waiting=3.0, running=16.0,
                                    now=time.monotonic())
        assert sched.drain_hold is False, "drain-gate engaged in hot mode"
        assert "drain_hold_start" not in log.names(), log.events
        assert gauge(metrics.render(), "pacer_drain_hold") == 0.0
        # the engine queue is still observable in hot mode (no behaviour change)
        assert sched.engine_waiting == 3.0

        # releases are unaffected: the fast path still releases immediately
        for i in range(4):
            assert await sched.submit(mk_task(f"hot-{i}")) == "immediate"
        assert sched.in_flight == 4
        assert all(m == "immediate" for _, m, _ in releases), releases

        # and a queued task's hot ETA is not perturbed by any drain state
        for i in range(4, 7):
            assert await sched.submit(mk_task(f"hot-{i}")) == "queued"
        target = sched.get_task("hot-6")
        before = sched.eta_seconds(target)
        sched.observe_engine_sample(hit_rate=0.2, prefill_rate=1000.0,
                                    waiting=9.0, running=16.0,
                                    now=time.monotonic())
        assert sched.eta_model == "hot"
        assert sched.drain_hold is False
        assert abs(sched.eta_seconds(target) - before) <= 0.05, \
            "engine-queue samples perturbed the hot ETA"

    asyncio.run(scenario())


# ===========================================================================
# 3. anti-deadlock: a task is never drain-held longer than max_hold
# ===========================================================================
def test_drain_hold_escape_after_max_hold():
    async def scenario():
        cfg = make_cfg(max_in_flight=4, pace_ms=0, aging_seconds=600.0,
                       drain_max_hold_seconds=0.2)
        sched, log, metrics, releases = new_sched(cfg)
        in_memory_cold_hold(sched, waiting=2.0)
        runner = asyncio.create_task(sched.run())
        try:
            assert await sched.submit(mk_task("stuck-0")) == "queued"
            assert await sched.submit(mk_task("stuck-1")) == "queued"
            assert await _wait_for(lambda: sched.in_flight == 1, timeout=3.0), \
                "the queue stalled: no forced release"
            # exactly one forced release; the hold itself is still armed
            assert releases[0][0] == "stuck-0", releases
            assert sched.drain_hold is True, "escape must not disarm the gate"
            esc = log.find("drain_hold_escape")
            assert len(esc) == 1, log.events
            assert esc[0]["request_id"] == "stuck-0"
            assert esc[0]["held_s"] >= 0.2 and esc[0]["max_hold_seconds"] == 0.2
            assert esc[0]["engine_waiting"] == 2.0
            assert esc[0]["waited_s"] >= 0.2
            text = metrics.render()
            assert counter(text, "pacer_drain_hold_escapes_total") == 1.0
            # the second task is not released in the same escape window
            assert sched.in_flight == 1
            # ... but the next window releases it as well (bounded progress)
            assert await _wait_for(lambda: sched.in_flight == 2, timeout=3.0), \
                "escape timer did not restart"
            assert len(log.find("drain_hold_escape")) == 2
        finally:
            sched.stop()
            runner.cancel()
            await asyncio.gather(runner, return_exceptions=True)

    asyncio.run(scenario())


# ===========================================================================
# 4. aging outranks the drain-gate
# ===========================================================================
def test_aging_outranks_drain_gate():
    """A promoted (or aging-due) task is released while the hold is active."""

    async def promoted_is_released():
        cfg = make_cfg(max_in_flight=4, pace_ms=0, aging_seconds=600.0)
        sched, log, _m, releases = new_sched(cfg)
        in_memory_cold_hold(sched, waiting=3.0)
        runner = asyncio.create_task(sched.run())
        try:
            # a tier-20 document the aging loop already promoted to tier 0:
            # aging outranks the gate on both release paths (here the fast one)
            task = mk_task("aged-doc", tier=0)
            task.initial_tier = 20
            task.promotions = 1
            assert await sched.submit(task) == "immediate"
            assert sched.drain_hold is True, "aging must not disarm the gate"
            assert sched.in_flight == 1
            assert not log.find("drain_hold_escape"), \
                "released by the escape path, not by aging"
            assert releases[0][0] == "aged-doc"
        finally:
            sched.stop()
            runner.cancel()
            await asyncio.gather(runner, return_exceptions=True)

    async def promotion_still_fires_during_a_hold():
        # the slot is occupied, so the promotion can be observed in isolation
        cfg = make_cfg(max_in_flight=1, pace_ms=0, aging_seconds=0.2)
        sched, log, _m, _r = new_sched(cfg)
        in_memory_cold_hold(sched, waiting=3.0)
        busy = mk_task("busy", tier=0)
        sched._tasks[busy.request_id] = busy
        await sched._do_release(busy, "immediate")      # occupies the only slot
        assert sched.in_flight == 1
        aged = mk_task("still-aging", tier=10)
        assert await sched.submit(aged) == "queued"
        ager = asyncio.create_task(sched.aging_loop())
        try:
            assert await _wait_for(lambda: aged.promotions == 1, timeout=3.0), \
                "aging stopped while the drain-gate was holding"
            assert aged.tier == 0
            promo = log.find("aging_promotion")
            assert promo and promo[0]["request_id"] == "still-aging", log.events
            assert promo[0]["from_tier"] == 10 and promo[0]["to_tier"] == 0
            assert sched.drain_hold is True
        finally:
            sched.stop()
            ager.cancel()
            await asyncio.gather(ager, return_exceptions=True)

    async def aging_due_bypasses_the_gate_without_the_loop():
        # E128's only aging miss was a 0.48 s race: the task crossed 60 s
        # between the 1 s aging tick and the release.  A task already past the
        # threshold is released by the gate predicate itself.
        cfg = make_cfg(max_in_flight=4, pace_ms=0, aging_seconds=0.2)
        sched, log, _m, _r = new_sched(cfg)
        in_memory_cold_hold(sched, waiting=3.0)
        runner = asyncio.create_task(sched.run())
        try:
            task = mk_task("boundary", tier=20)
            assert await sched.submit(task) == "queued"
            assert await _wait_for(lambda: sched.in_flight == 1, timeout=3.0), \
                "an aging-due task was held by the drain-gate"
            assert task.promotions == 0, "released by the pacing path, not the loop"
            assert sched.drain_hold is True
            assert not log.find("drain_hold_escape")
        finally:
            sched.stop()
            runner.cancel()
            await asyncio.gather(runner, return_exceptions=True)

    asyncio.run(promoted_is_released())
    asyncio.run(promotion_still_fires_during_a_hold())
    asyncio.run(aging_due_bypasses_the_gate_without_the_loop())


# ===========================================================================
# 5. cold ETA consumes the LIVE hit rate / prefill rate, not the snapshot
# ===========================================================================
def test_cold_eta_uses_live_values_not_the_switch_snapshot():
    async def scenario():
        sched, log, _m, _r = new_sched(make_cfg(max_in_flight=16, pace_ms=100))
        for i in range(16):
            await sched.submit(mk_task(f"inf-{i}"))
        for i in range(20):
            await sched.submit(mk_task(f"q-{i}"))
        target = sched.get_task("q-19")
        # the mode switch samples a 0.60 hit rate (what used to be frozen)
        sched.apply_cold_state(True, 0.60, 5000.0)
        assert sched.cold_hit_rate == 0.60
        prefill_at_switch = sched._cold_prefill_est(target)
        eta_at_switch = sched.eta_seconds(target)
        # the next poll reports the real cold numbers (E128: 0.19-0.26)
        sched.observe_engine_sample(hit_rate=0.20, prefill_rate=4500.0,
                                    waiting=1.0, running=12.0,
                                    now=time.monotonic())
        assert abs(sched.cold_hit_rate - 0.20) < 1e-9
        assert abs(sched.cold_prefill_rate - 4500.0) < 1e-9
        assert sched._cold_prefill_est(target) > prefill_at_switch, \
            "cold ETA still uses the switch-time hit rate"
        assert sched.eta_seconds(target) > eta_at_switch
        # a zero prefill rate must not erase the measured one
        sched.observe_engine_sample(hit_rate=0.20, prefill_rate=0.0,
                                    waiting=0.0, running=8.0,
                                    now=time.monotonic())
        assert sched.cold_prefill_rate == 4500.0

    asyncio.run(scenario())


# ===========================================================================
# 6. fail-open: no waiting series / stale telemetry never holds releases
# ===========================================================================
def test_drain_gate_fails_open_and_respects_threshold():
    async def scenario():
        # (a) engine without vllm:num_requests_waiting -> no hold ever
        sched, log, metrics, _r = new_sched(make_cfg(cold_window_seconds=1.0))
        monitor = ColdPrefixMonitor(make_cfg(cold_window_seconds=1.0), log,
                                    metrics,
                                    on_change=sched.apply_cold_state,
                                    on_sample=sched.observe_engine_sample)
        monitor.observe(engine_metrics(0, 0, waiting=None), now=0.0)
        monitor.observe(engine_metrics(400, 1000, waiting=None), now=1.0)
        assert monitor.engine_waiting is None
        sched.apply_cold_state(True, 0.20, 4000.0)
        assert sched.drain_hold is False, "held on a missing waiting series"

        # (b) a hold armed on a fresh sample, then the gate stops polling:
        #     stale telemetry must release the hold (fail-open)
        sched2, log2, metrics2, _r2 = new_sched(make_cfg())
        in_memory_cold_hold(sched2, waiting=4.0)
        assert sched2.drain_hold is True
        sched2.engine_sample_mono -= (sched2.drain_stale_seconds + 5.0)
        task = mk_task("stale-0")
        assert sched2._drain_blocks(task, time.monotonic()) is False
        assert sched2.drain_hold is False
        assert log2.find("drain_hold_end")[0]["reason"] == "stale_sample"

        # (c) PACER_DRAIN_WAITING_THRESHOLD=1: waiting == 1 is not a hold
        sched3, log3, _m3, _r3 = new_sched(make_cfg(drain_waiting_threshold=1))
        in_memory_cold_hold(sched3, waiting=1.0)
        assert sched3.drain_hold is False
        sched3.observe_engine_sample(hit_rate=0.2, prefill_rate=4000.0,
                                     waiting=2.0, running=10.0,
                                     now=time.monotonic())
        assert sched3.drain_hold is True
        assert log3.find("drain_hold_start")[0]["drain_waiting_threshold"] == 1

        # (d) switching the gate off / leaving cold mode disarms it at once
        sched3.apply_cold_state(False, 0.95, 4000.0)
        assert sched3.drain_hold is False
        assert log3.find("drain_hold_end")[-1]["reason"] == "hot_mode"

    asyncio.run(scenario())


# ===========================================================================
# 7. end-to-end through the real code path (mock engine /metrics)
# ===========================================================================
def test_drain_gate_end_to_end_via_mock_engine(pacer, tmp_path):
    """cold + engine waiting=3 -> the request waits in Pacer, not the engine."""
    pacer(PACER_MAX_IN_FLIGHT=16, PACER_COLD_MAX_IN_FLIGHT=12,
          PACER_COLD_WINDOW_SECONDS=1.0, PACER_COLD_WINDOWS=2,
          PACER_DRAIN_MAX_HOLD_SECONDS=30)
    log_path = tmp_path / "pacer.log"
    mock.set(delay_ms=300, prefix_queries_step=1000, prefix_hit_ratio=0.40,
             prompt_tokens_step=8000, engine_waiting=3.0)

    def status():
        return httpx.get(BASE + "/queue/status", timeout=5).json()

    def wait_until(pred, timeout=15.0):
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            last = status()
            if pred(last):
                return last
            time.sleep(0.1)
        pytest.fail(f"condition not met; last status={last}; "
                    f"events={[e['event'] for e in parse_pacer_log(log_path)]}")

    st = wait_until(lambda s: s["cold_mode"] is True and s["drain_hold"] is True)
    assert st["effective_max_in_flight"] == 12
    assert st["drain"]["engine_waiting"] == 3.0, st["drain"]
    assert st["config"]["drain_gate_enabled"] is True
    assert st["config"]["drain_max_hold_seconds"] == 30.0
    text = httpx.get(BASE + "/metrics", timeout=5).text
    assert gauge(text, "pacer_drain_hold") == 1.0, text[-600:]
    assert gauge(text, "pacer_engine_waiting") == 3.0
    start = [e for e in parse_pacer_log(log_path) if e["event"] == "drain_hold_start"]
    assert start and start[0]["engine_waiting"] == 3.0, start

    # a request submitted now must queue instead of being released into the
    # engine's parked queue
    result: dict = {}

    def call():
        result["r"] = post_chat(BASE, "冷模式排空门控", max_tokens=4)

    t = threading.Thread(target=call, daemon=True)
    t.start()
    deadline = time.time() + 5.0
    while time.time() < deadline:
        st = status()
        if st["queue_depth"] >= 1:
            break
        time.sleep(0.05)
    assert st["queue_depth"] >= 1, st
    assert st["in_flight"] == 0, "released while the engine was waiting"
    time.sleep(1.0)                      # > 3 polls: still no release
    st = status()
    assert st["in_flight"] == 0 and st["queue_depth"] >= 1, st
    assert st["drain_hold"] is True

    # engine drains -> the first zero poll resumes the release
    mock.set(engine_waiting=0.0)
    t.join(timeout=15)
    assert not t.is_alive(), "request never completed after the hold ended"
    assert result["r"]["ok"], result["r"]
    st = wait_until(lambda s: s["drain_hold"] is False)
    assert st["drain"]["holds_total"] >= 1
    end = [e for e in parse_pacer_log(log_path) if e["event"] == "drain_hold_end"]
    assert end and end[0]["reason"] == "engine_waiting_zero", end
    assert end[0]["held_seconds"] > 0.5, end
    text = httpx.get(BASE + "/metrics", timeout=5).text
    assert gauge(text, "pacer_drain_hold") == 0.0
    assert counter(text, "pacer_drain_hold_seconds_total") > 0.5
    assert counter(text, "pacer_drain_hold_escapes_total") == 0.0
    assert "drain_hold_escape" not in [e["event"] for e in
                                       parse_pacer_log(log_path)]


# ===========================================================================
# 8. E128 §6.1: /queue/status cold fields are live, not frozen
# ===========================================================================
def test_queue_status_cold_fields_are_live(pacer, tmp_path):
    pacer(PACER_MAX_IN_FLIGHT=16, PACER_COLD_WINDOW_SECONDS=1.0,
          PACER_COLD_WINDOWS=2)
    log_path = tmp_path / "pacer.log"
    mock.set(prefix_queries_step=1000, prefix_hit_ratio=0.40,
             prompt_tokens_step=8000)

    def status():
        return httpx.get(BASE + "/queue/status", timeout=5).json()

    deadline = time.time() + 15.0
    first = None
    while time.time() < deadline:
        st = status()
        if st["cold_mode"] is True and st["prefix_hit_rate"] > 0:
            first = st
            break
        time.sleep(0.1)
    assert first is not None, "cold mode never engaged"
    assert 0.3 <= first["prefix_hit_rate"] <= 0.5, first
    assert first["prefill_tokens_per_sec"] > 1000.0, first

    # move the engine to a different hit rate + prefill rate and confirm the
    # endpoint follows it (E128 measured a single frozen 0.5977 / 5,781 for the
    # whole 1,232 s cold window)
    mock.set(prefix_hit_ratio=0.05, prompt_tokens_step=800)
    time.sleep(2.5)                      # > 2 rolling windows (1 s each)
    second = status()
    assert second["prefix_hit_rate"] != first["prefix_hit_rate"], second
    assert second["prefix_hit_rate"] < 0.20, second
    assert second["prefill_tokens_per_sec"] != first["prefill_tokens_per_sec"], \
        second
    assert second["prefill_tokens_per_sec"] < first["prefill_tokens_per_sec"], \
        second
    # the mode/cap fields still move only on transitions
    assert second["cold_mode"] is True
    assert second["effective_max_in_flight"] == first["effective_max_in_flight"]
    # the gauge and the API agree on the live value
    text = httpx.get(BASE + "/metrics", timeout=5).text
    assert abs(gauge(text, "pacer_prefix_hit_rate")
               - second["prefix_hit_rate"]) < 0.02, text[-400:]


# ===========================================================================
# 9. configuration
# ===========================================================================
def test_config_parses_drain_knobs(monkeypatch):
    for k in list(os.environ):
        if k.startswith("PACER_DRAIN_"):
            monkeypatch.delenv(k, raising=False)
    cfg = Config.from_env()
    assert (cfg.drain_gate_enabled, cfg.drain_max_hold_seconds,
            cfg.drain_waiting_threshold) == (True, 30.0, 0)

    monkeypatch.setenv("PACER_DRAIN_GATE_ENABLED", "false")
    monkeypatch.setenv("PACER_DRAIN_MAX_HOLD_SECONDS", "12.5")
    monkeypatch.setenv("PACER_DRAIN_WAITING_THRESHOLD", "1")
    cfg = Config.from_env()
    assert (cfg.drain_gate_enabled, cfg.drain_max_hold_seconds,
            cfg.drain_waiting_threshold) == (False, 12.5, 1)

    monkeypatch.setenv("PACER_DRAIN_MAX_HOLD_SECONDS", "0")
    with pytest.raises(ValueError):
        Config.from_env()
    monkeypatch.setenv("PACER_DRAIN_MAX_HOLD_SECONDS", "30")
    monkeypatch.setenv("PACER_DRAIN_WAITING_THRESHOLD", "-1")
    with pytest.raises(ValueError):
        Config.from_env()
