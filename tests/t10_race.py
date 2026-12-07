"""T10 regression tests: concurrency/accounting races (P0 B1 / B2 / B4 / M9).

These are the review probes from
`runs/b-moe-20261117/pacer_review_probe/probe_sched.py` adapted into
assertions: the probe helpers (FakeCfg/FakeLog/FakeMetrics/mk) are imported
directly, the scenarios are the same ones that demonstrated the bugs.

Run:  cd workspace/pacer && python -m pytest tests/t10_race.py -q
"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

PACER_DIR = Path(__file__).resolve().parent.parent
WORKSPACE = PACER_DIR.parent
PROBE_DIR = WORKSPACE / "runs" / "b-moe-20261117" / "pacer_review_probe"
sys.path.insert(0, str(PACER_DIR))
sys.path.insert(0, str(PROBE_DIR))

from pacer.queueing import HEAP_SLACK, Scheduler  # noqa: E402
from probe_sched import FakeCfg, FakeLog, FakeMetrics, mk  # noqa: E402


def count(metrics, name: str, labels: dict | None = None) -> float:
    key = (name, tuple(sorted((labels or {}).items())))
    return metrics.counters.get(key, 0.0)


async def _stop(sched, runner) -> None:
    sched.stop()
    runner.cancel()
    await asyncio.gather(runner, return_exceptions=True)


# --------------------------------------------------------------- B1 / T10-A
def test_b1_disconnect_inside_release_window_does_not_leak():
    """Probe A scenario: slow persistence + cancel during the release window.

    Before the fix cancel() overwrote state 'released' -> 'cancelled' without
    rolling back in_flight, leaking the slot forever.  Now the release signal
    is set before persistence starts and cancel() only affects queued tasks.
    """

    async def scenario():
        log, metrics = FakeLog(), FakeMetrics()

        async def slow_on_release(task, mode):
            await asyncio.sleep(0.05)          # stands in for a DB commit

        cfg = FakeCfg()
        cfg.max_in_flight = 1
        sched = Scheduler(cfg, log, metrics, slow_on_release)
        holder = mk("holder")
        await sched.submit(holder)
        victim = mk("victim")
        assert await sched.submit(victim) == "queued"

        # exactly what Scheduler.run() does for the head of the queue
        rel = asyncio.create_task(sched._do_release(victim, "paced"))
        await asyncio.sleep(0.01)              # inside on_release's DB await
        # B1: the release signal must already be visible (signal before persist)
        assert victim.released.is_set(), "release signal gated by persistence"
        # B1: cancel() must refuse a task that already owns a slot
        assert await sched.cancel(victim) is False
        assert victim.state == "released"
        await rel
        assert sched.in_flight == 2

        await sched.complete(holder, ok=True, stats=None)
        await sched.complete(victim, ok=True, stats=None)
        assert sched.in_flight == 0
        assert victim.request_id not in sched._inflight
        assert victim.request_id not in sched._tasks
        assert count(metrics, "pacer_accounting_violations_total") == 0

    asyncio.run(scenario())


def test_b1_invariant_selfcheck_reclaims_leaked_slot():
    """B1.3: in_flight ⊄ released is detected, counted and force-reclaimed."""

    async def scenario():
        log, metrics = FakeLog(), FakeMetrics()

        async def on_release(task, mode):
            task.released.set()

        cfg = FakeCfg()
        sched = Scheduler(cfg, log, metrics, on_release)
        t = mk("leaked")
        await sched.submit(t)
        assert sched.in_flight == 1
        sched._tasks.pop("leaked")            # simulate a historical leak
        assert sched.is_inflight("leaked")
        sched._check_invariants()
        assert sched.in_flight == 0
        assert not sched.is_inflight("leaked")
        assert count(metrics, "pacer_accounting_violations_total",
                     {"reason": "in_flight_not_released"}) == 1
        assert any(name == "accounting_violation" for name, _ in log.events)

    asyncio.run(scenario())


# --------------------------------------------------------------- B2 / T10-B
def test_b2_release_loop_survives_persistence_failure():
    """Probe B scenario: store.mark_released raises 'database is locked'.

    The loop must keep running, count the error and keep releasing tasks.
    """

    async def scenario():
        log, metrics = FakeLog(), FakeMetrics()
        calls = {"n": 0}

        async def flaky_on_release(task, mode):
            calls["n"] += 1
            if calls["n"] >= 2:
                raise RuntimeError("database is locked")

        cfg = FakeCfg()
        cfg.max_in_flight = 1
        cfg.pace_ms = 20
        sched = Scheduler(cfg, log, metrics, flaky_on_release)
        runner = asyncio.create_task(sched.run())
        a = mk("a")
        await sched.submit(a)                    # release #1 succeeds
        b = mk("b")
        assert await sched.submit(b) == "queued"
        await sched.complete(a, ok=True, stats=None)   # run() releases b -> raises
        await asyncio.sleep(0.4)
        assert not runner.done(), "release loop died on a persistence error"
        assert b.released.is_set(), "task b was never released"
        assert count(metrics, "pacer_loop_errors_total",
                     {"loop": "release_persist"}) >= 1
        assert any(name == "loop_error" for name, _ in log.events)

        # and the same loop still serves later requests
        c = mk("c")
        assert await sched.submit(c) == "queued"
        await sched.complete(b, ok=True, stats=None)
        await asyncio.sleep(0.4)
        assert c.released.is_set()
        assert not runner.done()
        await _stop(sched, runner)

    asyncio.run(scenario())


def test_b2_loop_body_exception_is_supervised():
    """A failure inside the loop body (not just on_release) must not end it."""

    async def scenario():
        log, metrics = FakeLog(), FakeMetrics()

        async def on_release(task, mode):
            task.released.set()

        cfg = FakeCfg()
        cfg.max_in_flight = 1
        cfg.pace_ms = 20
        sched = Scheduler(cfg, log, metrics, on_release)
        orig = sched._update_stall
        fired = {"done": False}

        def flaky_stall_check():
            if not fired["done"]:
                fired["done"] = True
                raise RuntimeError("introspection blew up")
            orig()

        sched._update_stall = flaky_stall_check
        runner = asyncio.create_task(sched.run())
        a = mk("a")
        await sched.submit(a)                    # immediate, loop untouched yet
        b = mk("b")
        assert await sched.submit(b) == "queued"
        await sched.complete(a, ok=True, stats=None)
        await asyncio.sleep(0.5)                 # loop raises once, backs off, retries
        assert not runner.done(), "loop died on a body exception"
        assert b.released.is_set()
        assert count(metrics, "pacer_loop_errors_total", {"loop": "release"}) >= 1
        await _stop(sched, runner)

    asyncio.run(scenario())


# --------------------------------------------------------------- B4 / T10-D
def test_b4_complete_is_idempotent_and_never_negative():
    """Probe E scenario: a double complete used to push in_flight to -1."""

    async def scenario():
        log, metrics = FakeLog(), FakeMetrics()

        async def on_release(task, mode):
            task.released.set()

        cfg = FakeCfg()
        sched = Scheduler(cfg, log, metrics, on_release)
        t = mk("x")
        await sched.submit(t)
        await sched.complete(t, ok=True, stats=None)
        await sched.complete(t, ok=True, stats=None)   # finalize + error path
        assert sched.in_flight == 0, f"in_flight={sched.in_flight} (must clamp)"
        assert t.request_id not in sched._tasks
        assert count(metrics, "pacer_accounting_violations_total",
                     {"reason": "duplicate_complete"}) == 1
        assert any(name == "accounting_violation" for name, _ in log.events)

        # completing a task that was never released must not decrement either
        never = mk("never")
        await sched.complete(never, ok=True, stats=None)
        assert sched.in_flight == 0

    asyncio.run(scenario())


# --------------------------------------------------------------- M4 leak
def test_m4_cancelled_tasks_are_not_retained():
    """P1/M4: 200 cancelled tasks must not stay in `_tasks` (body bytes) and
    must not leave unbounded zombie entries in the heap."""
    async def scenario():
        log, metrics = FakeLog(), FakeMetrics()

        async def on_release(task, mode):
            task.released.set()

        cfg = FakeCfg()
        cfg.max_in_flight = 1
        cfg.pace_ms = 20
        sched = Scheduler(cfg, log, metrics, on_release)
        runner = asyncio.create_task(sched.run())
        holder = mk("holder")
        await sched.submit(holder)                 # owns the only slot
        for i in range(200):
            t = mk(f"c{i}")
            assert await sched.submit(t) == "queued"
            assert await sched.cancel(t, reason="admin_delete") is True
        await asyncio.sleep(0.05)
        assert len(sched._tasks) == 1, len(sched._tasks)   # holder only
        assert sched.queue_depth() == 0
        assert len(sched._heap) <= HEAP_SLACK, len(sched._heap)
        assert metrics.gauges[("pacer_tasks_tracked", ())] == 1
        assert count(metrics, "pacer_cancelled_total",
                     {"reason": "admin_delete"}) == 200

        # the release + complete paths keep working after the mass cancels
        fresh = mk("fresh")
        assert await sched.submit(fresh) == "queued"
        await sched.complete(holder, ok=True, stats=None)
        await asyncio.sleep(0.4)
        assert fresh.released.is_set(), "release path broke after mass cancels"
        await sched.complete(fresh, ok=True, stats=None)
        assert sched.in_flight == 0
        assert len(sched._tasks) == 0
        assert count(metrics, "pacer_completed_total") == 2
        assert metrics.gauges[("pacer_tasks_tracked", ())] == 0
        await _stop(sched, runner)

    asyncio.run(scenario())


def test_m4_heap_rebuild_collapses_stale_entries():
    """P1/M4: zombie heap entries are collapsed once they outnumber the queue."""
    async def scenario():
        log, metrics = FakeLog(), FakeMetrics()

        async def on_release(task, mode):
            task.released.set()

        cfg = FakeCfg()
        cfg.max_in_flight = 1
        cfg.pace_ms = 100000                      # park releases
        sched = Scheduler(cfg, log, metrics, on_release)
        await sched.submit(mk("holder"))          # fills the only slot
        assert count(metrics, "pacer_heap_rebuilds_total") == 0
        for i in range(150):
            t = mk(f"z{i}")
            await sched.submit(t)
            await sched.cancel(t, reason="client_disconnected")
        assert count(metrics, "pacer_heap_rebuilds_total") >= 1
        assert len(sched._heap) <= HEAP_SLACK, len(sched._heap)
        assert any(name == "heap_rebuild" for name, _ in log.events)
        assert len(sched._tasks) == 1

        # a live queued task survives rebuilds and keeps the correct position
        live = mk("live")
        await sched.submit(live)
        assert sched.position("live") == 1, sched.position("live")
        assert len(sched._heap) <= HEAP_SLACK + 1, len(sched._heap)
        head, task = sched._peek()
        assert task.request_id == "live", head

    asyncio.run(scenario())


# --------------------------------------------------------------- M9 stall
def test_m9_saturated_no_release_is_flagged_as_stall():
    """M9: in_flight at cap + queue non-empty + no release -> stalled flag."""

    async def scenario():
        log, metrics = FakeLog(), FakeMetrics()

        async def on_release(task, mode):
            task.released.set()

        cfg = FakeCfg()
        cfg.max_in_flight = 1
        cfg.pace_ms = 0
        cfg.stall_seconds = 0.2
        sched = Scheduler(cfg, log, metrics, on_release)
        runner = asyncio.create_task(sched.run())
        holder = mk("holder")
        await sched.submit(holder)               # fills the only slot
        queued = mk("queued")
        assert await sched.submit(queued) == "queued"
        await asyncio.sleep(1.5)     # loop tick is 1 s when the queue waits
        assert sched.stalled is True
        assert metrics.gauges[("pacer_scheduler_stalled", ())] == 1
        assert count(metrics, "pacer_scheduler_stall_total") == 1
        assert any(name == "scheduler_stall" for name, _ in log.events)
        # freeing the slot releases the queued task -> stall clears
        await sched.complete(holder, ok=True, stats=None)
        await asyncio.sleep(1.5)
        assert sched.stalled is False
        assert metrics.gauges[("pacer_scheduler_stalled", ())] == 0
        await _stop(sched, runner)

    asyncio.run(scenario())
