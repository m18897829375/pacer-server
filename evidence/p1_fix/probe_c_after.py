"""Re-run the review's code-level probe C (cancelled tasks retained) after the
P1/M4 fix.  Only probe C is executed; no file under runs/ is written.

Before (review, pacer_code_review.md M4):
    [C] after 200 cancelled: _tasks=201 heap=200 queue_depth=0
"""
import asyncio
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
PACER_DIR = HERE.parent.parent
PROBE_DIR = PACER_DIR.parent / "runs" / "b-moe-20261117" / "pacer_review_probe"
sys.path.insert(0, str(PROBE_DIR))
sys.path.insert(0, str(PACER_DIR))

from pacer.queueing import Scheduler  # noqa: E402
from probe_sched import FakeCfg, FakeLog, FakeMetrics, mk  # noqa: E402


async def main():
    log, metrics = FakeLog(), FakeMetrics()

    async def on_release(task, mode):
        task.released.set()

    cfg = FakeCfg()
    cfg.max_in_flight = 1
    cfg.pace_ms = 100000
    sched = Scheduler(cfg, log, metrics, on_release)
    await sched.submit(mk("holder"))
    for i in range(200):
        t = mk(f"c{i}")
        await sched.submit(t)
        await sched.cancel(t, reason="admin_delete")
    print(f"[C] after 200 cancelled: _tasks={len(sched._tasks)}"
          f" heap={len(sched._heap)} queue_depth={sched.queue_depth()}"
          f" tasks_tracked_gauge="
          f"{metrics.gauges[('pacer_tasks_tracked', ())]}")
    import time
    t0 = time.perf_counter()
    for _ in range(200):
        sched.queue_depth(); sched.depth_by_tier(); sched.position("holder")
    print(f"[C] 200x O(n) introspection over retained tasks:"
          f" {(time.perf_counter()-t0)*1000:.1f} ms")
    print(f"[C] heap_rebuilds={metrics.counters.get(('pacer_heap_rebuilds_total', ()), 0)}"
          f" cancelled_total={metrics.counters.get(('pacer_cancelled_total', (('reason', 'admin_delete'),)), 0)}")
    sched.stop()
    return len(sched._tasks)


asyncio.run(main())
