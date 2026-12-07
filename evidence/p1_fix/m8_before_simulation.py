"""Measure the M8 "before" state without changing the production code path.

The old `render()` only emitted series that had been written, and `_DECLARED`
was used for the `# TYPE` line only.  This script disables the P1 seeding and
replays exactly the writes the old startup path performed (first gate poll +
first aging tick, ~1-2 s after start), then reports which declared families
still have no series - i.e. what a cold-start scrape used to look like.
"""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent))

from pacer.metrics import DECLARED_FAMILIES, Metrics  # noqa: E402

m = Metrics()
m._seed_locked = lambda: None          # behave like the pre-P1 render()

# Writes the pre-P1 startup could produce with zero requests:
#   KvGate._poll_once -> kv_usage_perc / kv_degraded  (gate_open only on change)
#   Scheduler.aging_loop -> in_flight / queue_depth{tier} / oldest
m.set_gauge("pacer_kv_usage_perc", 0.0)
m.set_gauge("pacer_kv_degraded", 0.0)
m.set_gauge("pacer_in_flight", 0.0)
for tier in (0, 10, 20):
    m.set_gauge("pacer_queue_depth", 0, {"tier": tier})
m.set_gauge("pacer_oldest_queue_wait_seconds", 0.0)

text = m.render()
present = {line.split(" ", 1)[0].split("{", 1)[0] for line in text.splitlines()
           if line and not line.startswith("#")}
missing = [n for n in DECLARED_FAMILIES if n not in present]
P1_NEW = {"pacer_heap_rebuilds_total", "pacer_retention_purged_total",
          "pacer_tasks_tracked"}
counters_hist = [n for n in missing
                 if n not in ("pacer_gate_open", "pacer_scheduler_stalled",
                              "pacer_tasks_tracked")]
pre_existing_15 = [n for n in counters_hist if n not in P1_NEW]
print({"declared_families": len(DECLARED_FAMILIES),
       "present_without_p1_seed": len(present),
       "missing_without_p1_seed": len(missing)})
print("missing counter/histogram families:", len(counters_hist),
      f"= the review's 15 ({len(pre_existing_15)}) + P1 new "
      f"{len(set(counters_hist) - set(pre_existing_15))}")
for name in pre_existing_15:
    print("  -", name, "-> after P1: present (0 / zero buckets)")
print("missing gauges without P1 initialisation:",
      [n for n in missing if n not in counters_hist])
