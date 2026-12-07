"""Minimal Prometheus text exposition: counters, gauges, tiered histograms."""
from __future__ import annotations

import threading

DEFAULT_BUCKETS = (0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 120.0, 600.0)

# E122: "release -> forward()" is measured in milliseconds, so its histogram
# needs ms-sized buckets instead of the default second-sized set used for
# queue waits (a 180 s stall must be visible as its own bucket).
MS_BUCKETS = (1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0,
              2500.0, 5000.0, 10000.0, 30000.0, 60000.0, 120000.0,
              180000.0, 300000.0)
BUCKETS_BY_NAME = {"pacer_forward_start_delay_ms": MS_BUCKETS}

# Priority tiers live here (not imported from queueing) so metrics.py stays a
# leaf module: only used to seed the per-tier series at a cold start.
TIER_VALUES = (0, 10, 20)


def buckets_for(name: str) -> tuple:
    return BUCKETS_BY_NAME.get(name, DEFAULT_BUCKETS)


_DECLARED = {
    "pacer_enqueued_total": "counter",
    "pacer_released_total": "counter",
    "pacer_completed_total": "counter",
    "pacer_failed_total": "counter",
    "pacer_aging_promotions_total": "counter",
    "pacer_gate_transitions_total": "counter",
    # P0 hardening (B1/B2/B4/M5/M6/M9/M12)
    "pacer_cancelled_total": "counter",
    "pacer_stream_errors_total": "counter",
    "pacer_accounting_violations_total": "counter",
    "pacer_loop_errors_total": "counter",
    "pacer_scheduler_stall_total": "counter",
    "pacer_internal_errors_total": "counter",
    # E122: released-but-never-forwarded detection
    "pacer_forward_stalls_total": "counter",
    # P1 hardening (M2/M4)
    "pacer_heap_rebuilds_total": "counter",
    "pacer_retention_purged_total": "counter",
    # E127/S4: cold-prefix adaptation
    "pacer_cold_mode_transitions_total": "counter",
    # E129: cold drain-gate (release rhythm follows the engine's prefill drain)
    "pacer_drain_hold_seconds_total": "counter",
    "pacer_drain_hold_escapes_total": "counter",
    "pacer_queue_wait_seconds": "histogram",
    "pacer_forward_start_delay_ms": "histogram",
    "pacer_in_flight": "gauge",
    "pacer_queue_depth": "gauge",
    "pacer_kv_usage_perc": "gauge",
    "pacer_gate_open": "gauge",
    "pacer_kv_degraded": "gauge",
    "pacer_oldest_queue_wait_seconds": "gauge",
    "pacer_scheduler_stalled": "gauge",
    "pacer_tasks_tracked": "gauge",
    # E127/S4: cold-prefix adaptation (effective cap, mode, engine hit/prefill)
    "pacer_effective_max_in_flight": "gauge",
    "pacer_cold_mode": "gauge",
    "pacer_prefix_hit_rate": "gauge",
    "pacer_prefill_tokens_per_sec": "gauge",
    # E129: drain-gate state + the engine queue it follows
    "pacer_drain_hold": "gauge",
    "pacer_engine_waiting": "gauge",
    "pacer_engine_running": "gauge",
}

DECLARED_FAMILIES = tuple(sorted(_DECLARED))

# M8: cold-start series.  `render()` used to expose only the series that had
# actually been written, so right after a restart every counter/histogram was
# missing (rate(...)=no data, histogram_quantile(...)=no data) and
# `pacer_gate_open` looked identical to "nobody knows".  These seeds fill in
# the closed label domains Pacer itself emits, so a scrape at t=0 already sees
# `pacer_completed_total 0`, `pacer_cancelled_total{reason="client_closed"} 0`,
# a zero-bucket queue-wait histogram and `pacer_gate_open 1`.
# Seeding is idempotent and never overwrites a real sample: only keys that are
# absent are created, and only inside render()/selfcheck().
_SEED: dict[str, list[tuple[dict, float]]] = {
    "pacer_enqueued_total": [({"tier": t}, 0.0) for t in TIER_VALUES],
    "pacer_released_total": [({"tier": t, "mode": m}, 0.0)
                             for t in TIER_VALUES
                             for m in ("immediate", "paced")],
    "pacer_completed_total": [({}, 0.0)],
    "pacer_failed_total": [({}, 0.0)],
    "pacer_aging_promotions_total": [({"from": 20, "to": 10}, 0.0),
                                     ({"from": 10, "to": 0}, 0.0)],
    "pacer_gate_transitions_total": [({"to": "open"}, 0.0),
                                     ({"to": "closed"}, 0.0)],
    "pacer_cancelled_total": [({"reason": r}, 0.0) for r in
                              ("admin_delete", "client_disconnected",
                               "queue_timeout", "client_closed")],
    "pacer_stream_errors_total": [({"stage": s}, 0.0) for s in
                                  ("stream", "finalize", "connect")],
    "pacer_accounting_violations_total": [
        ({"reason": r}, 0.0) for r in
        ("duplicate_complete", "negative_in_flight",
         "in_flight_not_released", "finalizer_error")],
    "pacer_loop_errors_total": [({"loop": l}, 0.0) for l in
                                ("release", "aging", "release_persist",
                                 "watchdog", "retention")],
    "pacer_scheduler_stall_total": [({}, 0.0)],
    "pacer_internal_errors_total": [({}, 0.0)],
    "pacer_forward_stalls_total": [({"stage": s}, 0.0) for s in
                                   ("watchdog", "late_forward")],
    "pacer_heap_rebuilds_total": [({}, 0.0)],
    "pacer_retention_purged_total": [({}, 0.0)],
    "pacer_cold_mode_transitions_total": [({"to": t}, 0.0)
                                          for t in ("on", "off")],
    "pacer_drain_hold_seconds_total": [({}, 0.0)],
    "pacer_drain_hold_escapes_total": [({}, 0.0)],
    "pacer_queue_wait_seconds": [({}, 0.0)],
    "pacer_forward_start_delay_ms": [({}, 0.0)],
    "pacer_in_flight": [({}, 0.0)],
    "pacer_queue_depth": [({"tier": t}, 0.0) for t in TIER_VALUES],
    "pacer_kv_usage_perc": [({}, 0.0)],
    "pacer_gate_open": [({}, 1.0)],       # the gate starts open (fail-open)
    "pacer_kv_degraded": [({}, 0.0)],
    "pacer_oldest_queue_wait_seconds": [({}, 0.0)],
    "pacer_scheduler_stalled": [({}, 0.0)],
    "pacer_tasks_tracked": [({}, 0.0)],
    "pacer_effective_max_in_flight": [({}, 0.0)],
    "pacer_cold_mode": [({}, 0.0)],
    "pacer_prefix_hit_rate": [({}, 0.0)],
    "pacer_prefill_tokens_per_sec": [({}, 0.0)],
    "pacer_drain_hold": [({}, 0.0)],
    "pacer_engine_waiting": [({}, 0.0)],
    "pacer_engine_running": [({}, 0.0)],
}


def _label_key(labels: dict | None) -> tuple:
    return tuple(sorted((labels or {}).items()))


def _label_str(key: tuple) -> str:
    if not key:
        return ""
    inner = ",".join(f'{k}="{v}"' for k, v in key)
    return "{" + inner + "}"


def _series_base(token: str) -> str:
    """Map an exposition sample name back to its declared family name."""
    base = token.split("{", 1)[0]
    for suffix in ("_bucket", "_sum", "_count"):
        if base.endswith(suffix) and base[:-len(suffix)] in _DECLARED:
            return base[:-len(suffix)]
    return base


class Metrics:
    def __init__(self):
        self._lock = threading.Lock()
        self._counters: dict[tuple, float] = {}
        self._gauges: dict[tuple, float] = {}
        # name -> label_key -> {"buckets": {le: n}, "sum": float, "count": int}
        self._hist: dict[str, dict[tuple, dict]] = {}

    def inc(self, name: str, labels: dict | None = None, value: float = 1.0) -> None:
        with self._lock:
            k = (name, _label_key(labels))
            self._counters[k] = self._counters.get(k, 0.0) + value

    def set_gauge(self, name: str, value: float, labels: dict | None = None) -> None:
        with self._lock:
            self._gauges[(name, _label_key(labels))] = float(value)

    def observe(self, name: str, value: float, labels: dict | None = None) -> None:
        with self._lock:
            series = self._hist.setdefault(name, {})
            lk = _label_key(labels)
            buckets = buckets_for(name)
            h = series.setdefault(
                lk, {"buckets": {le: 0 for le in buckets}, "sum": 0.0, "count": 0}
            )
            for le in buckets:
                if value <= le:
                    h["buckets"][le] += 1
            h["sum"] += value
            h["count"] += 1

    def _seed_locked(self) -> None:
        """M8: create the zero series for every declared family (idempotent)."""
        for name, kind in _DECLARED.items():
            seeds = _SEED.get(name) or [({}, 0.0)]
            if kind == "histogram":
                series = self._hist.setdefault(name, {})
                for labels, _value in seeds:
                    series.setdefault(
                        _label_key(labels),
                        {"buckets": {le: 0 for le in buckets_for(name)},
                         "sum": 0.0, "count": 0},
                    )
            elif kind == "gauge":
                for labels, value in seeds:
                    self._gauges.setdefault((name, _label_key(labels)),
                                            float(value))
            else:
                for labels, _value in seeds:
                    self._counters.setdefault((name, _label_key(labels)), 0.0)

    def render(self) -> str:
        lines: list[str] = []
        with self._lock:
            self._seed_locked()
            names = sorted({n for n, _ in self._counters} | {n for n, _ in self._gauges}
                           | set(self._hist) | set(_DECLARED))
            for name in names:
                kind = _DECLARED.get(name, "counter")
                lines.append(f"# TYPE {name} {kind}")
                if kind == "histogram":
                    for lk, h in sorted(self._hist.get(name, {}).items()):
                        for le in buckets_for(name):
                            lbl = _label_str(lk + (("le", le),))
                            lines.append(f"{name}_bucket{lbl} {h['buckets'][le]}")
                        lines.append(f"{name}_bucket{_label_str(lk + (('le', '+Inf'),))} {h['count']}")
                        lines.append(f"{name}_sum{_label_str(lk)} {round(h['sum'], 6)}")
                        lines.append(f"{name}_count{_label_str(lk)} {h['count']}")
                else:
                    src = self._counters if kind == "counter" else self._gauges
                    for (n, lk), v in sorted(src.items()):
                        if n == name:
                            lines.append(f"{name}{_label_str(lk)} {v}")
        return "\n".join(lines) + "\n"

    def selfcheck(self) -> list[str]:
        """M8: declared families that still have no series (should be empty)."""
        present = {_series_base(line.split(" ", 1)[0])
                   for line in self.render().splitlines()
                   if line and not line.startswith("#")}
        return sorted(set(_DECLARED) - present)
