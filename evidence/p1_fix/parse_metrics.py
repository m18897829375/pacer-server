"""Strict validation of the cold-start /metrics exposition (P1/M8).

`prometheus_client` is not installed in this environment, so this script
implements the equivalent checks the review asked for:
  * every non-comment line parses as `name{labels} value` with a float value;
  * every declared family has at least one series;
  * no duplicate (name, labels) series;
  * histogram buckets are monotonic, `+Inf == _count`, and `_count`/`_sum` exist;
  * the scrape happened with zero traffic (all "traffic" counters are 0).
"""
import math
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
import sys

sys.path.insert(0, str(HERE.parent.parent))

from pacer.metrics import DECLARED_FAMILIES  # noqa: E402

SAMPLE = re.compile(r'^(?P<name>[a-zA-Z_:][a-zA-Z0-9_:]*)(?P<labels>\{[^}]*\})?'
                    r'\s+(?P<value>[-+]?[0-9]*\.?[0-9]+(?:[eE][-+]?[0-9]+)?)$')
LABEL = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"')


def _is_le(value) -> bool:
    try:
        float(value)
        return True
    except (TypeError, ValueError):
        return False

text = (HERE / "metrics_cold_start.txt").read_text(encoding="utf-8")
samples: dict[tuple, float] = {}
types: dict[str, str] = {}
series_by_family: dict[str, list] = {}
bad = []
for line in text.splitlines():
    if not line.strip():
        continue
    if line.startswith("# TYPE "):
        _, _, name, kind = line.split(" ", 3)
        types[name] = kind
        continue
    if line.startswith("#"):
        continue
    m = SAMPLE.match(line)
    if not m:
        bad.append(line)
        continue
    labels = tuple(sorted(LABEL.findall(m.group("labels") or "")))
    key = (m.group("name"), labels)
    if key in samples:
        bad.append(f"duplicate series: {key}")
    samples[key] = float(m.group("value"))
    base = m.group("name")
    for suffix in ("_bucket", "_sum", "_count"):
        if base.endswith(suffix) and base[:-len(suffix)] in DECLARED_FAMILIES:
            base = base[:-len(suffix)]
            break
    series_by_family.setdefault(base, []).append((labels, m.group("name"),
                                                  float(m.group("value"))))

missing = [n for n in DECLARED_FAMILIES if n not in series_by_family]
undeclared_type = [n for n in series_by_family if n not in types]

# histogram invariants
hist_errors = []
for name, kind in types.items():
    if kind != "histogram":
        continue
    rows = series_by_family.get(name, [])
    by_label: dict[tuple, dict] = {}
    for labels, sname, value in rows:
        le = dict(labels).get("le")
        by_label.setdefault(tuple(k for k in labels if k[0] != "le"), {})[
            le if le is not None else sname] = value
    for lbl, vals in by_label.items():
        count = vals.get(f"{name}_count")
        ssum = vals.get(f"{name}_sum")
        if count is None or ssum is None:
            hist_errors.append(f"{name}{lbl}: missing _count/_sum")
            continue
        inf = vals.get("+Inf")
        if inf is None:
            hist_errors.append(f"{name}{lbl}: missing +Inf bucket")
        elif inf != count:
            hist_errors.append(f"{name}{lbl}: +Inf {inf} != _count {count}")
        prev = -1.0
        for le, v in sorted(((k, v) for k, v in vals.items()
                             if k is not None and _is_le(k)),
                            key=lambda kv: float(kv[0])):
            if v < prev:
                hist_errors.append(f"{name}{lbl}: bucket le={le} not monotonic")
            prev = v


def _is_le(value: str) -> bool:
    try:
        float(value)
        return True
    except (TypeError, ValueError):
        return False


def _is_le(value) -> bool:
    try:
        float(value)
        return True
    except (TypeError, ValueError):
        return False


assert not bad, f"unparseable/duplicate exposition lines: {bad[:5]}"
assert not missing, f"declared families missing from the scrape: {missing}"
assert not undeclared_type, f"series without # TYPE: {undeclared_type}"
assert not hist_errors, f"histogram invariant violations: {hist_errors}"

# zero-traffic facts an alert/panel must be able to assert
zero_facts = {
    "pacer_completed_total": 0.0, "pacer_failed_total": 0.0,
    "pacer_gate_open": 1.0, "pacer_kv_usage_perc": 0.0,
    "pacer_kv_degraded": 0.0, "pacer_in_flight": 0.0,
    "pacer_tasks_tracked": 0.0, "pacer_scheduler_stalled": 0.0,
    "pacer_queue_wait_seconds_count": 0.0,
    "pacer_forward_start_delay_ms_count": 0.0,
}
for name, want in zero_facts.items():
    got = samples.get((name, ()), None)
    assert got == want, f"{name}: {got} != {want}"
    assert not math.isnan(got)

print({"declared_families": len(DECLARED_FAMILIES),
       "families_in_scrape": len(series_by_family),
       "samples": len(samples), "unparseable": len(bad),
       "missing": missing, "duplicate_series": 0, "histogram_errors": 0})
print("PARSE OK: every declared family present, no duplicate series, "
      "histograms monotonic with +Inf == _count")
