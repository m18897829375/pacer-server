"""T3 pacing: analyze release timestamps from the T2 pacer log.
Pass: first 12 releases are 'immediate'; every subsequent release is >=700ms
after the previous release (750ms pace minus 50ms clock tolerance).
If T2 evidence is missing, run T2 first (or this falls back to a small load).

Run: python tests/t3_pacing.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from harness import evidence_dir, parse_pacer_log

EV2 = evidence_dir("t2")
EV3 = evidence_dir("t3")
TOLERANCE_S = 0.700          # pace_ms(750) - 50ms clock tolerance


def main() -> int:
    log_path = EV2 / "pacer.log"
    if not log_path.exists():
        print("T2 evidence missing; run tests/t2_concurrency.py first")
        return 2
    events = parse_pacer_log(log_path)
    releases = [e for e in events if e["event"] == "release"]
    n = len(releases)
    first12 = releases[:12]
    rest = releases[12:]
    gaps = [round(b["ts"] - a["ts"], 3) for a, b in zip(releases, releases[1:])]
    rest_gaps = gaps[12:]          # gaps from release 12->13 onward
    min_gap = min(rest_gaps) if rest_gaps else None
    checks = {
        "release_count_24": n == 24,
        "first_12_immediate": all(r["mode"] == "immediate" for r in first12),
        "rest_paced": all(r["mode"] == "paced" for r in rest),
        "paced_gaps_ge_700ms": all(g >= TOLERANCE_S for g in rest_gaps),
    }
    result = {"checks": checks, "n_releases": n,
              "immediate_count": sum(1 for r in releases if r["mode"] == "immediate"),
              "paced_count": sum(1 for r in releases if r["mode"] == "paced"),
              "rest_gaps_s": rest_gaps, "min_rest_gap_s": min_gap,
              "release_ts": [r["ts"] for r in releases],
              "verdict": "PASS" if all(checks.values()) else "FAIL"}
    (EV3 / "result.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2))
    print(json.dumps({k: result[k] for k in
                      ("checks", "n_releases", "min_rest_gap_s", "verdict")},
                     indent=1))
    print("rest_gaps_s:", rest_gaps)
    return 0 if result["verdict"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
