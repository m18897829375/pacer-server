"""T9 analysis: 16/16 finish_ok, engine running peak <=12, waiting peak ~0,
wall <= 89.2s (74.36s lockstep baseline +20%), client TTFT p99 <= 3s
(from the pacer first_byte log, vs 8.52s lockstep baseline).

Run: python tests/t9_analyze.py
"""
from __future__ import annotations

import json
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from harness import evidence_dir, parse_pacer_log

EV = evidence_dir("t9")
OUT = Path(r"C:\Users\ASUS\Desktop\workspace\runs\b-moe-20261117\pacer_t9")
IDS = list("abcdefghijklmnop")
WALL_BASELINE = 74.36
WALL_LIMIT = round(WALL_BASELINE * 1.2, 2)      # 89.23
TTFT_P99_BASELINE = 8.5167


def pct(vals, p):
    s = sorted(vals)
    return round(s[min(len(s) - 1, int(len(s) * p + 0.999) - 1)], 4) if s else None


def main() -> int:
    timing = json.loads((OUT / "pacer-test_timing.json").read_text(
        encoding="utf-8-sig"))
    lanes = {a["tag"]: a for a in timing["agents"]}

    finish = {}
    for i in IDS:
        tag = f"pacer-test-{i}"
        a = lanes.get(tag, {})
        after = list(OUT.glob(f"{tag}-tool_state.*.after_finish.json"))
        finish[tag] = {
            "exit_code": a.get("exit_code"),
            "timed_out": a.get("timed_out"),
            "after_finish": bool(after),
            "ok": bool(a.get("exit_code") == 0 and not a.get("timed_out")
                       and after),
        }
    finish_ok_count = sum(1 for v in finish.values() if v["ok"])

    peaks = timing["peaks"]
    events = parse_pacer_log(EV / "pacer.log")
    ttfts = [e["ttft_ms"] / 1000.0 for e in events if e["event"] == "first_byte"]
    releases = [e for e in events if e["event"] == "release"]
    checks = {
        "finish_ok_16_of_16": finish_ok_count == 16,
        "running_peak_le_12": peaks["peak_running"] <= 12,
        "waiting_peak_approx_0": peaks["peak_waiting"] <= 1,
        "wall_le_20pct_over_baseline": timing["parallel_elapsed_s"] <= WALL_LIMIT,
        "ttft_p99_le_3s": bool(ttfts) and pct(ttfts, 0.99) <= 3.0,
    }
    result = {
        "checks": checks,
        "finish_ok_count": finish_ok_count,
        "finish": finish,
        "wall_s": timing["parallel_elapsed_s"],
        "wall_baseline_s": WALL_BASELINE,
        "wall_limit_s": WALL_LIMIT,
        "launch_spread_s": timing["launch_spread_s"],
        "peaks": peaks,
        "pacer_calls": len(ttfts),
        "ttft_s": {"p50": pct(ttfts, 0.50), "p95": pct(ttfts, 0.95),
                   "p99": pct(ttfts, 0.99),
                   "baseline_p99": TTFT_P99_BASELINE},
        "release_modes": {"immediate": sum(1 for r in releases
                                           if r["mode"] == "immediate"),
                          "paced": sum(1 for r in releases
                                       if r["mode"] == "paced")},
        "verdict": "PASS" if all(checks.values()) else "FAIL",
    }
    (EV / "result.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2, default=str))
    print(json.dumps({k: result[k] for k in
                      ("checks", "finish_ok_count", "wall_s", "launch_spread_s",
                       "ttft_s", "release_modes", "verdict")},
                     ensure_ascii=False, indent=1, default=str))
    print("peaks:", json.dumps({k: peaks[k] for k in
                                ("peak_running", "peak_waiting",
                                 "peak_kv_usage_perc", "samples",
                                 "waiting_sample_share")}))
    return 0 if result["verdict"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
