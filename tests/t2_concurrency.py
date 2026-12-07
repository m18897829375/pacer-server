"""T2 concurrency cap: 24 lockstep 8K/256 requests via pacer.
Pass: engine num_requests_running peak <= 12; pacer queue peak == 12;
24/24 succeed, 0 errors. Also captures T3's release-timing evidence.

Run: python tests/t2_concurrency.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from harness import (MetricsSampler, PacerProc, QueueSampler, evidence_dir,
                     parse_pacer_log, run_bench, tsv_peaks, wait_engine_idle)

EV = evidence_dir("t2")


def main() -> int:
    idle = wait_engine_idle()
    print("engine idle:", idle)
    log_path = EV / "pacer.log"
    pacer = PacerProc("t2", PACER_DB_PATH=str(EV / "pacer.db"),
                      PACER_LOG_FILE=str(log_path)).start()
    eng = MetricsSampler(EV / "metrics.tsv")
    que = QueueSampler(EV / "queue.jsonl")
    eng.start()
    que.start()
    try:
        row = run_bench(EV / "bench.jsonl", out_requests=EV / "requests.jsonl",
                        concurrency=24, input_tokens=8000, max_tokens=256,
                        stagger_ms=0, requests_per_concurrency=24)
    finally:
        eng.stop()
        que.stop()
        pacer.stop()
    peaks = tsv_peaks(EV / "metrics.tsv")
    events = parse_pacer_log(log_path)
    releases = [e for e in events if e["event"] == "release"]
    modes = [r["mode"] for r in releases]
    result = {
        "bench": row,
        "engine_peaks": peaks,
        "pacer_peak_queue": que.peak_queue,
        "pacer_peak_inflight": que.peak_inflight,
        "release_modes": {"immediate": modes.count("immediate"),
                          "paced": modes.count("paced")},
        "checks": {
            "success_24": row["success"] == 24,
            "zero_errors": row["errors"] == 0,
            "running_peak_le_12": peaks["peak_running"] <= 12,
            "queue_peak_eq_12": que.peak_queue == 12,
        },
    }
    result["verdict"] = ("PASS" if all(result["checks"].values()) else "FAIL")
    (EV / "result.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2, default=str))
    print(json.dumps({k: result[k] for k in
                      ("engine_peaks", "pacer_peak_queue", "pacer_peak_inflight",
                       "release_modes", "checks", "verdict")}, indent=1))
    print("bench elapsed_s:", row["elapsed_s"], "success:", row["success"],
          "errors:", row["errors"], "ttft_p95:", row["ttft_p95_s"])
    return 0 if result["verdict"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
