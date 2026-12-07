"""Start an isolated Pacer (new code, port 6299), scrape /metrics immediately
and save the raw exposition as cold-start evidence (P1/M8).

The production instance on 6020 is never touched (separate port, own DB/log).
"""
import json
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
PACER_DIR = HERE.parent.parent
sys.path.insert(0, str(PACER_DIR / "tests"))

import httpx  # noqa: E402

from harness import PacerProc  # noqa: E402

OUT = HERE / "metrics_cold_start.txt"
proc = PacerProc("p1-coldstart", PACER_PORT=6299,
                 PACER_DB_PATH=str(HERE / "coldstart.db"),
                 PACER_LOG_FILE=str(HERE / "coldstart.log"),
                 PACER_ENGINE_BASE="http://127.0.0.1:6017").start()
try:
    t0 = time.time()
    text = httpx.get("http://127.0.0.1:6299/metrics", timeout=10).text
    uptime = httpx.get("http://127.0.0.1:6299/healthz", timeout=5).json()["uptime_s"]
    OUT.write_text(text, encoding="utf-8")
    st = httpx.get("http://127.0.0.1:6299/queue/status", timeout=5).json()
    print(json.dumps({"scraped_after_s": round(time.time() - t0, 2),
                      "pacer_uptime_s": uptime,
                      "in_flight": st["in_flight"],
                      "queue_depth": st["queue_depth"],
                      "bytes": len(text),
                      "lines": len(text.splitlines())}, ensure_ascii=False))
finally:
    proc.stop(force=True)
