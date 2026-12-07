# -*- coding: utf-8 -*-
"""E122 Pacer supervisor: run Pacer in-process with a deterministic, graceful stop.

`python -m pacer` cannot be stopped gracefully from a hidden Windows console (uvicorn
has no SIGBREAK handler), so E122 starts the SAME app object (pacer.config.Config.from_env
+ pacer.proxy.create_app) through uvicorn.Server in this process and flips
`server.should_exit` when a stop file appears.  That path runs uvicorn's normal graceful
shutdown -> the app lifespan `finally` block -> finalizer drain -> `shutdown` event in
pacer.log, which is exactly the drain behaviour E122 needs to observe.

Env is NOT modified here: the caller sets PACER_* before launching this script.
Writes a small status JSON (pid, start time, stop time, exit path) for the evidence trail.
"""
from __future__ import annotations

import argparse
import json
import os
import threading
import time

import uvicorn

from pacer.config import Config
from pacer.proxy import create_app


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stop-file", required=True)
    ap.add_argument("--status-file", required=True)
    ap.add_argument("--poll-s", type=float, default=0.2)
    args = ap.parse_args()

    cfg = Config.from_env()
    app = create_app(cfg)
    uv_cfg = uvicorn.Config(app, host=cfg.host, port=cfg.port,
                            log_level="warning", access_log=False)
    server = uvicorn.Server(uv_cfg)

    status = {
        "pid": os.getpid(),
        "python": os.sys.version.split()[0],
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "host": cfg.host, "port": cfg.port,
        "engine_base": cfg.engine_base,
        "max_in_flight": cfg.max_in_flight,
        "pace_ms": cfg.pace_ms,
        "aging_seconds": cfg.aging_seconds,
        "kv_high": cfg.kv_high, "kv_low": cfg.kv_low, "kv_poll_seconds": cfg.kv_poll_seconds,
        "length_routing": cfg.length_routing,
        "db_path": os.path.abspath(cfg.db_path),
        "log_file": os.path.abspath(cfg.log_file),
        "max_queue_wait_seconds": cfg.max_queue_wait_seconds,
        "stall_seconds": cfg.stall_seconds,
        "stop_file": os.path.abspath(args.stop_file),
        "ready": False, "stopped_at": None, "server_exit": None,
    }

    def write_status(**kw):
        status.update(kw)
        tmp = args.status_file + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(status, fh, ensure_ascii=False, indent=2)
        os.replace(tmp, args.status_file)

    def start_watch():
        # uvicorn sets server.started once the socket is bound and lifespan is up
        while not server.started:
            time.sleep(0.05)
        write_status(ready=True,
                     ready_at=time.strftime("%Y-%m-%dT%H:%M:%S%z"))
        while not os.path.exists(args.stop_file):
            time.sleep(args.poll_s)
        status["stop_requested_at"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
        write_status(stop_requested_at=status["stop_requested_at"])
        server.should_exit = True

    threading.Thread(target=start_watch, daemon=True).start()
    write_status()
    try:
        server.run()
        write_status(stopped_at=time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                     server_exit="clean")
        return 0
    except BaseException as exc:  # noqa: BLE001 - record whatever killed the server
        write_status(stopped_at=time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                     server_exit=f"exception: {type(exc).__name__}: {exc}")
        raise


if __name__ == "__main__":
    raise SystemExit(main())
