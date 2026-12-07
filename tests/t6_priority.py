"""T6 priority injection (the ONLY test allowed to touch engine config; the
change is byte-exact rolled back afterwards):

  1. backup start_moe.sh (cp -a), insert '--scheduling-policy priority' via
     remote script (diff asserted: 1 added, 0 deleted), kill + restart engine,
     verify /health 200 and the flag in the live process cmdline.
  2. Through Pacer (MAX_IN_FLIGHT=32, PACE_MS=50: no Pacer-side queueing):
     20 x X-Pacer-Priority:20 long requests (8K/256) -> 16 run + 4 really queue
     at the engine; 1.6s later a p20 probe and a p0 probe. The p0 probe must
     jump the engine's waiting queue (E119 ladder reference on this engine:
     p0 3.50s vs p20 29.60s, x8.5; priority changes ADMISSION ORDER ONLY -
     it does not preempt, num_preemptions stays 0 by design).
  3. Immediately restore the backup (cmp byte-check), restart, verify health
     200, no priority flag in cmdline, md5 identical to pre-test.

Run: python tests/t6_priority.py
"""
from __future__ import annotations

import base64
import json
import subprocess
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from harness import (ENGINE, MetricsSampler, PacerProc, evidence_dir,
                     make_prompt, make_variant_prompt, parse_pacer_log,
                     post_chat, tsv_peaks, wait_engine_idle)

EV = evidence_dir("t6")
SSH = r"C:\Windows\System32\OpenSSH\ssh.exe"
KEY = str(Path.home() / ".ssh" / "autodl_3090")
HOST = "root@connect.westd.seetacloud.com"
PORT = "31594"
REMOTE_SCRIPT = Path(__file__).resolve().parent / "t6_remote.sh"
LONG_PROMPTS = [make_variant_prompt(100 + i) for i in range(20)]
PROBE_PROMPT = make_prompt(100)


def ssh(cmd: str, timeout: float = 120) -> subprocess.CompletedProcess:
    return subprocess.run(
        [SSH, "-i", KEY, "-p", PORT, "-o", "IdentitiesOnly=yes",
         "-o", "StrictHostKeyChecking=accept-new", "-o", "ConnectTimeout=15",
         HOST, cmd],
        capture_output=True, text=True, timeout=timeout)


def remote(step: str, timeout: float = 300) -> str:
    r = ssh(f"bash /tmp/t6_remote.sh {step}", timeout=timeout)
    out = (r.stdout or "") + (r.stderr or "")
    print(f"[remote {step}] rc={r.returncode}\n{out.strip()[:800]}")
    if r.returncode != 0:
        raise RuntimeError(f"remote step {step} failed rc={r.returncode}: {out}")
    return out


def upload_script() -> None:
    raw = REMOTE_SCRIPT.read_bytes().replace(b"\r\n", b"\n")
    b64 = base64.b64encode(raw).decode()
    r = ssh(f"echo {b64} | base64 -d > /tmp/t6_remote.sh && echo UPLOAD_OK")
    if "UPLOAD_OK" not in (r.stdout or ""):
        raise RuntimeError(f"upload failed: {r.stdout} {r.stderr}")


def engine_cmdline() -> str:
    r = ssh("pgrep -af 'vllm.entrypoints.openai.api_server' | head -1")
    return (r.stdout or "").strip()


def main() -> int:
    result: dict = {"checks": {}, "evidence": {}}
    md5_before = ""
    engine_touched = False
    sampler = None
    pacer = None
    threads: list[threading.Thread] = []
    results: dict[str, dict] = {}

    def fire(key, prompt, max_tokens, prio):
        results[key] = post_chat(
            "http://127.0.0.1:6020", prompt, max_tokens=max_tokens,
            headers={"X-Pacer-Priority": str(prio)}, rid=f"t6-{key}",
            timeout=660)

    try:
        wait_engine_idle()
        md5_before = ssh("md5sum /root/autodl-tmp/scripts/start_moe.sh").stdout
        result["evidence"]["md5_before"] = md5_before.strip()
        upload_script()
        remote("backup")
        out = remote("enable")                       # diff 1+/0- asserted remote
        result["evidence"]["enable_diff"] = out.strip()
        remote("kill_engine", timeout=120)
        engine_touched = True
        remote("start_engine", timeout=600)          # blocks until READY
        time.sleep(2)
        cmdline = engine_cmdline()
        result["evidence"]["cmdline_priority"] = cmdline[:600]
        result["checks"]["engine_restarted_priority"] = (
            "--scheduling-policy priority" in cmdline)
        import httpx
        result["checks"]["health_200_priority"] = (
            httpx.get(ENGINE + "/health", timeout=10).status_code == 200)

        # --- probe experiment through pacer (no pacer-side queueing) ---
        # E119 ladder protocol: 20 long p20 (16 run + 4 engine-queued), probes
        # 1.6s later while the engine waiting queue is non-empty.
        pacer = PacerProc("t6", PACER_MAX_IN_FLIGHT=32, PACER_PACE_MS=50,
                          PACER_DB_PATH=str(EV / "pacer.db"),
                          PACER_LOG_FILE=str(EV / "pacer.log")).start()
        sampler = MetricsSampler(EV / "metrics.tsv")
        sampler.start()
        for i in range(20):
            t = threading.Thread(target=fire, args=(f"long{i:02d}",
                                                    LONG_PROMPTS[i], 256, 20))
            t.start()
            threads.append(t)
        time.sleep(1.6)                    # engine: 16 running + ~4 waiting
        t20 = threading.Thread(target=fire, args=("probe20", PROBE_PROMPT, 64, 20))
        t20.start()
        t0 = threading.Thread(target=fire, args=("probe0", PROBE_PROMPT, 64, 0))
        t0.start()
        t0.join(timeout=120)
        t20.join(timeout=300)
        probe0 = results.get("probe0", {})
        probe20 = results.get("probe20", {})
        ttft0, ttft20 = probe0.get("ttft"), probe20.get("ttft")
        result["evidence"]["probe0"] = {k: probe0.get(k) for k in
                                        ("ok", "ttft", "e2e")}
        result["evidence"]["probe20"] = {k: probe20.get(k) for k in
                                         ("ok", "ttft", "e2e")}
        if ttft0 and ttft20:
            result["checks"]["probe0_ttft_lt_8s"] = ttft0 < 8.0
            result["checks"]["probe20_ttft_gt_10s"] = ttft20 > 10.0
            result["checks"]["probe_ratio_ge_2"] = (ttft20 / ttft0) >= 2.0
        for t in threads:
            t.join(timeout=600)
        result["checks"]["all_20_long_ok"] = all(
            results.get(f"long{i:02d}", {}).get("ok") for i in range(20))
        sampler.stop()
        peaks = tsv_peaks(EV / "metrics.tsv")
        result["evidence"]["engine_peaks"] = peaks
        # E119 established: priority on vLLM 0.31 changes admission ORDER only;
        # num_preemptions staying 0 is the EXPECTED behavior, not a failure.
        result["evidence"]["preemptions_delta"] = (
            peaks.get("last_preemptions", 0) - peaks.get("first_preemptions", 0))
    except Exception as e:                                # noqa: BLE001
        result["error"] = str(e)[:500]
        print("T6 ERROR:", e)
    finally:
        # ---------- mandatory rollback ----------
        rollback: dict = {}
        try:
            if sampler:
                sampler.stop()
            if pacer:
                pacer.stop()
            for t in threads:
                t.join(timeout=30)
            if engine_touched:
                remote("kill_engine", timeout=120)
            out = remote("restore")
            rollback["restore_cmp"] = "CMP_OK" in out
            if engine_touched:          # only restart what we actually killed
                remote("start_engine", timeout=600)
                time.sleep(2)
                import httpx
                rollback["health_200"] = (
                    httpx.get(ENGINE + "/health", timeout=10).status_code == 200)
                cmdline = engine_cmdline()
                rollback["no_priority_flag"] = (
                    "--scheduling-policy" not in cmdline)
            md5_after = ssh(
                "md5sum /root/autodl-tmp/scripts/start_moe.sh").stdout.strip()
            rollback["md5_after"] = md5_after
            rollback["md5_match"] = (
                md5_after.split()[0] == md5_before.split()[0])
        except Exception as e:                            # noqa: BLE001
            rollback["error"] = str(e)[:500]
        result["rollback"] = rollback
        result["checks"]["rollback_ok"] = all(
            v for k, v in rollback.items()
            if k in ("restore_cmp", "health_200", "no_priority_flag", "md5_match"))

    result["verdict"] = ("PASS" if result["checks"] and all(
        result["checks"].values()) else "FAIL")
    (EV / "result.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2, default=str))
    print(json.dumps(result, ensure_ascii=False, indent=1, default=str))
    return 0 if result["verdict"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
