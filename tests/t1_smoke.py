"""T1 passthrough smoke: /v1/models parity, one chat completion, TTFT delta
<50ms vs direct engine access, SSE chunks arrive incrementally.

Run: python tests/t1_smoke.py
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
from harness import (ENGINE, PACER, PacerProc, evidence_dir, make_prompt,
                     post_chat, wait_engine_idle)

EV = evidence_dir("t1")


def main() -> int:
    wait_engine_idle()
    pacer = PacerProc("t1", PACER_DB_PATH=str(EV / "pacer.db"),
                      PACER_LOG_FILE=str(EV / "pacer.log")).start()
    try:
        # 1. /v1/models parity (vLLM randomizes permission ids per call: strip them)
        def normalized_models(url):
            m = httpx.get(url, timeout=10).json()
            for d in m.get("data", []):
                d.pop("created", None)          # per-request timestamp in 0.31
                for p in d.get("permission", []):
                    p.pop("id", None)           # random per request
                    p.pop("created", None)
            return m

        direct_models = normalized_models(ENGINE + "/v1/models")
        pacer_models = normalized_models(PACER + "/v1/models")
        models_equal = direct_models == pacer_models
        model_id_ok = any(d.get("id") == "moe-a3b"
                          for d in pacer_models.get("data", []))
        (EV / "models_direct.json").write_text(
            json.dumps(direct_models, ensure_ascii=False, indent=1))
        (EV / "models_pacer.json").write_text(
            json.dumps(pacer_models, ensure_ascii=False, indent=1))

        # 2. chat completion (~100 tokens in, 64 out). Prefix caching makes the
        # first call with a prompt slower, so warm both paths, then take the
        # best-of-2 TTFT per path and compare one-sided (pacer must not ADD 50ms).
        prompt = make_prompt(100)
        for base in (ENGINE, PACER):
            post_chat(base, prompt, max_tokens=64)          # warmup
            time.sleep(0.5)
        ttfts = {"direct": [], "pacer": []}
        r_pacer = None
        for _ in range(2):
            r_direct = post_chat(ENGINE, prompt, max_tokens=64)
            time.sleep(0.5)
            r_pacer = post_chat(PACER, prompt, max_tokens=64)
            time.sleep(0.5)
            ttfts["direct"].append(r_direct["ttft"])
            ttfts["pacer"].append(r_pacer["ttft"])
        r_direct = r_direct or {}
        ttft_direct = min(t for t in ttfts["direct"] if t)
        ttft_pacer = min(t for t in ttfts["pacer"] if t)

        checks = {
            "models_equal": models_equal and model_id_ok,
            "direct_ok": r_direct["ok"],
            "pacer_ok": r_pacer["ok"],
        }
        detail = {"checks": checks, "ttfts": ttfts, "pacer": r_pacer}
        if r_direct["ok"] and r_pacer["ok"]:
            ttft_delta = ttft_pacer - ttft_direct
            spread = (r_pacer["chunk_times"][-1] - r_pacer["chunk_times"][0]
                      if len(r_pacer["chunk_times"]) > 1 else 0.0)
            checks["ttft_delta_lt_50ms"] = ttft_delta < 0.05
            checks["sse_incremental"] = (r_pacer["chunks"] >= 5
                                         and spread > 0.1)
            checks["usage_present"] = bool(r_pacer["usage"].get("completion_tokens"))
            detail.update({"ttft_direct_s": ttft_direct,
                           "ttft_pacer_s": ttft_pacer,
                           "ttft_delta_s": round(ttft_delta, 4),
                           "pacer_chunks": r_pacer["chunks"],
                           "pacer_chunk_spread_s": round(spread, 3)})
        ok = all(checks.values())
        detail["verdict"] = "PASS" if ok else "FAIL"
        (EV / "result.json").write_text(
            json.dumps(detail, ensure_ascii=False, indent=2, default=str))
        print(json.dumps({k: v for k, v in detail.items() if k != "checks"},
                         ensure_ascii=False, default=str))
        print("CHECKS:", json.dumps(checks))
        print("T1", detail["verdict"])
        return 0 if ok else 1
    finally:
        pacer.stop()


if __name__ == "__main__":
    raise SystemExit(main())
