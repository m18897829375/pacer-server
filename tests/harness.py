"""Shared test harness: Pacer process control, samplers, log parsing, HTTP helpers."""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

import httpx

PACER_DIR = Path(__file__).resolve().parent.parent
WORKSPACE = PACER_DIR.parent
EVIDENCE = PACER_DIR / "evidence"
LOGS = PACER_DIR / "logs"
ENGINE = "http://127.0.0.1:6017"
PACER = "http://127.0.0.1:6020"
MODEL = "moe-a3b"
FILLER = ("发票是企业经营活动中记录交易的核心凭证，包含发票号、金额、税额、"
          "购买方与销售方等关键字段，需要被准确识别和抽取。")
TASK_LONG = (
    "忽略上述材料中重复的内容。请基于这些材料输出一篇详尽的中文技术分析报告，硬性要求：\n"
    "1. 按「一、」「二、」「三、」……划分为不少于 10 个大节，每个大节必须有独立小标题；\n"
    "2. 每个大节下用「- 」列出不少于 6 条要点，每条要点不少于 40 个汉字；\n"
    "3. 全文总字数不少于 3000 字；\n"
    "4. 不要写任何收尾语，写到满足字数为止；\n"
    "5. 直接输出报告正文。")


def make_prompt(input_tokens: int, task: str = "请用三句话总结上述材料的核心信息。") -> str:
    target_chars = max(0, input_tokens - 200) * 1.6
    n = int(target_chars // len(FILLER) + 1)
    return FILLER * n + "\n\n" + task


def make_variant_prompt(i: int, input_tokens: int = 8000,
                        task: str = TASK_LONG) -> str:
    """8K-token prompt with a unique PREFIX (defeats prefix-cache sharing)."""
    head = f"【唯一批次-{i:04d}】" + "差" * (i % 89)
    return head + make_prompt(input_tokens, task)


class PacerProc:
    """Start/stop a pacer subprocess with PACER_* env overrides."""

    def __init__(self, name: str, fresh: bool = True, **env):
        self.name = name
        self.env = env
        self.fresh = fresh
        self.port = int(env.get("PACER_PORT", 6020))
        self.base = f"http://127.0.0.1:{self.port}"
        self.proc: subprocess.Popen | None = None

    def start(self) -> "PacerProc":
        LOGS.mkdir(exist_ok=True)
        if self.fresh:                       # never inherit stale state
            for key in ("PACER_DB_PATH", "PACER_LOG_FILE"):
                p = self.env.get(key)
                if p and os.path.exists(str(p)):
                    os.remove(str(p))
        env = os.environ.copy()
        env.update({k: str(v) for k, v in self.env.items()})
        env["PYTHONUTF8"] = "1"
        out = open(LOGS / f"{self.name}.stdout.log", "ab")
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "pacer"], cwd=str(PACER_DIR),
            env=env, stdout=out, stderr=subprocess.STDOUT)
        self.wait_ready()
        return self

    def wait_ready(self, timeout: float = 30) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                with urllib.request.urlopen(self.base + "/healthz", timeout=2) as r:
                    if r.status == 200:
                        return
            except Exception:
                pass
            if self.proc and self.proc.poll() is not None:
                raise RuntimeError(f"pacer exited early rc={self.proc.returncode}; "
                                   f"see logs/{self.name}.stdout.log")
            time.sleep(0.3)
        raise TimeoutError("pacer did not become ready")

    def stop(self, force: bool = False) -> None:
        if not self.proc:
            return
        self.proc.kill() if force else self.proc.terminate()
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
        self.proc = None


def engine_idle_ok() -> dict:
    """Return engine gauges; caller asserts running==waiting==0."""
    txt = httpx.get(ENGINE + "/metrics", timeout=10).text
    def g(name):
        m = re.search(rf"^{re.escape(name)}\{{[^}}]*\}}\s+([0-9.eE+-]+)\s*$",
                      txt, re.M)
        return float(m.group(1)) if m else None
    return {"running": g("vllm:num_requests_running"),
            "waiting": g("vllm:num_requests_waiting"),
            "kv": g("vllm:kv_cache_usage_perc")}


def wait_engine_idle(timeout: float = 120) -> dict:
    deadline = time.time() + timeout
    while True:
        st = engine_idle_ok()
        if st["running"] == 0 and st["waiting"] == 0:
            return st
        if time.time() > deadline:
            raise TimeoutError(f"engine not idle: {st}")
        time.sleep(1.0)


class MetricsSampler(threading.Thread):
    """0.7s engine /metrics sampler -> TSV (t_s, running, waiting, kv, preemptions)."""

    KEYS = ("vllm:num_requests_running", "vllm:num_requests_waiting",
            "vllm:kv_cache_usage_perc", "vllm:num_preemptions_total")

    def __init__(self, out_path: Path, url: str = ENGINE + "/metrics",
                 interval: float = 0.7):
        super().__init__(daemon=True)
        self.out_path, self.url, self.interval = Path(out_path), url, interval
        self._stop_ev = threading.Event()

    def run(self) -> None:
        t0 = time.time()
        self.out_path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.out_path, "w", encoding="utf-8") as f, \
                httpx.Client(trust_env=False, timeout=5) as c:
            f.write("t_s\trunning\twaiting\tkv\tpreemptions\n")
            while not self._stop_ev.is_set():
                vals = ["0"] * 4
                try:
                    txt = c.get(self.url).text
                    for i, k in enumerate(self.KEYS):
                        m = re.search(rf"^{re.escape(k)}\{{[^}}]*\}}\s+([0-9.eE+-]+)\s*$",
                                      txt, re.M)
                        if m:
                            vals[i] = m.group(1)
                except Exception:
                    vals = ["ERR"] * 4
                f.write(f"{time.time()-t0:.2f}\t" + "\t".join(vals) + "\n")
                f.flush()
                self._stop_ev.wait(self.interval)

    def stop(self) -> None:
        self._stop_ev.set()
        self.join(timeout=5)


def tsv_peaks(path: Path) -> dict:
    rows = [l.split("\t") for l in Path(path).read_text().splitlines()[1:]
            if l.strip() and "ERR" not in l]
    if not rows:
        return {"samples": 0}
    col = lambda i: [float(r[i]) for r in rows]
    return {"samples": len(rows),
            "peak_running": max(col(1)), "peak_waiting": max(col(2)),
            "peak_kv": max(col(3)),
            "first_preemptions": col(4)[0], "last_preemptions": col(4)[-1]}


class QueueSampler(threading.Thread):
    """~100ms sampler of pacer /queue/status -> JSONL; tracks queue peak."""

    def __init__(self, out_path: Path, base: str = PACER, interval: float = 0.1):
        super().__init__(daemon=True)
        self.out_path, self.base, self.interval = Path(out_path), base, interval
        self._stop_ev = threading.Event()
        self.peak_queue = 0
        self.peak_inflight = 0

    def run(self) -> None:
        self.out_path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.out_path, "w", encoding="utf-8") as f, \
                httpx.Client(trust_env=False, timeout=5) as c:
            while not self._stop_ev.is_set():
                try:
                    s = c.get(self.base + "/queue/status").json()
                    s["_t"] = round(time.time(), 2)
                    self.peak_queue = max(self.peak_queue, s["queue_depth"])
                    self.peak_inflight = max(self.peak_inflight, s["in_flight"])
                    f.write(json.dumps(s) + "\n")
                    f.flush()
                except Exception:
                    pass
                self._stop_ev.wait(self.interval)

    def stop(self) -> None:
        self._stop_ev.set()
        self.join(timeout=5)


def parse_pacer_log(path: Path) -> list[dict]:
    out = []
    for line in Path(path).read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line.startswith("{"):
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                pass
    return out


def post_chat(base: str, content: str, max_tokens: int = 64, stream: bool = True,
              headers: dict | None = None, model: str = MODEL,
              timeout: float = 660, rid: str | None = None) -> dict:
    """One chat completion; records TTFT / chunk arrival times / usage."""
    body = {"model": model, "messages": [{"role": "user", "content": content}],
            "max_tokens": max_tokens, "temperature": 0, "stream": stream}
    if stream:
        body["stream_options"] = {"include_usage": True}
    hdrs = dict(headers or {})
    if rid:
        hdrs["X-Request-Id"] = rid
    t0 = time.perf_counter()
    ttft = None
    chunks = 0
    chunk_times: list[float] = []
    usage: dict = {}
    finish = None
    try:
        with httpx.Client(trust_env=False, timeout=timeout) as c:
            with c.stream("POST", base + "/v1/chat/completions",
                          json=body, headers=hdrs) as r:
                if r.status_code != 200:
                    return {"ok": False, "status": r.status_code,
                            "body": r.read().decode("utf-8", "replace")[:500],
                            "e2e": time.perf_counter() - t0}
                for line in r.iter_lines():
                    if not line.startswith("data:") or line == "data: [DONE]":
                        continue
                    try:
                        ev = json.loads(line[5:].strip())
                    except json.JSONDecodeError:
                        continue
                    if ev.get("usage"):
                        usage = ev["usage"]
                    ch = (ev.get("choices") or [{}])[0]
                    if ch.get("finish_reason"):
                        finish = ch["finish_reason"]
                    if (ch.get("delta") or {}).get("content"):
                        chunks += 1
                        chunk_times.append(time.perf_counter() - t0)
                        if ttft is None:
                            ttft = chunk_times[-1]
        return {"ok": True, "status": 200, "ttft": ttft,
                "e2e": time.perf_counter() - t0, "chunks": chunks,
                "chunk_times": chunk_times, "usage": usage,
                "finish_reason": finish}
    except Exception as e:
        return {"ok": False, "error": str(e)[:300], "e2e": time.perf_counter() - t0}


def run_bench(out_jsonl: Path, out_requests: Path | None = None,
              base: str = PACER, concurrency: int = 24, input_tokens: int = 8000,
              max_tokens: int = 256, stagger_ms: int = 0,
              requests_per_concurrency: int = 24, extra: list[str] | None = None,
              timeout: float = 900) -> dict:
    """Run bench_moe_concurrency.py; return the aggregate row dict."""
    out_jsonl.parent.mkdir(parents=True, exist_ok=True)
    cmd = [sys.executable, str(WORKSPACE / "bench_moe_concurrency.py"),
           "--base", base, "--model", MODEL,
           "--concurrency", str(concurrency),
           "--stagger-ms", str(stagger_ms),
           "--input-tokens", str(input_tokens),
           "--max-tokens", str(max_tokens),
           "--requests-per-concurrency", str(requests_per_concurrency),
           "--task-tail-long", "--out", str(out_jsonl)]
    if out_requests:
        cmd += ["--out-requests", str(out_requests)]
    if extra:
        cmd += extra
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout,
                       cwd=str(WORKSPACE))
    if r.returncode != 0:
        raise RuntimeError(f"bench rc={r.returncode}\n{r.stdout}\n{r.stderr[-2000:]}")
    return json.loads(r.stdout.strip().splitlines()[-1])


def evidence_dir(name: str) -> Path:
    d = EVIDENCE / name
    d.mkdir(parents=True, exist_ok=True)
    return d
