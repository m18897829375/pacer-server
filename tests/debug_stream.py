"""Debug repro: DSH-like big streaming requests through pacer; per-chunk timing."""
import json
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import httpx
from harness import PacerProc, evidence_dir

EV = evidence_dir("debug")
TASK_DIR = Path(r"C:\Users\ASUS\Desktop\workspace\runs\b-moe-20261117\pacer_t9\artifacts")
TASKS = sorted(TASK_DIR.glob("task-pacer-test-*.txt"))


def one(base, content, max_tokens, key, out):
    body = {"model": "moe-a3b", "messages": [{"role": "user", "content": content}],
            "max_tokens": max_tokens, "temperature": 0, "stream": True,
            "stream_options": {"include_usage": True}}
    t0 = time.perf_counter()
    chunks = []
    try:
        with httpx.Client(trust_env=False, timeout=600) as c:
            with c.stream("POST", base + "/v1/chat/completions", json=body) as r:
                for line in r.iter_lines():
                    if line.startswith("data:") and line != "data: [DONE]":
                        chunks.append(round(time.perf_counter() - t0, 2))
        out[key] = {"ok": True, "n": len(chunks), "first": chunks[0] if chunks else None,
                    "last": chunks[-1] if chunks else None,
                    "gaps": [round(b - a, 2) for a, b in zip(chunks, chunks[1:])][-5:]}
    except Exception as e:
        out[key] = {"ok": False, "err": str(e)[:200], "n": len(chunks),
                    "last": chunks[-1] if chunks else None}


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "single"
    pacer = PacerProc("debug", PACER_DB_PATH=str(EV / "pacer.db"),
                      PACER_LOG_FILE=str(EV / "pacer.log")).start()
    out = {}
    try:
        if mode == "single":
            content = TASKS[0].read_text(encoding="utf-8")
            print(f"prompt chars={len(content)}")
            one(pacer.base, content, 2000, "single", out)
        else:
            threads = []
            for i, f in enumerate(TASKS[:12]):
                t = threading.Thread(target=one, args=(pacer.base,
                                     f.read_text(encoding="utf-8"), 2000,
                                     f"k{i:02d}", out))
                t.start()
                threads.append(t)
                time.sleep(0.1)
            for t in threads:
                t.join(timeout=660)
    finally:
        pacer.stop()
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
