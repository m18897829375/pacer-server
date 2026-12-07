"""Print a compact summary of live_drain_gate.json (E129 evidence)."""
import json
from pathlib import Path

d = json.loads((Path(__file__).resolve().parent / "live_drain_gate.json")
               .read_text(encoding="utf-8"))
for phase in ("phase_a", "phase_b"):
    print("==", phase)
    for r in d[phase].get("rows", []):
        print(f"  {r['tag']:<32} cold={r['cold_mode']} cap={r['effective_max_in_flight']}"
              f" hold={r['drain_hold']} waiting={r['engine_waiting']}"
              f" in_flight={r['in_flight']} q={r['queue_depth']}"
              f" hit={r['prefix_hit_rate']} prefill={r['prefill_tokens_per_sec']}"
              f" hold_cum={r['gauge_drain_hold_seconds_total']}"
              f" esc={r['gauge_drain_hold_escapes_total']}")
    print("  drain events:",
          [(e["event"], e.get("reason"), e.get("held_seconds"),
            e.get("engine_waiting")) for e in d[phase].get("drain_events", [])])
    if phase == "phase_a":
        b, a = d[phase]["live_before"], d[phase]["live_after"]
        print(f"  live fields: hit {b['prefix_hit_rate']} -> {a['prefix_hit_rate']};"
              f" prefill {b['prefill_tokens_per_sec']} -> "
              f"{a['prefill_tokens_per_sec']}")
        print("  request:", d[phase]["request"])
        print("  cold events:",
              [(e["event"], e.get("prefix_hit_rate"))
               for e in d[phase]["cold_events"]])
    else:
        print("  escapes:",
              [(e.get("request_id"), e.get("held_s"), e.get("waited_s"),
                e.get("engine_waiting")) for e in d[phase]["escape_events"]])
        print("  still holding:", d[phase]["still_holding"],
              "escapes_total:", d[phase]["escapes_total"])
        print("  request:", d[phase]["request"])
