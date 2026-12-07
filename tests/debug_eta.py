import json
import sys

samples = json.load(open('evidence/t8/samples.json'))
events = [json.loads(l) for l in open('evidence/t8/pacer.log', encoding='utf-8')
          if l.strip().startswith('{')]
rel = {e['request_id']: e['ts'] for e in events if e['event'] == 'release'}
enq = {e['request_id']: e['ts'] for e in events if e['event'] == 'enqueue'}
fb = {e['request_id']: e['ts'] for e in events if e['event'] == 'first_byte'}
comp = {e['request_id']: e['ts'] for e in events if e['event'] == 'complete'}

rows = []
for s in samples:
    rid = s.get('request_id')
    if rid in rel and s.get('eta_seconds') is not None:
        actual = rel[rid] - s['_t']
        if actual > 0.5:
            err = abs(s['eta_seconds'] - actual) / actual
            rows.append({'rid': rid, 't': round(s['_t'] - enq[rid], 2),
                         'eta': s['eta_seconds'], 'actual': round(actual, 2),
                         'err': round(err, 3), 'pos': s.get('position')})
rows.sort(key=lambda r: -r['err'])
print('worst 12:')
for r in rows[:12]:
    print(r)
print()
for rid in sorted(set(r['rid'] for r in rows)):
    rr = [r for r in rows if r['rid'] == rid]
    print(f"{rid}: enq->release {round(rel[rid]-enq[rid],1)}s, "
          f"first_byte+{round(fb.get(rid,0)-enq[rid],1) if rid in fb else '?'}s, "
          f"samples {len(rr)}, err min/med/max "
          f"{min(r['err'] for r in rr):.2f}/"
          f"{sorted(r['err'] for r in rr)[len(rr)//2]:.2f}/{max(r['err'] for r in rr):.2f}")
# filler lifetimes
fills = [r for r in rel if r.startswith('t8-f')]
life = [(r, round(comp[r] - rel[r], 1)) for r in fills if r in comp]
print('filler lifetimes:', sorted(set(l for _, l in life)))
