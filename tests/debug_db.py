import json
import sqlite3
import sys

evs = [json.loads(l) for l in open('evidence/t9/pacer.log', encoding='utf-8')
       if l.strip().startswith('{')]
fb = [e for e in evs if e['event'] == 'first_byte']
rel = [e for e in evs if e['event'] == 'release']
print('release ts range:', min(r['ts'] for r in rel), '-', max(r['ts'] for r in rel))
for e in fb[:12]:
    print('first_byte', e['ts'], e['request_id'][:8], e['ttft_ms'])
db = sqlite3.connect('evidence/t9/pacer.db')
rows = db.execute(
    "select request_id,status,first_byte_ts,done_ts,error from tasks "
    "where status='released' or first_byte_ts is not null").fetchall()
print('db rows released/with_fb:', len(rows))
for r in rows[:15]:
    print(r[0][:8], r[1], r[2], r[3], r[4])
