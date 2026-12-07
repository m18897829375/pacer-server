import json

events = [json.loads(l) for l in open('evidence/t8/pacer.log', encoding='utf-8')
          if l.strip().startswith('{')]
for e in events:
    if e['event'] in ('enqueue', 'release', 'complete', 'first_byte'):
        rid = e['request_id']
        if rid.startswith('t8-q') or (e['event'] == 'release' and e.get('mode') == 'paced'):
            extra = f"tier={e.get('tier')} mode={e.get('mode','')} pos_qd={e.get('queue_depth','')} ifl={e.get('in_flight','')}"
            print(round(e['ts'], 2), e['event'], rid, extra)
print('---- samples for q2 ----')
samples = json.load(open('evidence/t8/samples.json'))
enq = {e['request_id']: e['ts'] for e in events if e['event'] == 'enqueue'}
t0 = enq.get('t8-q1')
for s in samples:
    if s.get('request_id') == 't8-q2' and s.get('position') is not None:
        print('abs', round(s['_t'], 2), 'pos', s.get('position'), 'eta',
              s.get('eta_seconds'), 'waited', s.get('waited_seconds'))

import sqlite3
db = sqlite3.connect('evidence/t8/pacer.db')
rows = db.execute(
    "select request_id, tier, enqueue_ts, release_ts, done_ts from tasks "
    "where request_id like 't8-q%' order by enqueue_ts").fetchall()
print('---- db ----')
for r in rows:
    print(r[0], 'tier', r[1], 'enq %.6f' % r[2],
          'rel', r[3] and round(r[3], 3), 'done', r[4] and round(r[4], 3))
