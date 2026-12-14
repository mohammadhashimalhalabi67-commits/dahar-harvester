import asyncio,json
import pytest
from harvester import app as a,daily,poet_queue as pq
from harvester.storage import now
from test_daily import daily_app,make_queue,tick,complete_current
@pytest.mark.parametrize('code,total',[(403,3)])
def test_restart_opt_in_does_not_override_site_safety_pause(daily_app,code,total):
    client,starts=daily_app;ref=make_queue(client);tick(ref);store=daily.queue_store(ref)
    job=store.one("SELECT job_id FROM queue_poets WHERE status='running'")['job_id']
    store.execute("UPDATE crawl_runs SET status='paused',desired='paused',pause_reason='site_block'")
    for _ in range(total):store.execute('INSERT INTO fetch_events(job_id,status,kind,created_at) VALUES (?,?,"http",?)',(job,code,now()))
    client.post('/api/settings',headers={'X-Dahar-Local':'1'},json={'auto_resume':True})
    asyncio.run(daily.recover())
    assert pq.snapshot(store,ref['id'])['desired']=='paused' and len(starts)==1
def test_adaptive_backoff_does_not_ratchet_next_poet_baseline(daily_app):
    client,_=daily_app;ref=make_queue(client);tick(ref);row=complete_current(ref);store=daily.queue_store(ref)
    baseline=json.loads(store.one("SELECT options FROM poet_queues WHERE id=?",(ref['id'],))['options'])['rate']
    store.execute('UPDATE crawl_runs SET rate=.25 WHERE id=?',(row['job_id'],));tick(ref);tick(ref)
    second=store.one("SELECT job_id FROM queue_poets WHERE position=2")['job_id']
    assert store.one('SELECT rate FROM crawl_runs WHERE id=?',(second,))['rate']==baseline
def test_old_export_is_not_replaced_by_library(daily_app):
    import json,hashlib
    from harvester.storage import Store
    from harvester.exports import export
    from harvester.library import export_poet
    from test_daily import seed_person
    store=Store(a.settings()['archive_root'],'https://poetsgate.com/');person=seed_person(store)
    old=export(store,'json',person['id']);digest=hashlib.sha256(old.read_bytes()).hexdigest()
    folder=export_poet(store,person['id'],a.settings()['library_root'])
    assert hashlib.sha256(old.read_bytes()).hexdigest()==digest
    assert len(json.loads((folder/'جميع القصائد.json').read_text('utf-8'))['poems'])==2
