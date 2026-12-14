import asyncio
from harvester import app as a,daily,poet_queue as pq
from harvester.storage import now
from test_daily import daily_app,make_queue,seed_person
from test_core import add_job
def test_500_poet_restart_at_121_keeps_120_complete(daily_app):
    client,starts=daily_app;ref=make_queue(client,[str(i) for i in range(1,501)]);store=daily.queue_store(ref)
    store.execute("UPDATE queue_poets SET status='completed' WHERE position<=120")
    seed='https://poetsgate.com/poet.php?pt=121';add_job(store,job='partial-121',seed=seed,profile='poetsgate',scope='poet')
    store.execute("UPDATE crawl_runs SET status='interrupted',desired='paused'")
    store.execute("UPDATE queue_poets SET status='running',job_id='partial-121' WHERE position=121")
    a.register_job('partial-121',seed,ref['root'])
    asyncio.run(daily.recover());client.post('/api/queues/'+ref['id']+'/resume',headers={'X-Dahar-Local':'1'},json={})
    asyncio.run(daily.tick_queue(ref));q=pq.snapshot(store,ref['id'])
    assert q['total']==500 and q['counts']['completed']==120 and q['current']['position']==121
    assert starts==['partial-121']
def test_queue_http_aggregates_exclude_reused_job(daily_app):
    client,_=daily_app;ref=make_queue(client,['64']);store=daily.queue_store(ref)
    for job,code,size in [(ref['id']+'-1',200,100),(ref['id']+'-1',429,20),('previous',200,9999)]:
        store.execute('INSERT INTO fetch_events(job_id,status,kind,bytes,created_at) VALUES (?,?,"http",?,?)',(job,code,size,now()))
    q=pq.snapshot(store,ref['id'])
    assert q['bytes']==120 and q['http']['200']==1 and q['http']['429']==1 and q['current_rps']==2/15

def test_scan_home_works_with_default_poet_scope(daily_app):
    client,_=daily_app
    r=client.post('/api/jobs',headers={'X-Dahar-Local':'1'},json={'url':'https://poetsgate.com/','scope':'poet','options':{'scan':True}})
    assert r.status_code==200
    store,_=a.job_store(r.json()['id']);run=store.one('SELECT * FROM crawl_runs WHERE id=?',(r.json()['id'],))
    assert run['scope']=='domain' and run['max_pages']==1 and run['max_assets']==0
