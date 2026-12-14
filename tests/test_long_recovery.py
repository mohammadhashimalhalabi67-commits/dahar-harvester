"""Local recovery contract tests. All HTTP responses are mocked or loopback fixtures."""
import asyncio,json,socket,sqlite3,time
import httpx,pytest
from harvester import recovery,daily,poet_queue as pq,worker as w
from harvester.reliability import Budget,SafetyPause,DEFAULTS
from harvester.storage import Store,dumps
from test_core import add_job,store
from test_daily import daily_app,make_queue,tick,complete_current,HEAD
def test_unlimited_runtime_and_disk(store,monkeypatch):
    add_job(store,options={'max_runtime_minutes':0,'min_free_gb':0})
    run=store.one('SELECT * FROM crawl_runs');budget=Budget(store,run,{'max_runtime_minutes':0,'min_free_gb':0})
    budget.elapsed=10**9;budget.check()
    budget.options['max_runtime_minutes']=1
    with pytest.raises(SafetyPause):budget.check()
    assert store.one('SELECT pause_reason FROM crawl_runs')['pause_reason']=='runtime_limit'
    store.execute("UPDATE crawl_runs SET desired='running'")
    budget.options['max_runtime_minutes']=0;budget.options['min_free_gb']=10**9;budget.last_disk=time.monotonic()-2
    with pytest.raises(SafetyPause):budget.check()
    assert store.one('SELECT pause_reason FROM crawl_runs')['pause_reason']=='disk_safety'
def test_database_safety(store,monkeypatch):
    add_job(store);original=store.one
    monkeypatch.setattr(store,'one',lambda sql,args=():{'quick_check':'corrupt'} if sql=='PRAGMA quick_check' else original(sql,args))
    budget=Budget(store,original('SELECT * FROM crawl_runs'),{'min_free_gb':0,'db_integrity_interval_seconds':21600})
    budget.last_db=time.monotonic()-budget.options["db_integrity_interval_seconds"]-1
    with pytest.raises(SafetyPause):budget.check()
    assert original('SELECT pause_reason FROM crawl_runs')['pause_reason']=='db_safety'
def test_scheduler_transient_lock_is_not_safety_pause(daily_app):
    client,_=daily_app;ref=make_queue(client);s=daily.queue_store(ref)
    before=s.one('SELECT desired,status,pause_reason FROM poet_queues WHERE id=?',(ref['id'],))
    assert daily.transient_sqlite_lock(sqlite3.OperationalError('database is locked'))
    assert not daily.handle_queue_tick_error(s,ref['id'],sqlite3.OperationalError('database is locked'))
    after=s.one('SELECT desired,status,pause_reason FROM poet_queues WHERE id=?',(ref['id'],))
    assert after==before
def test_scheduler_real_database_error_still_pauses(daily_app):
    client,_=daily_app;ref=make_queue(client);s=daily.queue_store(ref)
    assert daily.handle_queue_tick_error(s,ref['id'],sqlite3.DatabaseError('database disk image is malformed'))
    row=s.one('SELECT desired,status,pause_reason FROM poet_queues WHERE id=?',(ref['id'],))
    assert row['desired']=='paused' and row['status']=='paused' and row['pause_reason']=='db_safety'
def test_elapsed_heartbeat_skips_busy_writer(daily_app,monkeypatch):
    client,_=daily_app;ref=make_queue(client);s=daily.queue_store(ref)
    original=s.try_execute
    calls=[]
    def busy(sql,args=(),timeout=.05):
        calls.append((sql,args,timeout))
        if 'elapsed=elapsed+' in sql:return False
        return original(sql,args,timeout)
    monkeypatch.setattr(s,'try_execute',busy)
    asyncio.run(daily.tick_queue(ref,5))
    assert calls and calls[0][2]<=.05
    assert s.one('SELECT pause_reason FROM poet_queues WHERE id=?',(ref['id'],))['pause_reason'] is None
def test_patch_existing_4452_queue(daily_app):
    client,_=daily_app;ref=make_queue(client,['2089']);s=daily.queue_store(ref)
    with s.connect() as db:
        db.execute('DELETE FROM queue_poets')
        db.executemany('INSERT INTO queue_poets(queue_id,position,source_id,url,status) VALUES (?,?,?,?,?)',[(ref['id'],i,str(i),'https://poetsgate.com/poet.php?pt='+str(i),'completed' if i<=5 else 'pending') for i in range(1,4453)])
    q=s.one('SELECT * FROM poet_queues');options=json.loads(q['options']);options['max_runtime_minutes']=120
    s.execute('UPDATE poet_queues SET options=?',(dumps(options),))
    before=s.rows('SELECT * FROM queue_poets ORDER BY position')
    path=recovery.patch_queue(s,ref['id'])
    assert path.is_file()
    assert s.rows('SELECT * FROM queue_poets ORDER BY position')==before
    after=json.loads(s.one('SELECT options FROM poet_queues')['options'])
    assert after=={**options,'max_runtime_minutes':0}
@pytest.mark.parametrize('code',[408,425,500,502,503,504,599,429,403])
def test_durable_retry_status(store,code):
    add_job(store);url=store.one('SELECT url FROM urls')['url']
    reason,terminal,wake=recovery.schedule(store,'test',url,w.Transient('HTTP '+str(code),code,600))
    assert not terminal and wake>=time.time()+599
    rebuilt=Store(store.path.parent,'https://example.com/')
    row=rebuilt.one('SELECT * FROM urls');assert row['status']=='waiting' and row['next_retry_at']==wake
    assert rebuilt.one('SELECT count(*) n FROM retry_history')['n']==1
@pytest.mark.parametrize('exc',[httpx.ReadTimeout('timeout'),httpx.ConnectError('refused'),httpx.ReadError('reset'),httpx.RemoteProtocolError('disconnected')])
def test_fetcher_network_classification(store,monkeypatch,exc):
    add_job(store);monkeypatch.setenv('DAHAR_ALLOW_LOCAL_TEST','1')
    async def exercise():
        async def handler(request):raise exc
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            f=w.Fetcher(store,'test',client,3,'example.com')
            with pytest.raises(w.Transient) as error:await f.request('https://example.com/',check_robots=False)
            assert error.value.status==0
            return error.value
    error=asyncio.run(exercise());url=store.one('SELECT url FROM urls')['url']
    recovery.schedule(store,'test',url,error)
    assert store.one('SELECT pause_reason FROM crawl_runs')['pause_reason']=='network_wait'
def test_dns_temporary(monkeypatch):
    monkeypatch.delenv('DAHAR_ALLOW_LOCAL_TEST',raising=False)
    monkeypatch.setattr(socket,'getaddrinfo',lambda *a,**k:(_ for _ in ()).throw(socket.gaierror('temporary DNS')))
    with pytest.raises(w.Transient):w.public_url('https://example.com/')
def test_retry_after_http_date():
    from email.utils import formatdate
    assert recovery.retry_after('120')==120
    assert 110<recovery.retry_after(formatdate(time.time()+120,usegmt=True))<=120
    assert recovery.delay(1,7200,'rate_limit_wait')>=7200
def test_429_never_site_stops():
    rate=w.RateControl(.5)
    for i in range(12):assert not rate.observe(429,.1,8000)
    assert rate.rate==.1 and rate.next>=time.monotonic()+7999
def test_isolated_403_and_sitewide(store):
    add_job(store);url=store.one('SELECT url FROM urls')['url']
    assert not recovery.block_check(store,'test',url)
    assert not recovery.block_check(store,'test',url)
    assert not recovery.schedule(store,'test',url,w.Transient('HTTP 403',403))[1]
    assert recovery.schedule(store,'test',url,w.Transient('HTTP 403',403))[1]
    assert store.one('SELECT status FROM urls')['status']=='failed'
    assert not recovery.block_check(store,'test','https://example.com/a')
    assert recovery.block_check(store,'test','https://example.com/b')
    assert store.one('SELECT pause_reason FROM crawl_runs')['pause_reason']=='site_block'
def test_per_item_budget_not_global(store):
    add_job(store,limit=30)
    for i in range(25):
        url='https://example.com/'+str(i);store.enqueue('test',url)
        recovery.schedule(store,'test',url,w.Transient('HTTP 500',500),{'item_retry_limit':1})
    Budget(store,store.one('SELECT * FROM crawl_runs'),{'min_free_gb':0}).check()
    assert store.one('SELECT desired FROM crawl_runs')['desired']=='running'
def test_one_failed_poet_continues_with_partial_export(daily_app):
    client,_=daily_app;ref=make_queue(client);tick(ref);complete_current(ref,error=True);tick(ref);tick(ref)
    s=daily.queue_store(ref);row=s.one('SELECT * FROM queue_poets WHERE position=1')
    assert row['status']=='completed_with_errors' and row['export_path']
    assert s.one('SELECT status FROM queue_poets WHERE position=2')['status']=='running'
def test_outage_wait_wake_same_queue(daily_app):
    client,starts=daily_app;ref=make_queue(client);tick(ref);s=daily.queue_store(ref)
    job=starts[-1];url=s.one('SELECT url FROM urls WHERE job_id=?',(job,))['url']
    recovery.schedule(s,job,url,w.Transient('offline'))
    s.execute("UPDATE crawl_runs SET status='waiting'")
    tick(ref);assert pq.snapshot(s,ref['id'])['status']=='waiting' and len(starts)==1
    client.post('/api/settings',headers=HEAD,json={'auto_resume':True})
    asyncio.run(daily.recover());tick(ref);assert len(starts)==1
    s.execute('UPDATE urls SET next_retry_at=0')
    s.execute('UPDATE crawl_runs SET next_retry_at=0')
    tick(ref)
    assert starts==[job,job] and s.one('SELECT position FROM queue_poets WHERE job_id=?',(job,))['position']==1
@pytest.mark.parametrize('reason',['user_pause','manual_stop','disk_safety','db_safety','site_block','internal_safety','resource_limit'])
def test_protected_pause_restart(daily_app,reason):
    client,starts=daily_app;ref=make_queue(client);tick(ref);s=daily.queue_store(ref)
    client.post('/api/settings',headers=HEAD,json={'auto_resume':True})
    s.execute("UPDATE poet_queues SET desired='paused',status='paused',pause_reason=?",(reason,))
    s.execute("UPDATE crawl_runs SET desired='paused',status='paused',pause_reason=?",(reason,))
    asyncio.run(daily.recover());tick(ref)
    assert len(starts)==1 and pq.snapshot(s,ref['id'])['desired']=='paused'
def test_restart_resumes_same_checkpoint(daily_app):
    client,starts=daily_app;ref=make_queue(client);tick(ref);s=daily.queue_store(ref);job=starts[-1]
    client.post('/api/settings',headers=HEAD,json={'auto_resume':True})
    s.execute("UPDATE crawl_runs SET status='interrupted',desired='paused',pause_reason=NULL")
    asyncio.run(daily.recover());tick(ref)
    assert starts==[job,job] and len(s.rows('SELECT * FROM queue_poets'))==3
def test_long_cooldown_and_outage_indefinite(store):
    add_job(store);url=store.one('SELECT url FROM urls')['url']
    for i in range(14):recovery.schedule(store,'test',url,w.Transient('offline'))
    row=store.one('SELECT * FROM urls')
    assert row['retries']==14 and row['status']=='waiting' and row['next_retry_at']>=time.time()+3599
    assert not recovery.awaken(store,'test')

def test_schema_failure_rolls_back(tmp_path,monkeypatch):
    import sqlite3
    from harvester import archive_history
    from harvester.storage import SCHEMA
    s=Store.__new__(Store);s.path=tmp_path/'example.com';s.path.mkdir();s.db_path=s.path/'database.sqlite'
    with s.connect() as db:db.executescript(SCHEMA)
    archive_history.migrate(s,False)
    before={r['name'] for r in s.rows('PRAGMA table_info(urls)')}
    monkeypatch.setitem(recovery.FIELDS,'urls',{**recovery.FIELDS['urls'],'invalid-name':'TEXT'})
    with pytest.raises(sqlite3.DatabaseError):recovery.migrate(s)
    assert s.one('PRAGMA user_version')['user_version']==2
    assert {r['name'] for r in s.rows('PRAGMA table_info(urls)')}==before
    assert not s.one("SELECT name FROM sqlite_master WHERE name='poet_queues'")
    assert list((s.path/'backups').glob('*before-schema-3*.sqlite'))
def test_single_network_failure_budget_with_connectivity(store):
    from harvester.storage import now
    add_job(store);url=store.one('SELECT url FROM urls')['url']
    store.execute('UPDATE urls SET last_attempt=?',(now(),))
    store.execute('INSERT INTO fetch_events(job_id,url,status,created_at) VALUES (?,?,200,?)',('test','https://example.com/robots.txt',now()))
    assert recovery.schedule(store,'test',url,w.Transient('one URL timeout'),{'item_retry_limit':1})[1]
    assert store.one('SELECT status FROM urls')['status']=='failed'
def test_poet_with_no_saved_person_continues(daily_app):
    client,_=daily_app;ref=make_queue(client);tick(ref);s=daily.queue_store(ref)
    job=s.one("SELECT job_id FROM queue_poets WHERE status='running'")['job_id']
    s.execute("UPDATE crawl_runs SET status='completed_with_errors' WHERE id=?",(job,))
    s.execute("UPDATE urls SET status='failed',retries=10,last_error='HTTP 500' WHERE job_id=?",(job,))
    tick(ref);tick(ref)
    assert s.one('SELECT status,retry_count FROM queue_poets WHERE position=1')=={'status':'failed','retry_count':10}
    assert s.one('SELECT status FROM queue_poets WHERE position=2')['status']=='running'

@pytest.mark.parametrize('status',[408,425,429,500,503,403])
def test_fetcher_http_transient_classification(store,monkeypatch,status):
    add_job(store);monkeypatch.setenv('DAHAR_ALLOW_LOCAL_TEST','1')
    async def check():
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda request:httpx.Response(status,headers={'Retry-After':'600'},content=b'temporary'))) as client:
            with pytest.raises(w.Transient) as exc:await w.Fetcher(store,'test',client,3,'example.com').request('https://example.com/',check_robots=False)
            assert exc.value.status==status and exc.value.retry_after>=600
    asyncio.run(check())
def test_real_worker_partial_failure_retry_and_reuse(tmp_path):
    import threading
    from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
    from test_integration import worker
    from test_advanced_integration import resume_local_wait
    class Handler(BaseHTTPRequestHandler):
        attempts=0;hits=[]
        def log_message(self,*args):pass
        def do_GET(self):
            type(self).hits.append(self.path)
            if self.path=='/robots.txt':body=b'User-agent: *\\nAllow: /';code=200
            elif self.path=='/':body=b'<html><a href="/bad">bad</a><a href="/retry">retry</a><a href="/good">good</a></html>';code=200
            elif self.path=='/bad':body=b'failed';code=500
            elif self.path=='/retry':
                type(self).attempts+=1;code=503 if type(self).attempts==1 else 200;body=b'<html>Recovered</html>'
            else:body=b'<html>Good</html>';code=200
            self.send_response(code);self.send_header('Content-Type','text/html');self.end_headers();self.wfile.write(body)
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler);threading.Thread(target=server.serve_forever,daemon=True).start()
    seed=f'http://127.0.0.1:{server.server_port}/'
    try:
        s=Store(tmp_path,seed);add_job(s,seed=seed,options={'images':False,'documents':False,'min_free_gb':0,'item_retry_limit':2})
        worker(s,seed,'test')
        preserved=s.rows('SELECT url,sha256 FROM pages')
        assert s.one('SELECT status FROM crawl_runs')['status']=='waiting'
        resume_local_wait(s,seed)
        assert s.one('SELECT status FROM crawl_runs')['status']=='completed_with_errors'
        assert s.one("SELECT status,retries FROM urls WHERE url LIKE '%/bad'")=={'status':'failed','retries':2}
        assert Handler.hits.count('/')==1 and Handler.hits.count('/good')==1 and Handler.hits.count('/retry')==2
        assert len(s.rows('SELECT * FROM pages'))==3
        assert all(s.one('SELECT sha256 FROM pages WHERE url=?',(p['url'],))['sha256']==p['sha256'] for p in preserved)
        assert s.one('PRAGMA integrity_check')['integrity_check']=='ok'
    finally:server.shutdown();server.server_close()

@pytest.mark.skip(reason="Private installation migration helper is intentionally not shipped")
def test_upgrade_failure_restores_database_and_settings(tmp_path,monkeypatch):
    import upgrade_real_poets as upgrade
    from harvester.storage import atomic
    install=tmp_path/'install';(install/'runtime').mkdir(parents=True)
    settings=install/'runtime'/'settings.json';original=b'{"auto_resume":false,"max_runtime_minutes":120}'
    settings.write_bytes(original)
    s=Store(tmp_path/'archive','https://poetsgate.com/')
    qid=pq.create(s,['https://poetsgate.com/poet.php?pt=2089'],{'max_runtime_minutes':120})
    before=s.rows('SELECT * FROM queue_poets')
    baseline=tmp_path/'baseline.json';atomic(baseline,dumps({'queue':s.one('SELECT * FROM poet_queues')}))
    exports=tmp_path/'exports.json';atomic(exports,'{}')
    monkeypatch.setattr(upgrade,'verify',lambda *args:{'verified':True})
    class OfflineSocket:
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def settimeout(self,value):pass
        def connect_ex(self,address):return 1
    monkeypatch.setattr(upgrade.socket,'socket',OfflineSocket)
    monkeypatch.setattr(upgrade,'FILES',['missing-source-file.py'])
    with pytest.raises(FileNotFoundError):upgrade.upgrade(install,tmp_path/'archive',baseline,exports)
    assert settings.read_bytes()==original
    assert json.loads(s.one('SELECT options FROM poet_queues')['options'])['max_runtime_minutes']==120
    assert s.rows('SELECT * FROM queue_poets')==before
    assert s.one('PRAGMA integrity_check')['integrity_check']=='ok'

def test_due_retry_waits_for_worker_resources(daily_app,monkeypatch):
    from fastapi import HTTPException
    from harvester import app as a
    client,starts=daily_app;ref=make_queue(client);tick(ref);s=daily.queue_store(ref);job=starts[-1]
    url=s.one('SELECT url FROM urls')['url'];recovery.schedule(s,job,url,w.Transient('offline'))
    s.execute("UPDATE crawl_runs SET status='waiting',next_retry_at=0")
    s.execute('UPDATE urls SET next_retry_at=0')
    monkeypatch.setattr(a,'start_worker',lambda *args:(_ for _ in ()).throw(HTTPException(409,'resources busy')))
    with pytest.raises(HTTPException):tick(ref)
    tick(ref)
    assert s.one('SELECT desired,status FROM poet_queues')=={'desired':'running','status':'waiting'}
