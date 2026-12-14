import asyncio,json
from pathlib import Path
import httpx,pytest
from test_core import store,add_job,saved_poem
from harvester.worker import Fetcher
from harvester.large_files import download,FileSkipped
from harvester.reliability import Budget,SafetyPause
from harvester.warc import response_segment,assemble
from harvester.maintenance import audit
from test_daily import daily_app,make_queue,tick,complete_current
from test_advanced_integration import advanced_server,Handler
from test_integration import worker
from harvester.storage import Store

def test_oversize_file_recorded_not_completed(store,monkeypatch):
    add_job(store);store.media_ref('https://example.com/big','video','https://example.com/',{})
    def handler(req):
        if req.url.path=='/robots.txt':return httpx.Response(200,content=b'User-agent: *\nAllow: /')
        return httpx.Response(200,headers={'Content-Length':'2000000'},content=b'not downloaded')
    monkeypatch.setattr('harvester.worker.public_url',lambda url:None)
    async def immediate(self):self.active()
    monkeypatch.setattr(Fetcher,'wait',immediate)
    async def check():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            with pytest.raises(FileSkipped):await download(Fetcher(store,'test',client,3,'example.com'),'https://example.com/big','video',{'max_video_mb':.01})
    asyncio.run(check())
    assert store.one('SELECT expected_size,status FROM media')=={'expected_size':2000000,'status':'discovered'}
    assert not store.rows("SELECT * FROM download_parts WHERE status='completed'")
def test_warc_audit_checks_actual_record(store):
    item=saved_poem(store);page=store.one('SELECT * FROM pages')
    response_segment(store,'test',page,(store.path/page['raw_path']).read_bytes());assemble(store,'test')
    result=audit(store);assert result['healthy'],result
    assert result['warc_records']>=1
def test_sitemap_cursor_survives_frontier_budget(tmp_path,advanced_server):
    store=Store(tmp_path,advanced_server);add_job(store,seed=advanced_server,options={'sitemaps':True,'max_queue_size':2,'images':False,'min_free_gb':0})
    worker(store,advanced_server,'test');assert store.one('SELECT status FROM crawl_runs')['status']=='paused'
    unfinished=store.rows("SELECT * FROM sitemap_progress WHERE status!='done'");assert unfinished
    options=json.loads(store.one('SELECT options FROM crawl_runs')['options']);options['max_queue_size']=30
    store.execute("UPDATE crawl_runs SET options=?,desired='running'",(json.dumps(options),))
    # Test the same saved cursor with deferred URLs re-enqueued, as start_worker does.
    for row in store.rows('SELECT * FROM frontier_rejections WHERE deferred=1'):
        if store.enqueue('test',row['url']):store.execute('DELETE FROM frontier_rejections WHERE id=?',(row['id'],))
    Handler.interrupt=False;worker(store,advanced_server,'test')
    assert len(store.rows("SELECT * FROM sitemap_progress WHERE status='done'"))==3
    assert sum(h['path']=='/sitemap.xml' for h in Handler.hits)==1
def test_total_failure_and_consecutive_budget(store):
    add_job(store);store.execute("UPDATE urls SET status='failed'")
    Budget(store,store.one('SELECT * FROM crawl_runs'),{'max_total_failures':1,'min_free_gb':0}).check()
def test_queue_aggregate_budget_pauses_without_reset(daily_app):
    client,_=daily_app;ref=make_queue(client);tick(ref)
    from harvester import daily,poet_queue
    store=daily.queue_store(ref);q=store.one('SELECT * FROM poet_queues');options=json.loads(q['options']);options['max_download_mb']=.001
    store.execute('UPDATE poet_queues SET options=?',(json.dumps(options),))
    store.execute("INSERT INTO fetch_events(job_id,bytes) VALUES (?,100000)",(ref['id']+'-2',))
    tick(ref);q=poet_queue.snapshot(store,ref['id']);assert q['desired']=='paused' and q['poets'][0]['position']==1
