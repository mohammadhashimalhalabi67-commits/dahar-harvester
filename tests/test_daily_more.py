import asyncio,json
import httpx
from pathlib import Path
from harvester import catalog,daily,app as a
from harvester.storage import Store
from test_core import add_job
from test_daily import daily_app,seed_person
from harvester.worker import Paused

def test_catalog_pagination_resume_only_public_requests(tmp_path,monkeypatch):
    store=Store(tmp_path,'https://poetsgate.com/')
    add_job(store,job='catalog',seed='https://poetsgate.com/',profile='poetsgate',scope='single',options={'catalog':True,'max_poets':100})
    requests=[];interrupted=[False]
    def handler(req):
        requests.append((req.url.path,str(req.content)))
        if req.url.path=='/robots.txt':return httpx.Response(200,text='User-agent: *\nAllow: /')
        if req.url.path=='/':return httpx.Response(200,text='<a href="QSection_page.php?Section_ID=x&SectionType=">شعراء</a>')
        if req.url.path=='/QSection_page.php':return httpx.Response(200,text='<html>قسم</html>')
        assert req.url.path=='/GetSectionPage_jQury.php'
        from urllib.parse import parse_qs
        offset=int(parse_qs(req.content.decode())['PageStart'][0])
        if offset==20 and not interrupted[0]:interrupted[0]=True;raise Paused()
        return httpx.Response(200,json=[{'poet_id':i,'Poetscount':22} for i in range(offset+1,min(23,offset+21))])
    original=httpx.AsyncClient
    monkeypatch.setattr(catalog.httpx,'AsyncClient',lambda **kw:original(transport=httpx.MockTransport(handler),**kw))
    monkeypatch.setattr('harvester.worker.public_url',lambda url:None)
    async def immediate(self):self.active()
    monkeypatch.setattr(catalog.Fetcher,'wait',immediate)
    run=store.one('SELECT * FROM crawl_runs')
    async def check():
        import pytest
        with pytest.raises(Paused):await catalog.collect(store,run)
        await catalog.collect(store,run)
    asyncio.run(check())
    assert store.one('SELECT status FROM crawl_runs')['status']=='completed'
    assert len(store.rows('SELECT * FROM url_inventory'))==22
    posts=[b for p,b in requests if p=='/GetSectionPage_jQury.php']
    assert len(posts)==3 and sum('PageStart=0' in b for b in posts)==1

def test_standalone_poet_auto_export_backend_scheduler(daily_app):
    client,_=daily_app;store=Store(a.settings()['archive_root'],'https://poetsgate.com/');seed_person(store)
    seed='https://poetsgate.com/poet.php?pt=64'
    add_job(store,job='auto',seed=seed,profile='poetsgate',scope='poet',options={'auto_export':True})
    store.execute("UPDATE urls SET status='done'");store.execute("UPDATE crawl_runs SET status='completed'")
    a.register_job('auto',seed,str(store.path.parent))
    async def check():
        task=asyncio.create_task(daily.scheduler())
        try:
            for _ in range(100):
                await asyncio.sleep(.03)
                if store.one("SELECT name FROM sqlite_master WHERE name='library_completed_jobs'") and store.one("SELECT * FROM library_completed_jobs WHERE job_id='auto'"):return
            raise AssertionError('auto-export did not finish')
        finally:
            task.cancel()
            try:await task
            except asyncio.CancelledError:pass
    asyncio.run(check())
    path=store.one("SELECT path FROM library_completed_jobs WHERE job_id='auto'")['path']
    assert (Path(path)/'جميع القصائد.json').exists()

def test_opt_in_restart_resume_last_queue(daily_app):
    client,_=daily_app
    from test_daily import make_queue
    ref=make_queue(client)
    client.post('/api/settings',headers={'X-Dahar-Local':'1'},json={'auto_resume':True})
    asyncio.run(daily.recover())
    store=daily.queue_store(ref)
    assert store.one('SELECT desired,status FROM poet_queues')=={'desired':'running','status':'resuming'}
