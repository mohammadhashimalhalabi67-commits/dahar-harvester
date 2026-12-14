import asyncio,hashlib,time,json
import httpx,pytest
from test_core import store,add_job
from test_daily import daily_app
from harvester.large_files import download
from harvester.worker import Fetcher
from harvester.reliability import domain_row
def test_completed_asset_304_reuses_blob(store,monkeypatch):
    add_job(store);url='https://example.com/file';body=b'%PDF-1.7\nexample';digest,path,_=store.blob(body)
    store.execute("INSERT INTO download_parts(url,path,status,sha256,actual_size,expected_size,etag) VALUES (?,?,'completed',?,?,?,?)",(url,'assets/partials/old.part',digest,len(body),len(body),'"v1"'))
    seen=[]
    def handler(req):
        if req.url.path=='/robots.txt':return httpx.Response(200,content=b'User-agent: *\nAllow: /')
        seen.append(req.headers.get('If-None-Match'));return httpx.Response(304)
    monkeypatch.setattr('harvester.worker.public_url',lambda url:None)
    async def immediate(self):self.active()
    monkeypatch.setattr(Fetcher,'wait',immediate)
    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            result=await download(Fetcher(store,'test',client,3,'example.com'),url,'documents',{'refresh_policy':'changed'})
            assert result['sha256']==digest and (store.path/result['blob_path']).read_bytes()==body and result['existed']
    asyncio.run(run());assert seen==['"v1"']
def test_other_domain_dispatch_not_blocked_by_poet_queue(daily_app):
    client,starts=daily_app
    assert client.post('/api/queues',headers={'X-Dahar-Local':'1'},json={'poets':['64']}).status_code==200
    response=client.post('/api/jobs',headers={'X-Dahar-Local':'1'},json={'url':'https://example.com/'})
    assert response.status_code==200 and response.json()['id'] in starts
def test_distinct_domain_wait_is_independent(store,monkeypatch):
    add_job(store);domain_row(store,'blocked.example',1);store.execute("UPDATE domain_limits SET cooldown_until=? WHERE domain='blocked.example'",(time.time()+3600,))
    async def run():
        async with httpx.AsyncClient() as client:
            f=Fetcher(store,'test',client,3,'other.example');started=time.monotonic();await f.wait()
            assert time.monotonic()-started<1
    asyncio.run(run())
