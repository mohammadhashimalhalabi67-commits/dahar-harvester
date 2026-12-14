import asyncio,gzip,hashlib,json,sqlite3,time
from pathlib import Path
import httpx,pytest
from harvester.storage import Store,SCHEMA,normalize,now
from harvester.archive_history import backup
from harvester.formats import sniff,decode_html
from harvester.reliability import Budget,SafetyPause,trap_reason,dry_report
from harvester.maintenance import audit,offline_reprocess,link_sources
from harvester.profiles import load_profile
from harvester.sitemaps import entries
from harvester.worker import Fetcher,Transient,RateControl
from harvester.large_files import download,FileSkipped
from test_core import add_job,saved_poem,store
from test_daily import daily_app,seed_person

def test_legacy_migration_backup(tmp_path):
    p=tmp_path/'example.com';p.mkdir();dbpath=p/'database.sqlite'
    with sqlite3.connect(dbpath) as db:
        db.executescript(SCHEMA);db.execute('PRAGMA user_version=1')
        db.execute("INSERT INTO pages(url,http_status,mime,fetched_at,sha256,raw_path,headers,bytes) VALUES ('https://example.com/',200,'text/html',?,?,'raw_html/old','{}',3)",(now(),hashlib.sha256(b'old').hexdigest()))
    store=Store(tmp_path,'https://example.com/')
    assert store.one('PRAGMA user_version')['user_version']==4
    copies=list((p/'backups').glob('*.sqlite'));assert len(copies)==3
    assert any(sqlite3.connect(p).execute('PRAGMA user_version').fetchone()[0]==1 for p in copies)
    assert store.one('SELECT count(*) n FROM page_versions')['n']==1
def test_history_changed_unchanged_missing(store):
    a=store.save_page('https://example.com/a',b'<html>old</html>',200,{'content-type':'text/html','etag':'a'},job_id='a',profile_name='generic',profile_version=2)
    store.save_page(a['url'],b'<html>new</html>',200,{'content-type':'text/html','etag':'b'},job_id='b',profile_name='generic',profile_version=2)
    assert store.one('SELECT change_status FROM pages')['change_status']=='updated'
    assert len(store.rows('SELECT * FROM page_versions'))==2
    store.save_page(a['url'],b'',304,{'etag':'b'})
    assert store.one('SELECT change_status FROM pages')['change_status']=='unchanged'
    store.save_page(a['url'],b'Gone',410,{'content-type':'text/plain'})
    current=store.one('SELECT * FROM pages')
    assert current['source_status']=='missing' and current['http_status']==200 and b'new' in (store.path/current['raw_path']).read_bytes()
    assert (store.path/a['raw_path']).read_bytes()==b'<html>old</html>'
    assert len(store.rows('SELECT * FROM page_versions'))==3
@pytest.mark.parametrize('encoding',['utf-8','cp1256','iso8859-6'])
def test_legacy_arabic_original_bytes(store,encoding):
    text='<html><body>شعر عربي جميل</body></html>';body=text.encode(encoding)
    page=store.save_page('https://example.com/a',body,200,{'content-type':'text/html; charset='+encoding})
    assert (store.path/page['raw_path']).read_bytes()==body
    assert 'شعر عربي جميل' in (store.path/page['decoded_path']).read_text('utf-8')
    assert decode_html(body,'text/html; charset='+encoding)[0]==text
def test_wrong_utf8_header():
    body='العربية'.encode('cp1256');assert decode_html(body,'text/html; charset=utf-8')[0]=='العربية'
@pytest.mark.parametrize('body,mime',[(b'%PDF-1.7\n','application/pdf'),(b'PK\x03\x04x','application/zip'),(b'\x89PNG\r\n\x1a\n','image/png'),(b'ID3abc','audio/mpeg'),(b'0000ftypisom','video/mp4'),(b'<html>body</html>','text/html')])
def test_mime_sniff(body,mime):assert sniff(body,'https://example.com/file','text/plain')==mime
def test_provenance_and_offline_scopes(store):
    item=saved_poem(store);meta=json.loads(item['metadata']);p=meta['provenance']
    for k in ['source_site','source_url','canonical_url','fetched_at','crawl_job_id','response_hash','raw_snapshot','profile_name','profile_version','parser_version','extracted_at']:assert k in p
    assert p['parser_version']=='0.3.4'
    before=store.one('SELECT count(*) n FROM fetch_events')['n']
    profile=load_profile('poetsgate',item['source_url'])
    assert offline_reprocess(store,profile,'item',item_id=item['id'])['reextracted']==1
    assert offline_reprocess(store,profile,'poet',person_id=item['person_id'])['reextracted']==1
    assert store.one('SELECT count(*) n FROM fetch_events')['n']==before
    assert len(store.rows('SELECT * FROM extraction_history'))>=2
    assert profile.config['profile_version']==2
def test_backup_unique_and_integrity(store):
    saved_poem(store);one=backup(store);digest=hashlib.sha256(one.read_bytes()).hexdigest();two=backup(store)
    assert one!=two and hashlib.sha256(one.read_bytes()).hexdigest()==digest
    with sqlite3.connect(two) as db:assert db.execute('PRAGMA integrity_check').fetchone()[0]=='ok'
@pytest.mark.parametrize('url',['https://example.com/logout','https://example.com/post?action=delete','https://example.com/search?q=a','https://example.com/a?PHPSESSID=123'])
def test_traps(store,url):
    add_job(store);assert trap_reason(store,'test',url,{}) is not None
def test_identity_parameters_not_removed():
    assert '?pm=64' in normalize('https://example.com/a?utm_source=a&pm=64')
    assert normalize('https://example.com/a?filter=blue&sort=x')==normalize('https://example.com/a?sort=x&filter=blue')
def test_query_explosion(store):
    add_job(store)
    for i in range(5):store.execute('INSERT INTO url_inventory VALUES (?,?,?)',('test',f'https://example.com/shop?color={i}','seed'))
    assert trap_reason(store,'test','https://example.com/shop?color=6',{'query_variants':5})
def test_task_budgets_and_disk(store,monkeypatch):
    add_job(store);run=store.one('SELECT * FROM crawl_runs');b=Budget(store,run,{'min_free_gb':0,'max_download_mb':.001})
    with pytest.raises(SafetyPause):b.check(extra=100000)
    assert store.one('SELECT pause_reason FROM crawl_runs')['pause_reason']=='resource_limit'
    store.execute("UPDATE crawl_runs SET desired='running'")
    monkeypatch.setattr('harvester.reliability.shutil.disk_usage',lambda p:type('Disk',(),{'free':1})())
    with pytest.raises(SafetyPause):Budget(store,run,{'min_free_gb':20}).check()
    assert store.one('SELECT pause_reason FROM crawl_runs')['pause_reason']=='disk_safety'
def test_runtime_budget(store):
    add_job(store);b=Budget(store,store.one('SELECT * FROM crawl_runs'),{'min_free_gb':0,'max_runtime_minutes':.001});b.started-=1
    with pytest.raises(SafetyPause):b.check()
def test_sitemap_streaming_gzip_text_and_index(tmp_path):
    p=tmp_path/'index.xml.gz';p.write_bytes(gzip.compress(b'<sitemapindex><sitemap><loc>https://example.com/n.xml</loc></sitemap></sitemapindex>'))
    assert list(entries(p))==[('sitemap','https://example.com/n.xml')]
    p=tmp_path/'text.txt';p.write_text('https://example.com/a\nhttps://example.com/b\n');assert len(list(entries(p)))==2
    p=tmp_path/'large.xml';p.write_text('<urlset>'+''.join(f'<url><loc>https://example.com/{i}</loc></url>' for i in range(20000))+'</urlset>')
    assert sum(1 for _ in entries(p))==20000
def test_source_links_keep_separate(tmp_path):
    left=Store(tmp_path,'https://example.com/');right=Store(tmp_path,'https://other.example/')
    a=saved_poem(left);body=b'<html><title>Another</title></html>';p=right.save_page('https://other.example/a',body,200,{'content-type':'text/html'})
    right.save_item({'type':'article','title':'Another','text':'separate'},p)
    assert link_sources(tmp_path,a['source_url'],p['url'],'alternate_source')['relation']=='alternate_source'
    assert len(left.rows('SELECT * FROM content_items'))==1 and len(right.rows('SELECT * FROM content_items'))==1
def test_integrity_audit_damage_report_no_delete(store):
    item=saved_poem(store);good=audit(store);assert good['healthy']
    raw=store.path/store.one('SELECT raw_path FROM pages')['raw_path'];raw.write_bytes(b'damaged')
    bad=audit(store);assert not bad['healthy'] and any(i['kind']=='sha256' for i in bad['issues'])
    assert store.one('SELECT count(*) n FROM content_items')['n']==1 and raw.exists()
def test_failed_center_retry_ignore(daily_app):
    client,_=daily_app
    r=client.post('/api/jobs',headers={'X-Dahar-Local':'1'},json={'url':'https://example.com/'});job=r.json()['id']
    from harvester import app
    store,_=app.job_store(job);store.execute("UPDATE crawl_runs SET status='paused'");store.execute("UPDATE urls SET status='failed',retries=3,last_error='HTTP 500'")
    failed=client.get('/api/failures').json();assert len(failed)==1
    item={'job_id':job,'url':'https://example.com/'}
    assert client.post('/api/failures/action',headers={'X-Dahar-Local':'1'},json={'action':'ignore','items':[item]}).status_code==200
    assert len(client.get('/api/failures').json())==1 and not client.get('/api/failures?ignored=false').json()
    client.post('/api/failures/action',headers={'X-Dahar-Local':'1'},json={'action':'retry','items':[item]})
    assert store.one('SELECT status,retries FROM urls')=={'status':'pending','retries':0}
def test_dry_run_bound_and_result(daily_app):
    client,_=daily_app;r=client.post('/api/jobs',headers={'X-Dahar-Local':'1'},json={'url':'https://example.com/','max_pages':999,'options':{'dry_run':True}})
    from harvester import app
    store,_=app.job_store(r.json()['id']);run=store.one('SELECT * FROM crawl_runs')
    assert run['max_pages']==100 and run['max_assets']==0 and not json.loads(run['options'])['auto_export']
    result=dry_report(store,run['id']);assert 'parser' in result and 'crawl_traps' in result
class Stream(httpx.AsyncByteStream):
    def __init__(self,chunks,fail=False):self.chunks=chunks;self.fail=fail
    async def __aiter__(self):
        for chunk in self.chunks:yield chunk
        if self.fail:raise httpx.ReadError('interrupted')
def test_partial_range_recovery(store,monkeypatch):
    add_job(store);attempts=[];content=b'A'*65536+b'B'*65536
    def handler(req):
        if req.url.path=='/robots.txt':return httpx.Response(200,content=b'User-agent: *\nAllow: /')
        attempts.append(dict(req.headers))
        if len(attempts)==1:return httpx.Response(200,headers={'Content-Length':str(len(content)),'ETag':'"v1"','Content-Type':'application/octet-stream'},stream=Stream([content[:65536]],True))
        return httpx.Response(206,headers={'Content-Range':f'bytes 65536-131071/{len(content)}','ETag':'"v1"'},stream=Stream([content[65536:]]))
    monkeypatch.setattr('harvester.worker.public_url',lambda url:None)
    async def immediate(self):self.active()
    monkeypatch.setattr(Fetcher,'wait',immediate)
    async def check():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            f=Fetcher(store,'test',client,3,'example.com')
            with pytest.raises(Transient):await download(f,'https://example.com/big','documents',{'min_free_gb':0})
            assert store.one('SELECT status FROM download_parts')['status']=='partial'
            result=await download(f,'https://example.com/big','documents',{'min_free_gb':0})
            assert (store.path/result['blob_path']).read_bytes()==content and result['bytes']==len(content)
    asyncio.run(check());assert attempts[1]['range']=='bytes=65536-' and attempts[1]['if-range']=='"v1"'
def test_exponential_backoff_and_domain_independence(store):
    add_job(store);r=RateControl(1);r.observe(429,.1,1);first=r.next-time.monotonic();r.observe(429,.1,1);second=r.next-time.monotonic();assert second>first*1.9
    from harvester.reliability import domain_row
    domain_row(store,'a.example',.5);domain_row(store,'b.example',.5);store.execute("UPDATE domain_limits SET cooldown_until=? WHERE domain='a.example'",(time.time()+60,))
    assert domain_row(store,'b.example',.5)['cooldown_until']==0
