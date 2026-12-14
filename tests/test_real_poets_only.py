"""PoetsGate workflow tests use mock HTTP and temporary archives only."""
import asyncio,json,sqlite3,zipfile
from pathlib import Path
import httpx,pytest
from bs4 import BeautifulSoup
from harvester import worker as w,daily,poet_queue as pq,poet_workflow as pw,app as a
from harvester.adapter_poetsgate import parse,poet_info,discover,enrich
from harvester.storage import Store,dumps
from harvester.library import export_poet,export_collection
from harvester.exports import package
from test_core import add_job,POEM
from test_daily import daily_app,make_queue,tick,seed_person,complete_current,HEAD
ROOT='<title>شاعر حقيقي</title><script>var PCatkey = "real";</script><div id="profile">سيرة</div><span id="Poems">1</span><div id="AllDivCat"></div>'
COLLECTION=ROOT.replace('"real"','"lbodq"').replace('شاعر حقيقي','موضوع')
def mock_worker(store,seed,monkeypatch,handler):
    import base64,os,subprocess,sys,threading
    from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
    class Bridge(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            data=json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            response=handler(httpx.Request(data['method'],data['url'],headers=data['headers'],content=base64.b64decode(data['body'])))
            body=json.dumps({'status':response.status_code,'headers':dict(response.headers),'body':base64.b64encode(response.content).decode()}).encode()
            self.send_response(200);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
    server=ThreadingHTTPServer(('127.0.0.1',0),Bridge);threading.Thread(target=server.serve_forever,daemon=True).start()
    base=Path(__file__).parents[1];env=dict(os.environ);env['PYTHONPATH']=str(base);env.pop('DAHAR_SUPERVISOR_PID',None)
    try:
        result=subprocess.run([sys.executable,'-X','utf8',str(base/'tests'/'mock_poets_worker.py'),str(store.path.parent),seed,f'http://127.0.0.1:{server.server_port}/'],cwd=base,env=env,capture_output=True,text=True,encoding='utf-8',timeout=80)
        assert result.returncode==0,result.stdout+result.stderr
    finally:server.shutdown();server.server_close()
def test_lbodq_classification_and_discovery():
    soup=BeautifulSoup(COLLECTION+'<a href="poem.php?pm=99">P</a>','html.parser');url='https://poetsgate.com/poet.php?pt=90011'
    assert poet_info(soup,url)['entity_type']=='collection'
    assert parse(soup,url)['type']=='collection'
    assert discover(soup,url,'poet')==[]
    async def forbidden(*args,**kwargs):raise AssertionError('enrich fetched a collection')
    asyncio.run(enrich(soup,url,forbidden,None,None))
def test_zero_poem_poet_skips_public_inventory(tmp_path):
    url='https://poetsgate.com/poet.php?pt=90013';s=Store(tmp_path,url)
    soup=BeautifulSoup('<title>شاعر بلا قصائد</title><div id="profile">سيرة</div><span id="Poems">0</span><div id="AllDivCat"></div>','html.parser')
    async def forbidden(*args,**kwargs):raise AssertionError('zero-poem poet must not call public inventory API')
    asyncio.run(enrich(soup,url,forbidden,s,'zero'))
def test_no_inventory_controls_without_count_is_zero(tmp_path):
    url='https://poetsgate.com/poet.php?pt=90014';s=Store(tmp_path,url)
    soup=BeautifulSoup('<title>شاعر بلا قائمة قصائد</title><div id="profile">سيرة</div>','html.parser')
    async def forbidden(*args,**kwargs):raise AssertionError('no-inventory poet must not call public inventory API')
    asyncio.run(enrich(soup,url,forbidden,s,'none'))
def test_missing_container_with_poem_signals_still_fails(tmp_path):
    url='https://poetsgate.com/poet.php?pt=90015';s=Store(tmp_path,url)
    soup=BeautifulSoup('<title>شاعر</title><script>var PCatkey = "real";</script><div id="profile">سيرة</div><span id="Poems">1</span>','html.parser')
    async def forbidden(*args,**kwargs):raise AssertionError('missing container should fail before fetch')
    with pytest.raises(ValueError,match='Poet list container missing'):
        asyncio.run(enrich(soup,url,forbidden,s,'bad'))
def test_empty_category_404_sentinel_does_not_fail_other_valid_category(tmp_path):
    url='https://poetsgate.com/poet.php?pt=90016';s=Store(tmp_path,url)
    soup=BeautifulSoup('<title>شاعر</title><script>var PCatkey = "good,empty";</script><div id="profile">سيرة</div><span id="Poems">1</span><div id="AllDivCat"></div>','html.parser')
    async def fetch(endpoint,method='GET',data=None,**kwargs):
        return object(), (b'404' if data['Category']=='empty' else b'[{"Poem_id":123,"title":"P"}]')
    asyncio.run(enrich(soup,url,fetch,s,'sentinel'))
    assert [a.get('href') for a in soup.select('#AllDivCat a')]==['https://poetsgate.com/poem.php?pm=123']
def test_all_categories_404_with_declared_count_stays_error(tmp_path):
    url='https://poetsgate.com/poet.php?pt=90017';s=Store(tmp_path,url)
    soup=BeautifulSoup('<title>شاعر</title><script>var PCatkey = "empty";</script><div id="profile">سيرة</div><span id="Poems">11</span><div id="AllDivCat"></div>','html.parser')
    async def fetch(*args,**kwargs):return object(),b'404'
    with pytest.raises(ValueError,match='inventory empty despite declared poem count'):
        asyncio.run(enrich(soup,url,fetch,s,'mismatch'))
def test_stale_category_falls_back_to_unfiltered_inventory(tmp_path):
    url='https://poetsgate.com/poet.php?pt=90018';s=Store(tmp_path,url)
    soup=BeautifulSoup('<title>شاعر</title><script>var PCatkey = "stale";</script><div id="profile">سيرة</div><span id="Poems">2</span><div id="AllDivCat"></div>','html.parser')
    async def fetch(endpoint,method='GET',data=None,**kwargs):
        return object(), (b'404' if data['Category']=='stale' else b'[{"Poem_id":123,"title":"A"},{"Poem_id":124,"title":"B"}]')
    asyncio.run(enrich(soup,url,fetch,s,'fallback'))
    assert [a.get('href') for a in soup.select('#AllDivCat a')]==[
        'https://poetsgate.com/poem.php?pm=123','https://poetsgate.com/poem.php?pm=124']
def test_root_classified_before_enrich_and_enqueue(tmp_path,monkeypatch):
    seed='https://poetsgate.com/poet.php?pt=90011';s=Store(tmp_path,seed)
    add_job(s,seed=seed,profile='poetsgate',scope='poet',options={'min_free_gb':0,'images':True})
    requests=[]
    def handler(request):
        requests.append(request.url.path)
        if request.url.path=='/robots.txt':return httpx.Response(200,text='User-agent: *\nAllow: /')
        assert request.url.path=='/poet.php'
        return httpx.Response(200,text=COLLECTION+'<a href="poem.php?pm=99">Do not enqueue</a>',headers={'Content-Type':'text/html'})
    async def forbidden(*args,**kwargs):raise AssertionError('collection enrichment called')
    monkeypatch.setattr('harvester.adapter_poetsgate.enrich',forbidden)
    mock_worker(s,seed,monkeypatch,handler)
    assert requests==['/robots.txt','/poet.php']
    assert s.one('SELECT status FROM crawl_runs')['status']=='skipped_collection'
    assert not s.rows('SELECT * FROM url_inventory')
    assert len(s.rows('SELECT * FROM urls'))==1
    assert not s.rows('SELECT * FROM content_items') and not s.rows('SELECT * FROM relationships')
    row=s.one('SELECT * FROM entity_classifications WHERE source_id=?',('90011',))
    assert row['excluded_from_poet_workflow']==1 and row['section_key']=='lbodq'
def test_known_collection_no_network_and_cancel_pending(tmp_path,monkeypatch):
    seed='https://poetsgate.com/poet.php?pt=2100';s=Store(tmp_path,seed)
    add_job(s,seed=seed,profile='poetsgate',scope='poet')
    s.enqueue('test','https://poetsgate.com/poem.php?pm=777')
    def forbidden(request):raise AssertionError('known collection used network')
    mock_worker(s,seed,monkeypatch,forbidden)
    assert all(r['status']=='skipped' and r['last_error']==pw.REASON for r in s.rows('SELECT * FROM urls'))
def test_queue_skips_collections_then_real_poet(daily_app):
    client,starts=daily_app;ref=make_queue(client,['4968','2089','64']);qid=ref['id'];tick(ref)
    s=daily.queue_store(ref);q=pq.snapshot(s,qid)
    assert len(starts)==1 and q['total']==3 and q['current']['position']==3
    assert q['counts']['skipped_collection']==2 and q['counts']['completed']==0
    assert [r['position'] for r in q['poets']]==[1,2,3]
    complete_current(ref);tick(ref);tick(ref)
    assert pq.snapshot(s,qid)['counts']['completed']==1
    assert pq.snapshot(s,qid)['id']==qid and s.one('SELECT count(*) n FROM poet_queues')['n']==1
    assert not (Path(a.settings()['library_root']).parent/'مجموعات شعرية دهار').exists()
def test_cached_real_poem_reuse_correct_author_export(tmp_path,monkeypatch):
    seed='https://poetsgate.com/poet.php?pt=90012';poem='https://poetsgate.com/poem.php?pm=27758';s=Store(tmp_path,seed)
    html=POEM.replace('poet.php?pt=64','poet.php?pt=5030')+'<a href="poet.php?pt=90012">شاعر حقيقي</a>'
    page=s.save_page(poem,html.encode(),200,{'content-type':'text/html'})
    saved=s.save_item(parse(BeautifulSoup(html,'html.parser'),poem),page)
    assert saved['person_id'] is None
    add_job(s,seed=seed,profile='poetsgate',scope='poet',options={'min_free_gb':0,'images':False})
    requests=[]
    def handler(request):
        requests.append(request.url.path)
        if request.url.path=='/robots.txt':return httpx.Response(200,text='User-agent: *\nAllow: /')
        if request.url.path=='/poet.php':return httpx.Response(200,text=ROOT,headers={'Content-Type':'text/html'})
        assert request.url.path=='/GetAllPoemsPote_jQury.php'
        return httpx.Response(200,json=[{'Poem_id':27758,'title':'قصيدة'}])
    mock_worker(s,seed,monkeypatch,handler)
    assert '/poem.php' not in requests and s.one('SELECT status FROM crawl_runs')['status']=='completed'
    person=s.one("SELECT * FROM people WHERE source_id='90012'")
    item=s.one("SELECT * FROM content_items WHERE type='poem'")
    assert item['id']==saved['id'] and item['person_id']==person['id'] and item['content_hash']==saved['content_hash']
    assert s.one('SELECT sha256 FROM pages WHERE url=?',(poem,))['sha256']==page['sha256']
    assert not s.rows("SELECT * FROM relationships WHERE type='member_of_collection'")
    assert s.rows("SELECT * FROM relationships WHERE type='authored'")
    folder=export_poet(s,person['id'],tmp_path/'شعراء دهار')
    assert len(list((folder/'القصائد').glob('*.json')))==1
    data=json.loads((folder/'جميع القصائد.json').read_text('utf-8'))
    assert data['software']=='Dahar Harvester 0.3.4' and len(data['poems'])==1
    for name in ['بيانات الشاعر.json','جميع القصائد.txt','جميع القصائد.xlsx','الأرشيف الكامل.zip']:assert (folder/name).is_file()
def test_real_poet_fresh_poem_fetch(tmp_path,monkeypatch):
    seed='https://poetsgate.com/poet.php?pt=90012';s=Store(tmp_path,seed)
    add_job(s,seed=seed,profile='poetsgate',scope='poet',options={'min_free_gb':0,'images':False})
    requests=[]
    def handler(request):
        requests.append(request.url.path)
        if request.url.path=='/robots.txt':return httpx.Response(200,text='User-agent: *\nAllow: /')
        if request.url.path=='/poet.php':return httpx.Response(200,text=ROOT,headers={'Content-Type':'text/html'})
        if request.url.path=='/GetAllPoemsPote_jQury.php':
            assert s.one("SELECT id FROM people WHERE source_id='90012'")
            return httpx.Response(200,json=[{'Poem_id':27758}])
        assert request.url.path=='/poem.php'
        return httpx.Response(200,text=POEM.replace('poet.php?pt=64','poet.php?pt=90012'),headers={'Content-Type':'text/html'})
    mock_worker(s,seed,monkeypatch,handler)
    assert requests.count('/poem.php')==1
    assert s.one('SELECT status FROM crawl_runs')['status']=='completed'
    assert s.one("SELECT count(*) n FROM content_items WHERE type='poem'")['n']==1
def test_collection_export_disabled(tmp_path):
    s=Store(tmp_path,'https://poetsgate.com/')
    with pytest.raises(ValueError):export_collection(s,1,tmp_path/'شعراء دهار')
    assert not (tmp_path/'مجموعات شعرية دهار').exists()
    p=seed_person(s,'2100','ثورات التغيير العربية',poems=0)
    with pytest.raises(ValueError):export_poet(s,p['id'],tmp_path/'شعراء دهار')
    with pytest.raises(ValueError):package(s,p['id'])
    assert not (tmp_path/'شعراء دهار').exists()
def test_migration_keeps_4452_positions_and_history(tmp_path):
    s=Store(tmp_path,'https://poetsgate.com/');qid='preserved';pq.create(s,[],{},queue_id=qid)
    with s.connect() as db:
        db.executemany('INSERT INTO queue_poets(queue_id,position,source_id,url,status) VALUES (?,?,?,?,?)',[(qid,i,str(10000+i),'https://poetsgate.com/poet.php?pt='+str(10000+i),'completed' if i<7 else 'pending') for i in range(1,4453)])
        db.execute("UPDATE queue_poets SET source_id='90000',url='https://poetsgate.com/poet.php?pt=90000' WHERE position=1")
        db.execute("UPDATE queue_poets SET source_id='2100',url='https://poetsgate.com/poet.php?pt=2100',status='running' WHERE position=7")
        db.execute("INSERT INTO url_inventory VALUES ('catalog','https://poetsgate.com/poet.php?pt=10008','https://poetsgate.com/QSection_page.php?Section_ID=lbodq')")
        db.execute('PRAGMA user_version=3')
    before=s.rows('SELECT queue_id,position,source_id,url FROM queue_poets ORDER BY position')
    pw.migrate(s)
    assert s.rows('SELECT queue_id,position,source_id,url FROM queue_poets ORDER BY position')==before
    assert s.one('SELECT status FROM queue_poets WHERE position=7')['status']=='skipped_collection'
    assert s.one('SELECT status FROM queue_poets WHERE position=8')['status']=='skipped_collection'
    assert s.one('SELECT status FROM queue_poets WHERE position=1')['status']=='completed'
    assert s.one('PRAGMA integrity_check')['integrity_check']=='ok' and not s.rows('PRAGMA foreign_key_check')
def test_schema_migration_atomic_rollback(tmp_path,monkeypatch):
    s=Store(tmp_path,'https://poetsgate.com/')
    s.execute('PRAGMA user_version=3')
    monkeypatch.setattr(pw,'SCHEMA',[*pw.SCHEMA,'INVALID SQL FOR FAULT INJECTION'])
    with pytest.raises(sqlite3.DatabaseError):pw.migrate(s)
    assert s.one('PRAGMA user_version')['user_version']==3
    assert s.one('PRAGMA integrity_check')['integrity_check']=='ok'
def test_existing_poet_export_refreshes_after_local_link(daily_app):
    client,_=daily_app;s=Store(a.settings()['archive_root'],'https://poetsgate.com/')
    p=seed_person(s,'64','المهلهل',poems=1);folder=export_poet(s,p['id'],a.settings()['library_root'])
    seed='https://poetsgate.com/poet.php?pt=64';add_job(s,seed=seed,profile='poetsgate',scope='poet',options={'auto_export':False})
    a.register_job('test',seed,str(s.path.parent))
    url='https://poetsgate.com/poem.php?pm=27758'
    page=s.save_page(url,POEM.encode(),200,{'content-type':'text/html'})
    parsed=parse(BeautifulSoup(POEM,'html.parser'),url)
    s.execute('INSERT INTO content_items(source_id,type,title,text,source_url,page_id,metadata,content_hash) VALUES (?,\'poem\',?,?,?,?,?,?)',('27758','قصيدة','text',url,page['id'],dumps({**parsed,'attribution_status':'awaiting_poet_record'}),'preserved'))
    root=s.one("SELECT * FROM content_items WHERE type='poet'")
    pw.link_local_poems(s,s.one('SELECT * FROM people WHERE id=?',(p['id'],)),root)
    before=s.one('SELECT count(*) n FROM fetch_events')['n']
    async def run():
        task=asyncio.create_task(daily.scheduler())
        try:
            for _ in range(100):
                await asyncio.sleep(.05)
                data=json.loads((folder/'جميع القصائد.json').read_text('utf-8'))
                if len(data['poems'])==2:return
            raise AssertionError('local attribution did not refresh export')
        finally:
            task.cancel()
            try:await task
            except asyncio.CancelledError:pass
    asyncio.run(run())
    assert s.one('SELECT count(*) n FROM fetch_events')['n']==before
    assert s.one('SELECT content_hash FROM content_items WHERE source_url=?',(url,))['content_hash']=='preserved'

def test_no_new_collection_membership_preserves_historical_relation(tmp_path):
    s=Store(tmp_path,'https://poetsgate.com/')
    url='https://poetsgate.com/poet.php?pt=5030'
    page=s.save_page(url,COLLECTION.encode(),200,{'content-type':'text/html'})
    parent=s.save_item(parse(BeautifulSoup(COLLECTION,'html.parser'),url),page)
    poem='https://poetsgate.com/poem.php?pm=27758'
    body=POEM.replace('poet.php?pt=64','poet.php?pt=5030')
    page=s.save_page(poem,body.encode(),200,{'content-type':'text/html'})
    parsed=parse(BeautifulSoup(body,'html.parser'),poem);child=s.save_item(parsed,page)
    assert child['person_id'] is None and not s.rows('SELECT * FROM relationships')
    s.execute('INSERT INTO relationships VALUES (?,?,?)',(parent['id'],child['id'],'member_of_collection'))
    before=s.rows('SELECT * FROM relationships')
    s.save_item(parsed,page)
    assert s.rows('SELECT * FROM relationships')==before

def test_reassignment_refreshes_both_real_poet_folders(tmp_path):
    s=Store(tmp_path,'https://poetsgate.com/')
    left=seed_person(s,'64','شاعر أول',poems=1);right=seed_person(s,'1425','شاعر ثان',poems=0)
    export_poet(s,left['id'],tmp_path/'شعراء دهار');export_poet(s,right['id'],tmp_path/'شعراء دهار')
    item=s.one("SELECT * FROM content_items WHERE type='poem' AND person_id=?",(left['id'],))
    page=s.one('SELECT * FROM pages WHERE id=?',(item['page_id'],))
    meta=json.loads(item['metadata']);meta['poet_context']=json.loads(right['metadata'])
    saved=s.save_item(meta,page)
    assert saved['person_id']==right['id']
    assert {r['person_id'] for r in s.rows("SELECT p.person_id FROM relationships r JOIN content_items p ON p.id=r.parent_id WHERE r.child_id=? AND r.type='authored'",(saved['id'],))}=={right['id']}
    assert {r['person_id'] for r in s.rows('SELECT * FROM poet_export_refresh')}=={left['id'],right['id']}

def test_resume_after_skipped_current_updates_running_status(daily_app):
    client,starts=daily_app;ref=make_queue(client,['2100','64'])
    assert client.post('/api/queues/'+ref['id']+'/pause',headers=HEAD,json={}).status_code==200
    assert client.post('/api/queues/'+ref['id']+'/resume',headers=HEAD,json={}).status_code==200
    tick(ref);q=pq.snapshot(daily.queue_store(ref),ref['id'])
    assert q['current']['source_id']=='64' and q['current']['position']==2
    assert q['status']=='running' and q['desired']=='running' and len(starts)==1
