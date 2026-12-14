import asyncio,hashlib,io,json,os,subprocess,sys,threading,time,zipfile
from pathlib import Path
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
import httpx,pytest
from bs4 import BeautifulSoup
from harvester.storage import Store,normalize,atomic,now,dumps
from harvester.profiles import load_profile,canonical,identity,assets,arabic_search
from harvester.adapter_poetsgate import verses,parse
from harvester.exports import export
from harvester.worker import RateControl,Fetcher,Transient,Paused,public_url

POEM="""<title>قصيدة</title><a href="poet.php?pt=64">المهلهل</a>
<span id="PoemTitle">أَلَيلَتَنا</span><div id="DivfinalPoem">
<div id="idB1_0" class="pmContainer">أَلَيلَتَنا بِذي حُسُمٍ أَنيري</div>
<div id="idB2_0" class="pmContainer">إِذا أَنتِ اِنقَضَيتِ فَلا تَحوري</div>
<div id="idB1_1" class="pmContainer">سطر ثانٍ</div>
<div id="idB2_1" class="pmContainer">عجز ثانٍ</div></div>"""
@pytest.fixture
def store(tmp_path):return Store(tmp_path,'https://example.com/')
def add_job(store,job='test',seed='https://example.com/',rate=3,profile='generic',mode='both',scope='domain',options=None,limit=20):
    store.execute("""INSERT INTO crawl_runs(id,seed,profile,mode,options,status,desired,created_at,updated_at,rate,max_pages,max_assets,scope)
    VALUES (?,?,?,?,?,'ready','running',?,?,?,?,?,?)""",
    (job,seed,profile,mode,dumps(options or {'images':True,'documents':True,'structured':True}),now(),now(),rate,limit,20,scope))
    store.enqueue(job,seed)
    return job
def saved_poem(store):
    page=store.save_page('https://example.com/poem.php?pm=27758',POEM.encode(),200,{'content-type':'text/html; charset=utf-8'})
    poet={'source_poet_id':'64','name':'المهلهل','source_url':'https://example.com/poet.php?pt=64','entity_type':'poet'}
    store.execute('INSERT OR IGNORE INTO people(source_id,name,normalized_name,source_url,metadata) VALUES (?,?,?,?,?)',('64',poet['name'],poet['name'],poet['source_url'],dumps(poet)))
    return store.save_item(parse(BeautifulSoup(POEM,'html.parser'),page['url']),page)

def test_database_and_indexes(store):
    assert store.one('PRAGMA integrity_check')['integrity_check']=='ok'
    assert store.one('PRAGMA user_version')['user_version']==4
    assert len(store.rows("SELECT name FROM sqlite_master WHERE type='table'"))>=15
def test_idempotent_migration(store):
    other=Store(store.path.parent,'https://example.com/')
    assert other.one('PRAGMA user_version')['user_version']==4
def test_transaction_rollback(store):
    with pytest.raises(RuntimeError):
        with store.connect() as db:
            db.execute("INSERT INTO errors(message) VALUES ('should rollback')")
            raise RuntimeError()
    assert not store.rows('SELECT * FROM errors')
@pytest.mark.parametrize('source,expected',[
 ('HTTPS://EXAMPLE.com:443/a?utm_source=z&b=2&a=1#fragment','https://example.com/a?a=1&b=2'),
 ('http://example.com:80','http://example.com/'),
 ('https://example.com/الشعر','https://example.com/%D8%A7%D9%84%D8%B4%D8%B9%D8%B1')])
def test_normalize(source,expected):assert normalize(source)==expected
@pytest.mark.parametrize('url',['file:///tmp/x','javascript:alert(1)','http://user:pass@example.com','https:///nohost'])
def test_bad_urls(url):
    with pytest.raises(ValueError):normalize(url)
def test_poet_canonical():
    assert canonical('https://poetsgate.com/poet_64.html')=='https://poetsgate.com/poet.php?pt=64'
    assert canonical('https://poetsgate.com/poem.php?pm=3&Title=x')=='https://poetsgate.com/poem.php?pm=3'
def test_atomic(tmp_path):
    path=tmp_path/'x';atomic(path,'أهلاً');assert path.read_text('utf-8')=='أهلاً';assert not list(tmp_path.glob('*.tmp'))
def test_hash_dedupe(store):
    a=store.blob(b'one');b=store.blob(b'one',ext='.jpg')
    assert a[:2]==b[:2] and not a[2] and b[2]
    assert a[0]==hashlib.sha256(b'one').hexdigest()
    assert len(list((store.path/'assets/blobs').iterdir()))==1
def test_queue_dedupe_and_limits(store):
    add_job(store,limit=2)
    assert store.enqueue('test','https://example.com/second')
    assert not store.enqueue('test','https://example.com/third')
    assert not store.enqueue('test','https://example.com/second')
    assert len(store.rows('SELECT * FROM urls'))==2
def test_queue_persistence(store):
    add_job(store);store.execute("UPDATE urls SET status='processing'")
    other=Store(store.path.parent,'https://example.com/')
    assert other.one('SELECT * FROM urls')['status']=='processing'
    other.execute("UPDATE urls SET status='pending' WHERE status='processing'")
    assert store.one('SELECT * FROM urls')['status']=='pending'
def test_profile_load():
    assert load_profile('auto','https://poetsgate.com/').name=='poetsgate'
    assert load_profile('auto','https://example.com/').name=='generic'
    with pytest.raises(ValueError):load_profile('missing','https://example.com/')
def test_generic():
    p=load_profile('generic','https://example.com/')
    s=BeautifulSoup('<a href="/a">A</a><a href="https://external.org">E</a>','html.parser')
    assert p.discover(s,'https://example.com/','domain')==['https://example.com/a']
    assert p.parse(s,'https://example.com/') is None
def test_config_selectors():
    from harvester.profiles import Profile
    p=Profile({'name':'test','fields':{'title':'h1','text':'article'}})
    assert p.parse(BeautifulSoup('<h1>T</h1><article>Body</article>','html.parser'),'https://example.com/')['text']=='Body'
def test_poet():
    html='<title>الشاعر المهلهل | بوابة</title><div id="profile">سيرة عربية</div><span id="Poems">52</span>'
    r=parse(BeautifulSoup(html,'html.parser'),'https://poetsgate.com/poet.php?pt=64')
    assert r['poet']['number_of_poems']==52 and r['poet']['biography']=='سيرة عربية'
def test_verses():
    r=verses(BeautifulSoup(POEM,'html.parser'))
    assert len(r['verses'])==2
    assert r['verses'][0]['sadr']=='أَلَيلَتَنا بِذي حُسُمٍ أَنيري'
    assert r['verses'][1]['ajuz']=='عجز ثانٍ'
    assert r['full_original_text']=='\n'.join(r['lines'])
@pytest.mark.parametrize('html',[
 '<div id="DivfinalPoem"><div class="pmContainer" id="idB1_0">A</div></div>',
 '<div id="DivfinalPoem"><div class="pmContainer" id="idB1_0">A</div><div class="pmContainer" id="idB2_1">B</div></div>',
 '<div id="DivfinalPoem"><p>Free line one</p><p>Free line two</p></div>',
 '<div id="DivfinalPoem"><div class="pmContainer">A</div><div class="pmContainer">B</div></div>'])
def test_ambiguous_preserved(html):
    r=verses(BeautifulSoup(html,'html.parser'))
    assert r['verse_parse_status']=='needs_review' and not r['verses'] and r['lines']
def test_translation_separator_falls_back_to_table_text():
    html='<div id="DivfinalPoem"><table><tr><td>سطر عربي</td></tr><tr><td><div class="pmContainer" id="idB3_1"><pmspn></pmspn></div></td></tr><tr><td>Foreign line</td></tr></table></div>'
    r=verses(BeautifulSoup(html,'html.parser'))
    assert r['verse_parse_status']=='needs_review' and not r['verses']
    assert r['full_original_text']=='سطر عربي\nForeign line'
def test_poem_identity_and_person(store):
    a=saved_poem(store);b=saved_poem(store)
    assert a['id']==b['id'] and a['person_id'] is not None
    assert len(store.rows('SELECT * FROM people'))==1
    assert len(store.rows('SELECT * FROM content_items'))==1
def test_biography_retained(store):
    p=store.save_page('https://example.com/poet.php?pt=64',b'p',200,{'content-type':'text/html'})
    poet={'source_poet_id':'64','name':'المهلهل','source_url':p['url'],'biography':'سيرة'}
    store.save_item({'type':'poet','title':'المهلهل','poet':poet},p)
    poem=saved_poem(store)
    assert json.loads(store.one('SELECT * FROM people')['metadata'])['biography']=='سيرة'
    assert store.one('SELECT * FROM relationships')['child_id']==poem['id']
def test_media_relationships(store):
    item=saved_poem(store)
    media=store.media_ref('https://example.com/a.jpg','images',item['source_url'],{'alt':'صورة'})
    store.media_ref('https://example.com/a.jpg','images',item['source_url'],{'alt':'صورة'})
    assert len(store.rows('SELECT * FROM media'))==1
    assert len(store.rows('SELECT * FROM attachments'))==1
def test_asset_discovery():
    s=BeautifulSoup('<img src="/a.jpg" alt="صورة"><audio src="/a.mp3"></audio><a href="/a.pdf">PDF</a><iframe src="https://video.example/embed/a"></iframe>','html.parser')
    assert {x[1] for x in assets(s,'https://example.com/')}=={'images','audio','documents','embed'}
def test_arabic_search():
    assert arabic_search('أَهْلاً')=='اهلا'
    assert parse(BeautifulSoup(POEM,'html.parser'),'https://poetsgate.com/poem.php?pm=1')['full_original_text'].startswith('أَلَيلَتَنا')
@pytest.mark.parametrize('fmt',['json','zip','xlsx','txt','csv'])
def test_exports(store,fmt):
    item=saved_poem(store);path=export(store,fmt,item['person_id'])
    assert path.is_file() and path.stat().st_size
    if fmt=='json':
        d=json.loads(path.read_text('utf-8'));assert len(d['poems'])==1;assert 'أَلَيلَتَنا' in path.read_text('utf-8')
    if fmt=='zip':
        with zipfile.ZipFile(path) as z:
            assert z.testzip() is None
            manifest=json.loads(z.read('manifest.json'))
            assert manifest['poem_count']==1
            for f in manifest['files']:assert hashlib.sha256(z.read(f['path'])).hexdigest()==f['sha256']
    if fmt=='xlsx':
        from openpyxl import load_workbook
        wb=load_workbook(path);assert wb.active.cell(2,3).value=='أَلَيلَتَنا'
def test_xlsx_strips_illegal_control_chars_only_from_workbook(store):
    item=saved_poem(store)
    row=store.one("SELECT * FROM content_items WHERE id=?",(item['id'],))
    data=json.loads(row['metadata']);data['full_original_text']='قبل\x12بعد'
    store.execute('UPDATE content_items SET metadata=? WHERE id=?',(json.dumps(data,ensure_ascii=False),item['id']))
    path=export(store,'xlsx',item['person_id'])
    from openpyxl import load_workbook
    wb=load_workbook(path);assert wb.active.cell(2,4).value=='قبلبعد'
    stored=json.loads(store.one('SELECT metadata FROM content_items WHERE id=?',(item['id'],))['metadata'])
    assert stored['full_original_text']=='قبل\x12بعد'
def test_generic_export_raw(store):
    store.save_page('https://example.com/',b'<html>Generic</html>',200,{'content-type':'text/html'})
    with zipfile.ZipFile(export(store,'zip')) as z:assert any(n.endswith('.html') for n in z.namelist())
def test_rate429():
    r=RateControl(1);assert not r.observe(429,.2,45)
    assert r.rate==.5 and r.next>=time.monotonic()+44
    r.observe(429,.2);assert not r.observe(429,.2)
def test_rate403():
    r=RateControl(.5);assert not r.observe(403,.2);assert not r.observe(403,.2)
    assert r.rate==.125
def test_adaptive_rate_increases_then_backs_off():
    r=RateControl(.2,adaptive=True,max_rate=1.0,increase_every=5,increase_factor=1.35,latency_limit=1.5)
    r.last_increase-=30
    for _ in range(5):assert not r.observe(200,.4)
    assert r.rate>.2 and r.last_change and r.last_change[0]=='increase'
    raised=r.rate
    assert not r.observe(429,.4,30)
    assert r.rate==max(.1,raised/2) and r.last_change[0]=='backoff_429'
def test_rate5xx_latency():
    r=RateControl(2);r.observe(503,.2);assert r.rate==1
    for _ in range(6):r.observe(200,.1)
    # One extreme slow response is noise and must not poison later healthy responses.
    r.observe(200,22.8);assert r.rate==1
    r.observe(200,.8);assert r.rate==1
    r.observe(200,.5);assert r.rate==1
    # Only sustained consecutive latency should reduce throughput.
    r.observe(200,3);assert r.rate==1
    r.observe(200,3);assert r.rate==1
    r.observe(200,3);assert r.rate==.75 and r.last_change[0]=='backoff_sustained_latency'
def test_fetcher_429_event(store):
    add_job(store)
    async def check():
        transport=httpx.MockTransport(lambda req:httpx.Response(429,headers={'Retry-After':'30'},content=b'limit'))
        async with httpx.AsyncClient(transport=transport) as c:
            f=Fetcher(store,'test',c,1,'example.com')
            with pytest.raises(Transient):await f.request('https://example.com/',check_robots=False)
            assert f.rate.rate==.5
    asyncio.run(check())
    assert store.one('SELECT * FROM fetch_events')['status']==429
def test_fetcher403_pause(store):
    add_job(store)
    async def check():
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda req:httpx.Response(403,content=b'no'))) as c:
            f=Fetcher(store,'test',c,3,'example.com')
            for url in ['https://example.com/','https://example.com/a']:
                with pytest.raises(Transient):await f.request(url,check_robots=False)
                f.rate.next=0
            with pytest.raises(Paused):await f.request('https://example.com/b',check_robots=False)
    asyncio.run(check())
    assert store.one('SELECT desired FROM crawl_runs')['desired']=='paused'
def test_private_access(monkeypatch):
    monkeypatch.delenv('DAHAR_ALLOW_LOCAL_TEST',raising=False)
    with pytest.raises(ValueError):public_url('http://127.0.0.1/')

def test_encoded_slash_fidelity():
    assert normalize('https://example.com/a%2Fb')=='https://example.com/a%2Fb'
def test_poetsgate_home_inventory():
    p=load_profile('poetsgate','https://poetsgate.com/')
    s=BeautifulSoup('<a href="/QSection_page.php?Section_ID=x">Era</a>','html.parser')
    assert p.discover(s,'https://poetsgate.com/','domain')==['https://poetsgate.com/QSection_page.php?Section_ID=x']
def test_source_labels():
    from harvester.adapter_poetsgate import source_labels
    s=BeautifulSoup('<a href="/QSection_page.php?SectionTitle=other">Menu</a><a href="QSection_page.php?SectionTitle=شعراء+الجاهلي">Era</a><a href="QSection_page.php?SectionTitle=غير+مصنف&SectionType=CountryID">Country</a>','html.parser')
    assert source_labels(s)['era']=='شعراء الجاهلي'
    assert source_labels(s)['country']=='غير مصنف'
def test_metadata_provenance_shared_blob(store):
    a=store.save_page('https://example.com/a',b'same',200,{'content-type':'text/html'})
    b=store.save_page('https://example.com/b',b'same',200,{'content-type':'text/html'})
    assert a['raw_path']==b['raw_path']
    metadata=list((store.path/'raw_html').glob('*.metadata-*.json'))
    assert len(metadata)==2
    assert {json.loads(p.read_text('utf-8'))['url'] for p in metadata}=={'https://example.com/a','https://example.com/b'}

def test_warc_idempotency_and_reassembly(store):
    from harvester.warc import response_segment,assemble
    from warcio.archiveiterator import ArchiveIterator
    page=store.save_page('https://example.com/a',b'original body',200,{'content-type':'text/html; charset=utf-8'})
    a=response_segment(store,'test',page,b'original body')
    b=response_segment(store,'test',page,b'original body')
    assert a==b
    with assemble(store,'test').open('rb') as stream:
        rows=list(ArchiveIterator(stream))
        assert len(rows)==1
        assert rows[0].rec_headers.get_header('WARC-Target-URI')=='https://example.com/a'
def test_zip_related_asset_hashes(store):
    item=saved_poem(store)
    media=store.media_ref('https://example.com/image.jpg','images',item['source_url'],{})
    digest,path,_=store.blob(b'image bytes')
    store.execute("UPDATE media SET status='downloaded',sha256=?,blob_path=? WHERE id=?",(digest,path,media['id']))
    with zipfile.ZipFile(export(store,'zip',item['person_id'])) as z:
        assert z.read(path)==b'image bytes'
        manifest=json.loads(z.read('manifest.json'))
        assert next(f for f in manifest['files'] if f['path']==path)['sha256']==digest
