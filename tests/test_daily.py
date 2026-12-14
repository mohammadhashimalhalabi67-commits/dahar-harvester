import asyncio,json,zipfile
from pathlib import Path
import pytest
from fastapi.testclient import TestClient
from harvester import app as a
from harvester import daily,poet_queue as pq
from harvester.library import safe_name,export_poet,poet_folder
from harvester.storage import Store
from test_core import add_job
HEAD={'X-Dahar-Local':'1'}
@pytest.fixture
def daily_app(tmp_path,monkeypatch):
    monkeypatch.setattr(a,'SETTINGS',tmp_path/'settings.json')
    a.save_settings({'archive_root':str(tmp_path/'master'),'library_root':str(tmp_path/'سطح المكتب'/'شعراء دهار'),'jobs':[],'queues':[]})
    monkeypatch.setattr(a,'alive',lambda pid:False)
    starts=[]
    def start(store,job):
        starts.append(job);store.execute("UPDATE crawl_runs SET status='running',desired='running',worker_pid=NULL WHERE id=?",(job,));return 123
    monkeypatch.setattr(a,'start_worker',start)
    return TestClient(a.app),starts
def seed_person(store,pid='64',name='المهلهل',poems=2,review=False):
    url='https://poetsgate.com/poet.php?pt='+pid
    p=store.save_page(url,b'poet',200,{'content-type':'text/html'})
    poet={'source_poet_id':pid,'name':name,'source_url':url}
    store.save_item({'type':'poet','source_id':pid,'title':name,'poet':poet},p)
    for i in range(poems):
        pu='https://poetsgate.com/poem.php?pm='+pid+str(i)
        page=store.save_page(pu,'نص أصلي'.encode(),200,{'content-type':'text/html'})
        store.save_item({'type':'poem','source_id':pid+str(i),'source_poem_id':pid+str(i),'title':'عنوان مكرر:؟','full_original_text':'نص أصلي','poet':poet,'parse_status':'needs_review' if review else 'source_explicit','verses':[]},page)
    return store.one('SELECT * FROM people WHERE source_id=?',(pid,))
def complete_current(ref,error=False):
    store=daily.queue_store(ref);row=store.one("SELECT * FROM queue_poets WHERE queue_id=? AND status='running'",(ref['id'],));pid=row['source_id']
    person=seed_person(store,pid,name='شاعر '+pid,review=(pid=='64'))
    store.execute("UPDATE urls SET status='done' WHERE job_id=?",(row['job_id'],))
    for item in store.rows("SELECT source_url FROM content_items WHERE person_id=? AND type='poem'",(person['id'],)):
        store.enqueue(row['job_id'],item['source_url']);store.execute("UPDATE urls SET status='done' WHERE job_id=? AND url=?",(row['job_id'],item['source_url']))
        store.execute('INSERT OR IGNORE INTO url_inventory VALUES (?,?,?)',(row['job_id'],item['source_url'],row['url']))
    store.execute('UPDATE crawl_runs SET status=? WHERE id=?',('completed_with_errors' if error else 'completed',row['job_id']))
    return row
def make_queue(client,poets=None):
    r=client.post('/api/queues',headers=HEAD,json={'poets':poets or ['64','1425','1426']});assert r.status_code==200,r.text
    return daily.queue_ref(r.json()['id'])
def tick(ref):asyncio.run(daily.tick_queue(ref))
def test_arabic_rtl_labels():
    html=(a.BASE/'ui/index.html').read_text('utf-8')
    assert '<html lang="ar" dir="rtl">' in html
    for label in ['أداة أرشفة دهار','تحميل مجموعة شعراء','مواد تحتاج مراجعة','مجلد الأرشيف الرئيسي','متابعة المهمة غير المكتملة تلقائياً عند تشغيل الأداة','إيقاف آمن','متابعة','متابعة المهمة تلقائياً حتى الانتهاء']:assert label in html
    assert '>Start<' not in html and '>Pause<' not in html
@pytest.mark.parametrize('name',['عنوان: غير/صالح?*','CON','NUL.txt','A'*400,'...','قصيدة عربية'])
def test_safe_filename(name):
    value=safe_name(name)
    assert len(value)<=81 and value and not any(c in value for c in '<>:"/\\|?*')
    assert not value.endswith(('.', ' '))
def test_library_separate_folders_and_titles(daily_app):
    client,_=daily_app;store=Store(a.settings()['archive_root'],'https://poetsgate.com/')
    p=seed_person(store);folder=export_poet(store,p['id'],a.settings()['library_root'])
    assert folder.name=='المهلهل'
    files=list((folder/'القصائد').glob('*.json'));assert len(files)==2 and files[0].name!=files[1].name
    assert {json.loads(f.read_text('utf-8'))['source_poem_id'] for f in files}=={'640','641'}
    for name in ['بيانات الشاعر.json','جميع القصائد.json','جميع القصائد.xlsx','جميع القصائد.txt','الأرشيف الكامل.zip']:assert (folder/name).stat().st_size
    with zipfile.ZipFile(folder/'الأرشيف الكامل.zip') as z:assert json.loads(z.read('manifest.json'))['poem_count']==2
    other=seed_person(store,'99','المهلهل')
    folder2=export_poet(store,other['id'],a.settings()['library_root']);assert folder2!=folder and folder2.name.endswith('99')
    export_poet(store,p['id'],a.settings()['library_root']);assert len(list((folder/'القصائد').glob('*.json')))==2
def test_settings_persist_and_default(daily_app):
    client,_=daily_app
    assert client.get('/api/settings').json()['auto_continue'] and not client.get('/api/settings').json()['auto_resume']
    r=client.post('/api/settings',headers=HEAD,json={'rate':1,'auto_resume':True,'audio':True,'library_root':a.settings()['library_root']})
    assert r.status_code==200
    saved=json.loads(a.SETTINGS.read_text('utf-8'));assert saved['rate']==1 and saved['audio'] and saved['auto_resume']
    asyncio.run(daily.recover());assert Path(saved['library_root']).is_dir()
def test_multi_poet_queue_exports_and_persistence(daily_app):
    client,starts=daily_app;ref=make_queue(client)
    for _ in range(3):
        tick(ref);complete_current(ref);tick(ref)
    tick(ref);q=client.get('/api/queues/'+ref['id']).json()
    assert q['status']=='completed' and q['counts']['completed']==3 and q['poems']==6
    assert len(starts)==3 and len({r['export_path'] for r in q['poets']})==3
    reloaded=Store(ref['root'],ref['seed']);pq.initialize(reloaded);assert len(reloaded.rows("SELECT * FROM queue_poets WHERE status='completed'"))==3
def test_skip_completed_poet_no_worker(daily_app):
    client,starts=daily_app;store=Store(a.settings()['archive_root'],'https://poetsgate.com/');seed_person(store)
    url='https://poetsgate.com/poet.php?pt=64'
    add_job(store,job='old',seed=url,profile='poetsgate',scope='poet');store.execute("UPDATE urls SET status='done'");store.execute("UPDATE crawl_runs SET status='completed'")
    for item in store.rows("SELECT source_url FROM content_items WHERE type='poem'"):
        store.enqueue('old',item['source_url']);store.execute("UPDATE urls SET status='done'");store.execute('INSERT INTO url_inventory VALUES (?,?,?)',('old',item['source_url'],url))
    ref=make_queue(client,['64']);tick(ref);tick(ref)
    q=pq.snapshot(store,ref['id']);assert q['status']=='completed' and not starts and q['poets'][0]['job_id']=='old'
def test_resume_mid_poet_and_between_poets(daily_app):
    client,starts=daily_app;ref=make_queue(client);tick(ref)
    store=daily.queue_store(ref);current=store.one("SELECT * FROM queue_poets WHERE status='running'")
    store.execute("UPDATE crawl_runs SET status='interrupted',desired='paused' WHERE id=?",(current['job_id'],))
    asyncio.run(daily.recover())
    assert client.get('/api/unfinished').json()[0]['type']=='queue'
    assert client.post('/api/queues/'+ref['id']+'/resume',headers=HEAD,json={}).status_code==200
    tick(ref);assert starts[-1]==current['job_id']
    complete_current(ref);tick(ref)
    asyncio.run(daily.recover());client.post('/api/queues/'+ref['id']+'/resume',headers=HEAD,json={});tick(ref)
    assert store.one("SELECT source_id FROM queue_poets WHERE status='running'")['source_id']=='1425'
    assert store.one("SELECT status FROM queue_poets WHERE position=1")['status']=='completed'
def test_failed_poet_preserves_queue(daily_app):
    client,_=daily_app;ref=make_queue(client);tick(ref);complete_current(ref,error=True);tick(ref);tick(ref)
    store=daily.queue_store(ref)
    assert store.one("SELECT status FROM queue_poets WHERE position=1")['status']=='completed_with_errors'
    assert store.one("SELECT status FROM queue_poets WHERE position=2")['status']=='running'
def test_safety_pause_not_auto_resumed(daily_app):
    client,starts=daily_app;ref=make_queue(client);tick(ref);store=daily.queue_store(ref)
    store.execute("UPDATE crawl_runs SET status='paused',desired='paused'")
    tick(ref);tick(ref)
    assert len(starts)==1 and pq.snapshot(store,ref['id'])['desired']=='paused'
def test_stop_resume_queue(daily_app):
    client,_=daily_app;ref=make_queue(client);tick(ref);r=client.post('/api/queues/'+ref['id']+'/stop',headers=HEAD,json={});assert r.status_code==200
    store=daily.queue_store(ref);assert store.one('SELECT desired FROM crawl_runs')['desired']=='stopped'
    store.execute("UPDATE crawl_runs SET status='stopped'")
    client.post('/api/queues/'+ref['id']+'/resume',headers=HEAD,json={});tick(ref);assert store.one('SELECT desired FROM crawl_runs')['desired']=='running'
def test_auto_continue_off_waits_between(daily_app):
    client,_=daily_app;client.post('/api/settings',headers=HEAD,json={'auto_continue':False})
    ref=make_queue(client);tick(ref);complete_current(ref);tick(ref)
    assert pq.snapshot(daily.queue_store(ref),ref['id'])['desired']=='paused'

def test_pause_during_finalize_is_not_overwritten(daily_app,monkeypatch):
    client,_=daily_app;ref=make_queue(client,['64','1425']);tick(ref);complete_current(ref)
    store=daily.queue_store(ref);original=daily.export_poet
    def export_then_pause(*args,**kwargs):
        result=original(*args,**kwargs)
        store.execute("UPDATE poet_queues SET desired='paused',status='paused',pause_reason='user_pause' WHERE id=?",(ref['id'],))
        return result
    monkeypatch.setattr(daily,'export_poet',export_then_pause)
    tick(ref)
    q=pq.snapshot(store,ref['id'])
    assert q['desired']=='paused' and q['status']=='paused' and q['pause_reason']=='user_pause'
    assert store.one("SELECT status FROM queue_poets WHERE queue_id=? AND position=1",(ref['id'],))['status']=='completed'
    assert store.one("SELECT status FROM queue_poets WHERE queue_id=? AND position=2",(ref['id'],))['status']=='pending'
def test_review_readonly_filters(daily_app):
    client,_=daily_app;store=Store(a.settings()['archive_root'],'https://poetsgate.com/');seed_person(store,review=True)
    assert len(client.get('/api/review?poet=64').json())==2
    assert len(client.get('/api/review?source_id=640&reason=غير').json())==1
    assert not client.get('/api/review?poem=غيرموجود').json()
    assert store.one('SELECT count(*) n FROM content_items')['n']==3
def test_all_poets_feature_only_enqueues_catalog(daily_app):
    client,starts=daily_app
    r=client.post('/api/queues',headers=HEAD,json={'all_poets':True,'max_poets':3});assert r.status_code==200
    ref=daily.queue_ref(r.json()['id']);store=daily.queue_store(ref)
    assert store.one('SELECT catalog_job FROM poet_queues')['catalog_job'] and not starts
    assert not store.rows('SELECT * FROM queue_poets')
def test_folder_export_failure_is_resumable(daily_app,monkeypatch):
    client,_=daily_app;ref=make_queue(client);tick(ref);complete_current(ref)
    monkeypatch.setattr(daily,'export_poet',lambda *args:(_ for _ in ()).throw(OSError('disk full')))
    tick(ref);store=daily.queue_store(ref)
    assert pq.snapshot(store,ref['id'])['desired']=='paused'
    assert store.one("SELECT status FROM queue_poets WHERE position=1")['status']=='exporting'
def test_partial_page_limit_never_marked_complete(daily_app):
    client,_=daily_app;ref=make_queue(client);tick(ref);row=complete_current(ref);store=daily.queue_store(ref)
    store.execute('INSERT INTO url_inventory VALUES (?,?,?)',(row['job_id'],'https://poetsgate.com/poem.php?pm=999999',row['url']))
    tick(ref);assert store.one("SELECT status FROM queue_poets WHERE position=1")['status']=='completed_with_errors'
def test_invalid_poet_url():
    with pytest.raises(ValueError):pq.urls_from_input(['https://other.com/poet.php?pt=64'])
    assert len(pq.urls_from_input(['64','https://poetsgate.com/poet_64.html']))==1
