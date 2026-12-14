"""Backend-owned durable queue and daily-use API."""
import asyncio,json,sqlite3,time,uuid
from pathlib import Path
from fastapi import HTTPException
from pydantic import BaseModel,Field
from .storage import Store,now,dumps
from .profiles import identity
from . import poet_queue as pq
from .library import export_poet
from .poet_workflow import known,mark_queue,real_person
def api_module():
    from . import app
    return app
def queue_store(ref):
    store=api_module().archive_store(ref['root'],ref['seed'])
    if not getattr(store,'_queue_initialized',False):pq.initialize(store);store._queue_initialized=True
    return store
def transient_sqlite_lock(exc):
    if not isinstance(exc,sqlite3.OperationalError):return False
    code=getattr(exc,'sqlite_errorcode',None)
    base=(code & 0xff) if isinstance(code,int) else None
    text=str(exc).lower()
    return base in (sqlite3.SQLITE_BUSY,sqlite3.SQLITE_LOCKED) or 'database is locked' in text or 'database table is locked' in text
def handle_queue_tick_error(store,qid,exc):
    # Transient writer contention is retried on the next scheduler sweep; real DB errors still fail closed.
    if transient_sqlite_lock(exc):
        store.log(f'{qid} transient scheduler SQLite lock: {exc}',target='app')
        return False
    reason='db_safety' if isinstance(exc,sqlite3.DatabaseError) else 'internal_safety'
    store.execute("UPDATE poet_queues SET desired='paused',status='paused',pause_reason=? WHERE id=?",(reason,qid))
    pq.activity(store,qid,'حدث خطأ: '+str(exc))
    return True
def has_active_queue():
    return any(queue_store(ref).one("SELECT id FROM poet_queues WHERE id=? AND desired='running'",(ref['id'],)) for ref in api_module().settings()['queues'])
def pause_all_queues():
    for ref in api_module().settings()['queues']:
        queue_store(ref).execute("UPDATE poet_queues SET desired='paused',status='paused' WHERE id=? AND status NOT IN ('completed','completed_with_errors')",(ref['id'],))
async def recover():
    from .recovery import can_resume,AUTO_REASONS
    a=api_module();cfg=a.settings();Path(cfg['library_root']).mkdir(parents=True,exist_ok=True);children=set()
    for ref in cfg['queues']:
        store=queue_store(ref);q=store.one('SELECT * FROM poet_queues WHERE id=?',(ref['id'],))
        children.update(r['job_id'] for r in store.rows('SELECT job_id FROM queue_poets WHERE queue_id=?',(ref['id'],)));children.add(q['catalog_job'])
        if q['status'] in ('completed','completed_with_errors'):continue
        row=store.one("SELECT job_id FROM queue_poets WHERE queue_id=? AND status IN ('running','exporting') ORDER BY position LIMIT 1",(q['id'],))
        run=store.one('SELECT * FROM crawl_runs WHERE id=?',(row['job_id'],)) if row else None
        reason=q['pause_reason'] or (run['pause_reason'] if run else None)
        enabled=cfg['auto_resume'] or json.loads(q['options']).get('auto_resume',False)
        if enabled and can_resume(reason) and (not run or can_resume(run['pause_reason'])):
            state='waiting' if run and (run['status']=='waiting' or (run['pause_reason'] in AUTO_REASONS and (run['next_retry_at'] or 0)>time.time())) else 'resuming'
            if state=='waiting':store.execute("UPDATE crawl_runs SET status='waiting',desired='waiting' WHERE id=?",(run['id'],))
            store.execute("UPDATE poet_queues SET desired='running',status=? WHERE id=?",(state,q['id']))
        else:store.execute("UPDATE poet_queues SET desired='paused',status='paused' WHERE id=?",(q['id'],))
    for ref in cfg['jobs']:
        if ref['id'] in children:continue
        store,_=a.job_store(ref['id']);run=store.one('SELECT * FROM crawl_runs WHERE id=?',(ref['id'],))
        if not run or json.loads(run['options']).get('scan'):continue
        if run['status']=='waiting' and run['pause_reason'] in AUTO_REASONS:continue
        if cfg['auto_resume'] and run['status'] in ('ready','interrupted','paused') and can_resume(run['pause_reason']):
            store.execute("UPDATE crawl_runs SET status='ready',desired='running' WHERE id=?",(run['id'],))
def safety_paused(store,job):
    from .recovery import PROTECTED
    row=store.one('SELECT pause_reason FROM crawl_runs WHERE id=?',(job,))
    return bool(row and row['pause_reason'] in PROTECTED)
def queue_ref(qid):
    ref=next((r for r in api_module().settings()['queues'] if r['id']==qid),None)
    if not ref:raise HTTPException(404,'مجموعة الشعراء غير موجودة')
    return ref
def active_worker(domain=None):
    a=api_module()
    stores={str(a.archive_store(j['root'],j['seed']).db_path):a.archive_store(j['root'],j['seed']) for j in a.settings()['jobs']}
    for store in stores.values():
        if domain and store.path.name!=domain:continue
        for run in store.rows("SELECT * FROM crawl_runs WHERE status='running' AND worker_pid IS NOT NULL"):
            if a.alive(run['worker_pid']):return run
    return None
def completeness(store,row,run):
    if json.loads(run['options']).get('scan'):return False
    count=store.one("SELECT count(*) n FROM urls WHERE job_id=? AND kind='page' AND status='done'",(run['id'],))['n']
    discovered=store.one('SELECT count(*) n FROM url_inventory WHERE job_id=?',(run['id'],))['n']
    person=real_person(store,row['source_id'])
    if count<discovered+1 or not person:return False
    for u in store.rows('SELECT url FROM url_inventory WHERE job_id=?',(run['id'],)):
        if identity(u['url'],'poem'):
            item=store.one("SELECT * FROM content_items WHERE source_url=? AND type='poem'",(u['url'],))
            if not item or item['parse_status']=='parse_failure' or item['person_id']!=person['id']:return False
    return True
async def tick_queue(ref,delta=0,_chain=0):
    a=api_module();store=queue_store(ref);qid=ref['id'];q=store.one('SELECT * FROM poet_queues WHERE id=?',(qid,));options=json.loads(q['options'])
    if q['desired']!='running':return
    # Scheduler heartbeat is non-critical. Never wait 30s for the SQLite writer slot
    # and never pause the durable queue if this one bookkeeping update is contended.
    if delta and not store.try_execute('UPDATE poet_queues SET elapsed=elapsed+? WHERE id=?',(delta,qid),timeout=.05):
        store.log(f'{qid} skipped elapsed heartbeat because SQLite writer is busy',target='app')
    from .reliability import DEFAULTS
    import shutil
    policy={**DEFAULTS,**options};used=store.one('SELECT coalesce(sum(bytes),0) n FROM fetch_events WHERE job_id LIKE ?',(qid+'-%',))['n']
    reason=None
    if shutil.disk_usage(store.path).free<policy['min_free_gb']*1024**3:reason='تم إيقاف المهمة لحماية مساحة القرص.'
    elif policy['max_download_mb'] and used>=policy['max_download_mb']*1024**2:reason='بلغت مجموعة الشعراء حد حجم التحميل'
    elif policy['max_runtime_minutes'] and q['elapsed']>=policy['max_runtime_minutes']*60:reason='بلغت مجموعة الشعراء حد الوقت'
    if reason:
        from .recovery import category
        store.execute('UPDATE poet_queues SET pause_reason=? WHERE id=?',(category(reason),qid))
        store.execute("UPDATE poet_queues SET desired='paused',status='paused' WHERE id=?",(qid,));pq.activity(store,qid,reason)
        current=store.one("SELECT job_id FROM queue_poets WHERE queue_id=? AND status='running'",(qid,))
        if current:store.execute("UPDATE crawl_runs SET desired='paused',pause_reason=? WHERE id=?",(category(reason),current['job_id']))
        return
    if q['catalog_job']:
        run=store.one('SELECT * FROM crawl_runs WHERE id=?',(q['catalog_job'],))
        if run['status']=='completed':
            urls=[r['url'] for r in store.rows('SELECT url FROM url_inventory WHERE job_id=? ORDER BY rowid',(run['id'],))]
            with store.connect() as db:
                db.executemany('INSERT OR IGNORE INTO queue_poets(queue_id,position,source_id,url) VALUES (?,?,?,?)',[(qid,i,identity(u,'poet'),u) for i,u in enumerate(urls,1)])
                db.execute('UPDATE poet_queues SET catalog_job=NULL WHERE id=?',(qid,))
            pq.activity(store,qid,f'اكتمل دليل الشعراء — {len(urls)} شاعر')
        elif run['status'] in ('ready','paused','stopped','interrupted'):
            if q['status']=='resuming' or run['status']=='ready':
                if not active_worker('poetsgate.com'):a.start_worker(store,run['id']);store.execute("UPDATE poet_queues SET status='running' WHERE id=?",(qid,))
            else:store.execute("UPDATE poet_queues SET desired='paused',status='paused' WHERE id=?",(qid,))
            return
        elif run['status']=='completed_with_errors':
            store.execute("UPDATE poet_queues SET desired='paused',status='paused' WHERE id=?",(qid,));pq.activity(store,qid,'تعذر استكمال دليل الشعراء؛ راجع الأخطاء');return
        else:return
    row=store.one("SELECT * FROM queue_poets WHERE queue_id=? AND status IN ('pending','running','exporting') ORDER BY position LIMIT 1",(qid,))
    while row and known(store,row['source_id']):
        mark_queue(store,qid,row)
        pq.activity(store,qid,'مجموعة موضوعية متخطاة — '+(row['name'] or row['source_id']))
        row=store.one("SELECT * FROM queue_poets WHERE queue_id=? AND status IN ('pending','running','exporting') ORDER BY position LIMIT 1",(qid,))
    if not row:
        failed=store.one("SELECT count(*) n FROM queue_poets WHERE queue_id=? AND status IN ('failed','completed_with_errors','deferred')",(qid,))['n']
        store.execute("UPDATE poet_queues SET status=?,desired='completed' WHERE id=?",('completed_with_errors' if failed else 'completed',qid));pq.activity(store,qid,'اكتملت مجموعة الشعراء');return
    if row['status']=='pending':
        if active_worker('poetsgate.com'):return
        previous=pq.reusable_job(store,row['url']) if options.get('refresh_policy','new')=='new' and not options.get('refresh') else None
        job=previous['id'] if previous else f"{qid}-{row['position']}"
        if not previous:
            value=a.JobModel(url=row['url'],profile='poetsgate',scope='poet',mode='both',max_pages=options['max_pages'],
                max_assets=options.get('max_assets',1000),rate=options['rate'],options={**options,'auto_export':False})
            a.construct_job(value,job_id=job,start=False,root=ref['root'])
        store.execute("UPDATE queue_poets SET job_id=?,status='running' WHERE queue_id=? AND position=?",(job,qid,row['position']))
        pq.activity(store,qid,('إعادة استخدام الأرشيف المحفوظ — ' if previous else 'جاري تحميل الشاعر — ')+row['source_id'])
        if not previous:
            a.start_worker(store,job)
            store.execute("UPDATE poet_queues SET status='running',pause_reason=NULL,next_retry_at=NULL WHERE id=?",(qid,))
        row=store.one('SELECT * FROM queue_poets WHERE queue_id=? AND position=?',(qid,row['position']))
    run=store.one('SELECT * FROM crawl_runs WHERE id=?',(row['job_id'],))
    if run['status']=='waiting':
        from .recovery import awaken
        store.execute("UPDATE poet_queues SET status='waiting',pause_reason=?,next_retry_at=? WHERE id=?",(run['pause_reason'],run['next_retry_at'],qid))
        if not active_worker('poetsgate.com') and awaken(store,run['id']):
            a.start_worker(store,run['id'])
            store.execute("UPDATE poet_queues SET status='running',pause_reason=NULL,next_retry_at=NULL WHERE id=?",(qid,))
        return
    if run['status']=='ready' and run['desired']=='running' and q['status']=='waiting':return
    if run['status'] in ('paused','stopped','interrupted','ready'):
        if q['status']=='resuming' and not active_worker('poetsgate.com'):
            a.start_worker(store,run['id']);store.execute("UPDATE poet_queues SET status='running',pause_reason=NULL,next_retry_at=NULL WHERE id=?",(qid,))
        else:
            store.execute("UPDATE poet_queues SET status='paused',desired='paused',pause_reason=? WHERE id=?",(run['pause_reason'] or 'user_pause',qid));pq.activity(store,qid,'بانتظار المتابعة — تم حفظ موضع المهمة')
        return
    if run['status']=='running':
        if q['status']=='waiting':store.execute("UPDATE poet_queues SET status='running',pause_reason=NULL,next_retry_at=NULL WHERE id=?",(qid,))
        return
    if run['status'] not in ('completed','completed_with_errors'):return
    # Keep the queue's configured baseline rate stable between poets.
    # The per-domain adaptive state already persists separately in domain_limits;
    # copying a temporary backoff into queue options permanently ratchets later poets slower.
    person=real_person(store,row['source_id'])
    incomplete=run['status']!='completed' or not completeness(store,row,run)
    # Export all successfully saved poems even when some URLs remain unresolved.
    path=''
    if person and options.get('auto_export',True):
        store.execute("UPDATE queue_poets SET status='exporting',person_id=?,name=? WHERE queue_id=? AND position=?",(person['id'],person['name'],qid,row['position']))
        try:path=str(await asyncio.to_thread(export_poet,store,person['id'],options['library_root']))
        except Exception as exc:
            store.error(run['id'],row['url'],'library_export',exc)
            store.execute("UPDATE poet_queues SET desired='paused',status='paused',pause_reason='internal_safety' WHERE id=?",(qid,))
            pq.activity(store,qid,'تعذر تصدير مجلد الشاعر؛ أصلح المجلد ثم تابع');return
    failures=store.rows("SELECT url,retries,last_error FROM urls WHERE job_id=? AND status='failed'",(run['id'],))
    status='completed_with_errors' if incomplete and person else 'failed' if incomplete else 'completed'
    error=dumps(failures) if failures else 'لم تكتمل جميع القصائد' if incomplete else None
    count=store.one("SELECT count(*) n FROM content_items WHERE type='poem' AND person_id=?",(person['id'],))['n'] if person else 0
    store.execute("UPDATE queue_poets SET status=?,person_id=?,name=?,error=?,export_path=?,retry_count=?,failed_at=? WHERE queue_id=? AND position=?",
        (status,person['id'] if person else None,person['name'] if person else row['source_id'],error,path,sum(f['retries'] for f in failures),now() if incomplete else None,qid,row['position']))
    pq.activity(store,qid,f"{person['name'] if person else row['source_id']} — {count} قصيدة — "+('اكتمل مع أخطاء؛ نتابع التالي' if incomplete else 'اكتمل'))
    # A user may request pause/stop while this poet is finalizing/exporting.
    # Re-read desired state before marking the queue running or chaining the next poet.
    latest=store.one("SELECT desired,pause_reason FROM poet_queues WHERE id=?",(qid,))
    if latest['desired']!='running':
        state='stopped' if latest['desired']=='stopped' else 'paused'
        store.execute("UPDATE poet_queues SET status=? WHERE id=?",(state,qid))
        return
    store.execute("UPDATE poet_queues SET status='running',pause_reason=NULL,next_retry_at=NULL WHERE id=?",(qid,))
    if not options.get('auto_continue',True):
        remaining=store.one("SELECT count(*) n FROM queue_poets WHERE queue_id=? AND status='pending'",(qid,))['n']
        if remaining:store.execute("UPDATE poet_queues SET desired='paused',status='paused',pause_reason='user_pause' WHERE id=?",(qid,));pq.activity(store,qid,'بانتظار المتابعة إلى الشاعر التالي')
    elif _chain<8:
        # Do not idle until the next scheduler sweep after a poet has been fully
        # exported and finalized. Start the next pending poet immediately.
        await tick_queue(ref,0,_chain+1)
async def scheduler():
    last=time.monotonic();handled=set()
    while True:
        elapsed=time.monotonic()-last;last=time.monotonic();a=api_module();cfg=a.settings()
        registered={j['id'] for j in cfg['jobs']}
        stores={str(a.archive_store(j['root'],j['seed']).db_path):a.archive_store(j['root'],j['seed']) for j in cfg['jobs']}
        from .recovery import awaken
        # Read only runnable states, avoiding thousands of completed-job checks while idle.
        for store in stores.values():
            for run in store.rows("SELECT * FROM crawl_runs WHERE status IN ('ready','waiting')"):
                if run['id'] not in registered:continue
                parent=store.one('SELECT q.desired FROM queue_poets p JOIN poet_queues q ON q.id=p.queue_id WHERE p.job_id=?',(run['id'],))
                if parent and parent['desired']!='running':continue
                if run['status']=='waiting':
                    if parent:continue
                    if not awaken(store,run['id']):continue
                elif run['desired']!='running':continue
                try:a.start_worker(store,run['id'])
                except HTTPException as exc:
                    if exc.status_code!=409:raise
        for ref in cfg['queues']:
            try:await tick_queue(ref,elapsed)
            except asyncio.CancelledError:raise
            except HTTPException as exc:
                if exc.status_code!=409:raise
            except Exception as exc:
                store=queue_store(ref);handle_queue_tick_error(store,ref['id'],exc)
        for j in cfg['jobs']:
            if j['id'] in handled:continue
            store=a.archive_store(j['root'],j['seed']);pq.initialize(store)
            run=store.one("SELECT * FROM crawl_runs WHERE id=?",(j['id'],))
            if not run or run['scope']!='poet' or not json.loads(run['options']).get('auto_export'):handled.add(j['id']);continue
            if run['status']!='completed':continue
            if store.one('SELECT job_id FROM library_completed_jobs WHERE job_id=?',(j['id'],)):handled.add(j['id']);continue
            row={'source_id':identity(run['seed'],'poet')}
            if not completeness(store,row,run):continue
            person=store.one('SELECT id FROM people WHERE source_id=?',(row['source_id'],))
            if not person:continue
            try:
                path=await asyncio.to_thread(export_poet,store,person['id'],a.settings()['library_root'])
                store.execute('INSERT OR REPLACE INTO library_completed_jobs VALUES (?,?,?)',(j['id'],str(path),now()))
            except Exception as exc:
                store.error(j['id'],run['seed'],'library_export',exc);store.execute('INSERT OR REPLACE INTO library_completed_jobs VALUES (?,?,?)',(j['id'],'ERROR: '+str(exc),now()))
        for store in stores.values():
            for dirty in store.rows('SELECT * FROM poet_export_refresh WHERE last_error IS NULL'):
                person=store.one('SELECT source_id FROM people WHERE id=?',(dirty['person_id'],))
                if not person or known(store,person['source_id']):continue
                try:
                    await asyncio.to_thread(export_poet,store,dirty['person_id'],cfg['library_root'])
                    store.execute('DELETE FROM poet_export_refresh WHERE person_id=? AND requested_at=?',(dirty['person_id'],dirty['requested_at']))
                except Exception as exc:
                    store.execute('UPDATE poet_export_refresh SET last_error=? WHERE person_id=?',(str(exc),dirty['person_id']))
        await asyncio.sleep(5)
class QueueModel(BaseModel):
    poets:list[str]=Field(default_factory=list)
    all_poets:bool=False
    max_poets:int=Field(default=20000,ge=1,le=100000)
    max_pages:int=Field(default=10001,ge=1,le=100000)
    rate:float|None=Field(default=None,ge=.1,le=3)
    refresh:bool=False
class LibraryModel(BaseModel):person_id:int
def register(app):
    @app.post('/api/queues')
    def create_queue(value:QueueModel):
        a=api_module();cfg=a.settings()
        if not cfg['archive_root']:raise ValueError('اختر مجلد الأرشيف أولاً')
        if has_active_queue() or active_worker('poetsgate.com'):raise HTTPException(409,'أوقف المهمة الحالية مؤقتاً أولاً')
        urls=pq.urls_from_input(value.poets)
        if not value.all_poets and not urls:raise ValueError('أدخل الشعراء المطلوبين')
        qid=uuid.uuid4().hex;store=Store(cfg['archive_root'],'https://poetsgate.com/')
        options={k:cfg[k] for k in ['library_root','rate','auto_continue','auto_export','images','audio','video','documents','warc']}
        options.update({'rate':value.rate or cfg['rate'],'refresh':value.refresh,'max_pages':value.max_pages,'max_assets':1000,'max_poets':value.max_poets,'structured':True})
        from .reliability import DEFAULTS
        options.update({k:cfg[k] for k in DEFAULTS if k in cfg})
        # PoetsGate queues use conservative adaptive pacing: speed up only after a healthy streak,
        # and back off automatically on throttling, blocks, server errors, network errors or latency spikes.
        options.update({'adaptive_rate':True,'adaptive_max_rate':3.0,'adaptive_increase_every':20,
            'adaptive_increase_factor':1.35,'adaptive_latency_limit':1.5})
        options['refresh_policy']='full' if value.refresh else cfg['refresh_policy']
        catalog=qid+'-catalog' if value.all_poets else None
        if catalog:a.construct_job(a.JobModel(url='https://poetsgate.com/',profile='poetsgate',scope='single',mode='archive',
            max_pages=1,max_assets=0,rate=options['rate'],options={**options,'catalog':True}),job_id=catalog,start=False)
        pq.create(store,[] if catalog else urls,options,queue_id=qid,catalog_job=catalog)
        with a.SETTINGS_LOCK:
            data=a.settings();data['queues'].append({'id':qid,'seed':'https://poetsgate.com/','root':cfg['archive_root']});a.save_settings(data)
        return {'id':qid}
    @app.get('/api/queues')
    def queues():return [pq.snapshot(queue_store(ref),ref['id'],light=True) for ref in reversed(api_module().settings()['queues'])]
    @app.get('/api/queues/{qid}')
    def read_queue(qid:str):return pq.snapshot(queue_store(queue_ref(qid)),qid)
    @app.post('/api/queues/{qid}/{action}')
    def control_queue(qid:str,action:str):
        a=api_module();store=queue_store(queue_ref(qid))
        if action not in ('pause','stop','resume'):raise HTTPException(404)
        q=store.one('SELECT * FROM poet_queues WHERE id=?',(qid,))
        if q['status'] in ('completed','completed_with_errors'):return {'status':q['status']}
        if action=='resume':
            if active_worker('poetsgate.com'):raise HTTPException(409,'انتظر حفظ الإيقاف المؤقت للمهمة الحالية')
            if any(ref['id']!=qid and queue_store(ref).one("SELECT id FROM poet_queues WHERE id=? AND desired='running'",(ref['id'],)) for ref in a.settings()['queues']):raise HTTPException(409,'أوقف المجموعة الأخرى مؤقتاً')
            store.execute("UPDATE poet_queues SET desired='running',status='resuming',pause_reason=NULL,next_retry_at=NULL WHERE id=?",(qid,))
        else:
            state='paused' if action=='pause' else 'stopped';reason='user_pause' if action=='pause' else 'manual_stop'
            store.execute('UPDATE poet_queues SET desired=?,status=?,pause_reason=? WHERE id=?',(state,state,reason,qid))
            row=store.one("SELECT job_id FROM queue_poets WHERE queue_id=? AND status='running' ORDER BY position LIMIT 1",(qid,))
            job=row['job_id'] if row else q['catalog_job']
            if job:store.execute('UPDATE crawl_runs SET desired=?,pause_reason=? WHERE id=?',(state,reason,job))
            pq.activity(store,qid,'إيقاف مؤقت آمن' if action=='pause' else 'إيقاف آمن')
        return {'status':action}
    @app.get('/api/unfinished')
    def unfinished():
        a=api_module();cfg=a.settings();result=[];children=set()
        for ref in cfg['queues']:
            store=queue_store(ref);q=store.one('SELECT * FROM poet_queues WHERE id=?',(ref['id'],))
            children.update(r['job_id'] for r in store.rows('SELECT job_id FROM queue_poets WHERE queue_id=?',(ref['id'],)));children.add(q['catalog_job'])
            if q['status'] not in ('completed','completed_with_errors') and q['desired']!='running':result.append({'type':'queue','id':q['id'],'label':'مجموعة شعراء'})
        for j in cfg['jobs']:
            store,_=a.job_store(j['id']);run=store.one('SELECT * FROM crawl_runs WHERE id=?',(j['id'],))
            if j['id'] not in children and run['status'] in ('ready','paused','stopped','interrupted') and not json.loads(run['options']).get('scan'):
                result.append({'type':'job','id':j['id'],'label':run['seed']})
        return result
    @app.get('/api/review')
    def review(poet:str='',poem:str='',source_id:str='',reason:str=''):
        cfg=api_module().settings()
        if not cfg['archive_root']:return []
        store=Store(cfg['archive_root'],'https://poetsgate.com/')
        rows=store.rows("SELECT c.*,p.name poet_name,p.source_id poet_source_id FROM content_items c LEFT JOIN people p ON p.id=c.person_id WHERE c.parse_status IN ('needs_review','parse_failure') ORDER BY c.id");result=[]
        for row in rows:
            why='بنية الشطرين غير واضحة في المصدر' if row['parse_status']=='needs_review' else 'تعذر استخراج النص'
            if poet and poet not in (row['poet_name'] or '') and poet!=row['poet_source_id']:continue
            if poem and poem not in row['title']:continue
            if source_id and source_id not in (row['source_id'] or ''):continue
            if reason and reason not in why:continue
            result.append({'id':row['id'],'source_id':row['source_id'],'title':row['title'],'poet':row['poet_name'],'reason':why,'text':row['text'],'source_url':row['source_url'],'parse_status':row['parse_status']})
        return result
    @app.post('/api/jobs/{job}/library')
    def library(job:str,value:LibraryModel):
        a=api_module();store,_=a.job_store(job)
        return {'path':str(export_poet(store,value.person_id,a.settings()['library_root']))}
