"""Loopback-only user interface and process supervisor."""
import asyncio,json,os,subprocess,sys,time,uuid,webbrowser,threading
from contextlib import asynccontextmanager
from pathlib import Path
from functools import lru_cache
from urllib.parse import urlsplit
from fastapi import FastAPI,Request,HTTPException
from fastapi.responses import FileResponse,JSONResponse
from starlette.middleware.trustedhost import TrustedHostMiddleware
from pydantic import BaseModel,Field
from .storage import Store,atomic,dumps,normalize,now
from .profiles import load_profile,canonical,identity
from .exports import export
if __name__=='__main__':sys.modules['harvester.app']=sys.modules[__name__]
BASE=Path(__file__).resolve().parent.parent
RUNTIME=BASE/'runtime';RUNTIME.mkdir(exist_ok=True)
SETTINGS=RUNTIME/'settings.json'
SETTINGS_LOCK=threading.RLock()
processes={}
log_handles={}
def settings():
    from .library import default_library
    defaults={'archive_root':None,'jobs':[],'queues':[],'library_root':str(default_library()),
        'rate':.5,'auto_continue':True,'auto_resume':False,'images':True,'audio':False,'video':False,
        'documents':True,'warc':False,'auto_export':True}
    from .reliability import DEFAULTS
    defaults.update(DEFAULTS)
    with SETTINGS_LOCK:
        return {**defaults,**(json.loads(SETTINGS.read_text('utf-8')) if SETTINGS.exists() else {})}
def save_settings(data):
    content=dumps(data)
    with SETTINGS_LOCK:
        try:
            atomic(SETTINGS,content)
        except PermissionError:
            # Some Windows security tools can keep settings.json open without
            # FILE_SHARE_DELETE, which blocks os.replace even though normal writes work.
            # Keep archive writes atomic; only settings.json gets this guarded fallback.
            if os.name!='nt':raise
            encoded=content.encode('utf-8')
            if SETTINGS.exists():
                backup=RUNTIME/'settings.last-good.json'
                with backup.open('wb') as f:
                    f.write(SETTINGS.read_bytes());f.flush();os.fsync(f.fileno())
            with SETTINGS.open('wb') as f:
                f.write(encoded);f.flush();os.fsync(f.fileno())
def register_job(job,seed,root):
    with SETTINGS_LOCK:
        data=settings()
        if not any(j['id']==job for j in data['jobs']):data['jobs'].append({'id':job,'seed':seed,'root':root})
        save_settings(data)
@lru_cache(maxsize=64)
def _archive_store(root,origin):return Store(root,origin)
def archive_store(root,url):
    p=urlsplit(url);return _archive_store(root,p.scheme+'://'+p.netloc+'/')
def job_store(job):
    row=next((j for j in settings()['jobs'] if j['id']==job),None)
    if not row:raise HTTPException(404,'المهمة غير موجودة')
    return archive_store(row['root'],row['seed']),row
def alive(pid):
    if not pid:return False
    import psutil
    try:
        p=psutil.Process(pid)
        return p.is_running() and 'harvester.worker' in ' '.join(p.cmdline())
    except (psutil.NoSuchProcess,psutil.AccessDenied):return False

@asynccontextmanager
async def lifespan(app):
    # All PoetsGate child jobs share one archive DB. Scan each unique archive once
    # instead of re-initializing the same Store once per historical job.
    cfg=settings()
    registered={j['id'] for j in cfg['jobs']}
    stores={str(archive_store(j['root'],j['seed']).db_path):archive_store(j['root'],j['seed']) for j in cfg['jobs']}
    for store in stores.values():
        for run in store.rows("SELECT id,worker_pid FROM crawl_runs WHERE status='running'"):
            if run['id'] in registered and not alive(run['worker_pid']):
                store.execute("UPDATE crawl_runs SET status='interrupted',desired='paused',worker_pid=NULL WHERE id=?",(run['id'],))
                store.execute("UPDATE urls SET status='pending' WHERE job_id=? AND status='processing'",(run['id'],))
    from .daily import recover,scheduler
    await recover()
    task=asyncio.create_task(scheduler())
    yield
    task.cancel()
    try:await task
    except asyncio.CancelledError:pass
    from .daily import pause_all_queues
    pause_all_queues()
    for job in list(processes):
        store,_=job_store(job)
        store.execute("UPDATE crawl_runs SET desired='paused' WHERE id=?",(job,))
    deadline=time.monotonic()+45
    while any(p.poll() is None for p in processes.values()) and time.monotonic()<deadline:
        await asyncio.sleep(.2)

app=FastAPI(title='Dahar Harvester',lifespan=lifespan)
app.add_middleware(TrustedHostMiddleware,allowed_hosts=['127.0.0.1','localhost','testserver'])
@app.middleware('http')
async def local_guard(request:Request,call_next):
    if request.method not in ('GET','HEAD','OPTIONS'):
        if request.headers.get('x-dahar-local')!='1':return JSONResponse({'detail':'استخدم واجهة الأداة المحلية لتنفيذ الطلب'},403)
        origin=request.headers.get('origin')
        if origin and origin not in ('http://127.0.0.1:8766','http://localhost:8766'):
            return JSONResponse({'detail':'مصدر الطلب غير مسموح'},403)
    try:return await call_next(request)
    except ValueError as exc:return JSONResponse({'detail':str(exc)},400)

@app.get('/api/health')
def health():return {'application':'Dahar Harvester','version':'0.3.5'}
@app.get('/')
def ui():return FileResponse(BASE/'ui/index.html')
@app.get('/api/settings')
def config():
    value=settings()
    return {k:v for k,v in value.items() if k not in ('jobs','queues')} | {
        'suggested_root':str(Path.home()/'DaharArchiveOSS'),'profiles':['auto']+[p.stem for p in (BASE/'profiles').glob('*.yaml')]}
class RootModel(BaseModel):
    path:str|None=None
    library_root:str|None=None
    rate:float|None=Field(default=None,ge=.1,le=3)
    auto_continue:bool|None=None
    auto_resume:bool|None=None
    images:bool|None=None
    audio:bool|None=None
    video:bool|None=None
    documents:bool|None=None
    warc:bool|None=None
    auto_export:bool|None=None
    min_free_gb:float|None=Field(default=None,ge=0)
    max_download_mb:float|None=Field(default=None,ge=0)
    max_runtime_minutes:float|None=Field(default=None,ge=0)
    max_queue_size:int|None=Field(default=None,ge=1)
    max_consecutive_errors:int|None=Field(default=None,ge=1)
    max_total_failures:int|None=Field(default=None,ge=1)
    max_file_mb:float|None=Field(default=None,ge=0)
    max_audio_mb:float|None=Field(default=None,ge=0)
    max_video_mb:float|None=Field(default=None,ge=0)
    max_concurrency:int|None=Field(default=None,ge=1,le=8)
    large_file_policy:str|None=None
    refresh_policy:str|None=None
    sitemaps:bool|None=None
    priorities:list[str]|None=None
@app.post('/api/settings')
def configure(value:RootModel):
    with SETTINGS_LOCK:
        data=settings()
        if value.path is not None and value.path!=data['archive_root']:
            from .daily import has_active_queue
            if has_active_queue() or any(alive((job_store(j['id'])[0].one('SELECT worker_pid FROM crawl_runs WHERE id=?',(j['id'],)) or {}).get('worker_pid')) for j in data['jobs']):
                raise HTTPException(409,'أوقف المهمة مؤقتاً قبل تغيير مجلد الأرشيف')
            data['archive_root']=validated_folder(value.path,local=True)
        if value.library_root is not None:data['library_root']=validated_folder(value.library_root)
        if value.large_file_policy not in (None,'skip','approved','unlimited'):raise ValueError('سياسة ملف غير معروفة')
        if value.refresh_policy not in (None,'new','changed','full'):raise ValueError('سياسة تحديث غير معروفة')
        data.update(value.model_dump(exclude_none=True,exclude={'path','library_root'}))
        save_settings(data)
    return config()
def validated_folder(value,local=False):
    path=Path(value).expanduser()
    if not path.is_absolute():raise ValueError('اختر مسار مجلد كامل')
    if local and os.name=='nt' and str(path).startswith('\\\\'):raise ValueError('اختر مجلداً على قرص محلي لحفظ SQLite')
    path.mkdir(parents=True,exist_ok=True)
    import tempfile
    with tempfile.NamedTemporaryFile(dir=path, prefix='.dahar-write-check-', delete=True) as probe:
        probe.write(b'ok');probe.flush()
    return str(path)
@app.post('/api/choose-folder')
def choose_folder():
    code="import tkinter as t;from tkinter import filedialog;r=t.Tk();r.withdraw();r.attributes('-topmost',True);p=filedialog.askdirectory(title='اختر مجلد الأرشيف');r.destroy();print(p)"
    result=subprocess.run([sys.executable,'-X','utf8','-c',code],capture_output=True,text=True,encoding='utf-8',timeout=180)
    if result.returncode:raise ValueError('تعذر فتح اختيار المجلد؛ أدخل المسار مباشرة')
    return {'path':result.stdout.strip()}

class JobModel(BaseModel):
    url:str
    profile:str='auto'
    mode:str='both'
    scope:str='domain'
    max_pages:int=Field(default=60,ge=1,le=100000)
    max_assets:int=Field(default=100,ge=0,le=100000)
    rate:float=Field(default=.5,ge=.1,le=3)
    options:dict=Field(default_factory=lambda:{'images':True,'documents':True,'structured':True})
def start_worker(store,job):
    run=store.one('SELECT * FROM crawl_runs WHERE id=?',(job,))
    from .poet_workflow import known,source_id,exclude_job
    if run['profile']=='poetsgate' and known(store,source_id(run['seed'])):
        exclude_job(store,job);return None
    if alive(run['worker_pid']):raise HTTPException(409,'المهمة تعمل الآن')
    from .daily import active_worker
    from .reliability import resource_health
    # Count only actually running workers, with one query per unique archive DB.
    # The old path re-read settings and queried SQLite once for every historical job,
    # making each poet transition slower as the queue grew.
    cfg=settings()
    stores={str(archive_store(j['root'],j['seed']).db_path):archive_store(j['root'],j['seed']) for j in cfg['jobs']}
    active_pids=set()
    for candidate_store in stores.values():
        for candidate in candidate_store.rows("SELECT worker_pid FROM crawl_runs WHERE status='running' AND worker_pid IS NOT NULL"):
            pid=candidate['worker_pid']
            if pid and alive(pid):active_pids.add(pid)
    health=resource_health(store);slots=1 if health['cpu']>85 or health['ram_percent']>85 else 2
    if len(active_pids)>=slots:raise HTTPException(409,'بانتظار موارد الجهاز؛ المهمة محفوظة')
    if active_worker(store.path.name):raise HTTPException(409,'أوقف المهمة الجارية مؤقتاً أولاً')
    # Rehydrate budget-deferred frontier after the user raises limits.
    for row in store.rows('SELECT * FROM frontier_rejections WHERE job_id=? AND deferred=1',(job,)):
        media=store.one('SELECT type FROM media WHERE source_url=?',(row['url'],))
        kind='asset' if media and media['type']!='embed' else 'page'
        if store.enqueue(job,row['url'],kind):store.execute('DELETE FROM frontier_rejections WHERE id=?',(row['id'],))
    store.execute("UPDATE crawl_runs SET desired='running',status='running',pause_reason=NULL,next_retry_at=NULL WHERE id=?",(job,))
    log=(store.path/'jobs'/job/'worker.log');log.parent.mkdir(parents=True,exist_ok=True)
    handle=log.open('ab');log_handles[job]=handle
    env=dict(os.environ);env['PYTHONUTF8']='1';env['DAHAR_SUPERVISOR_PID']=str(os.getpid())
    p=subprocess.Popen([sys.executable,'-X','utf8','-m','harvester.worker',str(store.path.parent),run['seed'],job],
        cwd=BASE,env=env,stdout=handle,stderr=subprocess.STDOUT,
        creationflags=subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0)
    processes[job]=p
    store.log(f'Application started worker {p.pid} for job {job}',target='app')
    store.execute('UPDATE crawl_runs SET worker_pid=? WHERE id=?',(p.pid,job))
    return p.pid

@app.post('/api/jobs')
def create_job(value:JobModel):
    from .daily import has_active_queue
    if 'poetsgate.com' in value.url and has_active_queue():raise HTTPException(409,'أوقف مجموعة الشعراء مؤقتاً أولاً')
    return construct_job(value)
def construct_job(value:JobModel,job_id=None,start=True,root=None):
    root=root or settings()['archive_root']
    if not root:raise ValueError('اختر مجلد الأرشيف أولاً')
    from .reliability import DEFAULTS
    cfg=settings();value.options={**DEFAULTS,**{k:cfg[k] for k in DEFAULTS if k in cfg},**value.options}
    if (value.options.get('dry_run') or value.options.get('scan')) and not value.options['max_runtime_minutes']:value.options['max_runtime_minutes']=15
    if value.options.get('dry_run'):
        value.max_pages=min(100,value.max_pages);value.max_assets=0;value.options['auto_export']=False
    url=normalize(value.url);profile=load_profile(value.profile,url)
    if profile.name=='poetsgate':url=canonical(url);value.options['sitemaps']=False
    if value.options.get('scan'):value.scope='domain'
    if value.mode not in ('archive','extract','both'):raise ValueError('وضع تشغيل غير معروف')
    if value.scope not in ('domain','poet','single'):raise ValueError('نطاق تحميل غير معروف')
    if value.scope=='poet' and not identity(url,'poet'):raise ValueError('أدخل رابط صفحة الشاعر لهذا النطاق')
    if profile.name=='poetsgate' and value.scope=='domain' and not value.options.get('scan'):
        raise ValueError('لتحميل الموقع كله استخدم تحميل جميع الشعراء؛ هنا اختر شاعراً واحداً أو صفحة واحدة')
    if value.options.get('scan'):value.max_pages=1;value.max_assets=0
    store=Store(root,url);job=job_id or uuid.uuid4().hex
    if store.one('SELECT id FROM crawl_runs WHERE id=?',(job,)):
        register_job(job,url,root);return {'id':job}
    store.execute("""INSERT INTO crawl_runs(id,seed,profile,mode,options,status,desired,created_at,updated_at,rate,max_pages,max_assets,scope)
        VALUES (?,?,?,?,?,'ready','paused',?,?,?,?,?,?)""",
        (job,url,profile.name,value.mode,dumps(value.options),now(),now(),value.rate,value.max_pages,value.max_assets,value.scope))
    store.enqueue(job,url)
    register_job(job,url,root)
    if start:
        try:start_worker(store,job)
        except HTTPException as exc:
            if exc.status_code!=409:raise
            store.execute("UPDATE crawl_runs SET status='ready',desired='running',activity=? WHERE id=?",(str(exc.detail),job))
    return {'id':job}
@app.post('/api/jobs/{job}/pause')
def pause(job:str):
    store,_=job_store(job);store.execute("UPDATE crawl_runs SET desired='paused',pause_reason='user_pause',activity='Pausing safely after current operation' WHERE id=?",(job,))
    return {'status':'pausing'}
@app.post('/api/jobs/{job}/stop')
def stop(job:str):
    store,_=job_store(job);store.execute("UPDATE crawl_runs SET desired='stopped',pause_reason='manual_stop' WHERE id=?",(job,));return {'status':'stopping'}
@app.post('/api/jobs/{job}/resume')
def resume(job:str):
    store,_=job_store(job)
    return {'pid':start_worker(store,job)}
@app.post('/api/jobs/{job}/retry')
def retry(job:str):
    store,_=job_store(job)
    run=store.one('SELECT * FROM crawl_runs WHERE id=?',(job,))
    if alive(run['worker_pid']):raise HTTPException(409,'أوقف المهمة مؤقتاً أولاً')
    store.execute("UPDATE urls SET status='pending',retries=0 WHERE job_id=? AND status='failed'",(job,))
    return {'pid':start_worker(store,job)}
def snapshot(store,job):
    run=store.one('SELECT * FROM crawl_runs WHERE id=?',(job,))
    if run['status']=='running' and run['worker_pid'] and not alive(run['worker_pid']):
        store.execute("UPDATE crawl_runs SET status='interrupted',desired='paused',worker_pid=NULL WHERE id=?",(job,))
        run=store.one('SELECT * FROM crawl_runs WHERE id=?',(job,))
    counts=store.rows('SELECT kind,status,count(*) n FROM urls WHERE job_id=? GROUP BY kind,status',(job,))
    events=store.rows('SELECT status,kind,count(*) n FROM fetch_events WHERE job_id=? GROUP BY status,kind',(job,))
    summary=store.one('SELECT count(*) requests,avg(latency) latency,sum(bytes) bytes FROM fetch_events WHERE job_id=?',(job,))
    # Compatibility backfill for development archives predating the inventory table.
    if not store.one('SELECT count(*) n FROM url_inventory WHERE job_id=?',(job,))['n']:
        with store.connect() as db:
            for path in (store.path/'jobs'/job).glob('discovered-*.json'):
                db.executemany('INSERT OR IGNORE INTO url_inventory VALUES (?,?,?)',
                    [(job,url,'preserved inventory') for url in json.loads(path.read_text('utf-8'))])
    inventory_count=store.one('SELECT count(*) n FROM url_inventory WHERE job_id=?',(job,))['n']
    discovered=[r['url'] for r in store.rows('SELECT url FROM url_inventory WHERE job_id=? ORDER BY rowid LIMIT 5000',(job,))]
    from datetime import datetime,timezone,timedelta
    cutoff=(datetime.now(timezone.utc)-timedelta(seconds=15)).isoformat()
    current_rps=store.one('SELECT count(*) n FROM fetch_events WHERE job_id=? AND created_at>=?',(job,cutoff))['n']/15
    values=sorted(r['latency'] for r in store.rows('SELECT latency FROM fetch_events WHERE job_id=? ORDER BY id DESC LIMIT 1000',(job,)))
    summary['p50_latency']=values[len(values)//2] if values else None
    summary['p95_latency']=values[min(len(values)-1,int(len(values)*.95))] if values else None
    live_elapsed=run['elapsed']
    if run['status']=='running' and run['worker_pid']:
        import psutil
        try:live_elapsed+=max(0,time.time()-psutil.Process(run['worker_pid']).create_time())
        except (psutil.NoSuchProcess,psutil.AccessDenied):pass
    from .recovery import info
    return {**run,'recovery':info(store,job),'live_elapsed':live_elapsed,'options':json.loads(run['options']),'counts':counts,'http':events,'metrics':summary,
        'discovered_urls':discovered,'discovered_count':inventory_count,'current_rps':current_rps,
        'errors':store.rows('SELECT * FROM errors WHERE job_id=? ORDER BY id DESC LIMIT 12',(job,)),
        'people':store.rows('SELECT id,name,source_id FROM people'),
        'inventory':store.rows('SELECT c.id,c.title,c.type,c.parse_status,c.source_url,p.source_status,p.change_status FROM content_items c LEFT JOIN pages p ON p.id=c.page_id ORDER BY c.id DESC LIMIT 100'),
        'media_count':store.one('SELECT count(*) n FROM media')['n']}
@app.get('/api/jobs')
def jobs():
    # The dashboard only needs lightweight metadata for the job selector.
    # Building a full snapshot for every historical job repeated expensive
    # archive-wide queries and duplicated large people/inventory payloads.
    cfg=settings()
    refs=list(reversed(cfg['jobs']))
    grouped={}
    for ref in cfg['jobs']:
        store=archive_store(ref['root'],ref['seed'])
        key=str(store.db_path)
        if key not in grouped:grouped[key]=[store,set()]
        grouped[key][1].add(ref['id'])
    by_id={}
    for store,idents in grouped.values():
        for run in store.rows("SELECT id,seed,profile,status,desired,created_at,updated_at,rate,scope,activity,pause_reason FROM crawl_runs"):
            if run['id'] in idents:by_id[run['id']]=run
    return [by_id.get(ref['id'],{'id':ref['id'],'seed':ref['seed'],'profile':'','status':'missing','desired':'paused','created_at':'','updated_at':'','rate':0,'scope':'','activity':'','pause_reason':None}) for ref in refs]
@app.get('/api/jobs/{job}')
def read_job(job:str):
    store,_=job_store(job);return snapshot(store,job)
class ExportModel(BaseModel):format:str='zip';person_id:int|None=None
@app.post('/api/jobs/{job}/export')
def do_export(job:str,value:ExportModel):
    store,_=job_store(job);path=export(store,value.format,value.person_id)
    ident=store.one('SELECT id FROM exports WHERE path=? ORDER BY id DESC',(str(path),))['id']
    return {'path':str(path),'download_url':f'/api/jobs/{job}/exports/{ident}'}
@app.get('/api/jobs/{job}/exports/{ident}')
def download(job:str,ident:int):
    store,_=job_store(job);row=store.one('SELECT * FROM exports WHERE id=?',(ident,))
    if not row:raise HTTPException(404)
    return FileResponse(row['path'],filename=Path(row['path']).name)
@app.get('/api/jobs/{job}/items/{ident}')
def read_item(job:str,ident:int):
    store,_=job_store(job);row=store.one('SELECT * FROM content_items WHERE id=?',(ident,))
    if not row:raise HTTPException(404)
    return {**row,'metadata':json.loads(row['metadata'])}
@app.post('/api/jobs/{job}/reextract')
def reextract(job:str):
    store,_=job_store(job);run=store.one('SELECT * FROM crawl_runs WHERE id=?',(job,))
    if alive(run['worker_pid']):raise HTTPException(409,'أوقف المهمة مؤقتاً قبل إعادة الاستخراج')
    from .maintenance import offline_reprocess
    return offline_reprocess(store,load_profile(run['profile'],run['seed']))
from .daily import register
register(app)
from .advanced_api import register as register_advanced
register_advanced(app)

if __name__=='__main__':
    import uvicorn
    if '--no-browser' not in sys.argv:
        import threading
        threading.Timer(2,lambda:webbrowser.open('http://127.0.0.1:8766')).start()
    uvicorn.run(app,host='127.0.0.1',port=8766,log_level='info',access_log=False)