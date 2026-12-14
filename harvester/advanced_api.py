"""Arabic reliability controls; local-only app middleware protects writes."""
import json,sqlite3
from pathlib import Path
from fastapi import HTTPException
from pydantic import BaseModel,Field
from .storage import now,dumps
from .archive_history import backup
from .maintenance import audit,offline_reprocess,link_sources
from .profiles import load_profile
from .reliability import resource_health,dry_report,DEFAULTS
class Selection(BaseModel):
    scope:str='site';item_id:int|None=None;person_id:int|None=None
class Limits(BaseModel):
    values:dict=Field(default_factory=dict)
class FailedAction(BaseModel):
    action:str;items:list[dict]=Field(default_factory=list)
class SourceLink(BaseModel):left:str;right:str;relation:str='possible_duplicate'
def module():
    from . import app
    return app
def register(app):
    @app.get('/api/jobs/{job}/health')
    def health(job:str):
        a=module();store,_=a.job_store(job);run=a.snapshot(store,job)
        return {**resource_health(store),'queued':sum(c['n'] for c in run['counts'] if c['status'] in ('pending','processing')),
            'completed':sum(c['n'] for c in run['counts'] if c['status']=='done'),'failures':sum(c['n'] for c in run['counts'] if c['status']=='failed'),
            'current_rps':run['current_rps'],'latency':run['metrics']['latency'],'http':run['http'],'bytes':run['metrics']['bytes'],
            'worker_status':run['status'],'last_success':store.one('SELECT created_at FROM fetch_events WHERE job_id=? AND status IN (200,206,304) ORDER BY id DESC LIMIT 1',(job,)),
            'checkpoint':run['checkpoint_at'],'pause_reason':run['pause_reason'],'dry_run':dry_report(store,job) if run['options'].get('dry_run') else None}
    @app.get('/api/jobs/{job}/versions')
    def versions(job:str,url:str):
        store,_=module().job_store(job);return store.rows('SELECT * FROM page_versions WHERE url=? ORDER BY id DESC',(url,))
    @app.get('/api/jobs/{job}/versions/{ident}')
    def version(job:str,ident:int):
        store,_=module().job_store(job);row=store.one('SELECT * FROM page_versions WHERE id=?',(ident,))
        if not row:raise HTTPException(404)
        from .formats import decode_html
        return {**row,'decoded_text':decode_html((store.path/row['raw_path']).read_bytes(),row['reported_mime'] or '')[0]}
    @app.post('/api/jobs/{job}/limits')
    def limits(job:str,value:Limits):
        store,_=module().job_store(job);run=store.one('SELECT * FROM crawl_runs WHERE id=?',(job,))
        if module().alive(run['worker_pid']):raise HTTPException(409,'أوقف المهمة مؤقتاً قبل تعديل حدودها')
        options=json.loads(run['options'])
        allowed=set(DEFAULTS)|{'sitemap_urls','sitemap_include','sitemap_exclude','approved_urls','allow_search','max_sitemaps','max_sitemap_mb'}
        for key,setting in value.values.items():
            if key in ('max_pages','max_assets'):
                if not isinstance(setting,int) or setting<1:raise ValueError('حد غير صالح')
                store.execute('UPDATE crawl_runs SET '+key+'=? WHERE id=?',(setting,job))
            elif key in allowed:
                if isinstance(DEFAULTS.get(key),(int,float)) and (not isinstance(setting,(int,float)) or setting<0):raise ValueError('حد غير صالح')
                options[key]=setting
            else:raise ValueError('إعداد غير معروف')
        store.execute('UPDATE crawl_runs SET options=?,consecutive_errors=0 WHERE id=?',(dumps(options),job))
        from .daily import queue_store
        for ref in module().settings()['queues']:
            other=queue_store(ref)
            if other.one('SELECT position FROM queue_poets WHERE queue_id=? AND job_id=?',(ref['id'],job)):
                q=other.one('SELECT options FROM poet_queues WHERE id=?',(ref['id'],));opts=json.loads(q['options']);opts.update(value.values)
                other.execute('UPDATE poet_queues SET options=? WHERE id=?',(dumps(opts),ref['id']))
        return {'saved':True}
    @app.post('/api/jobs/{job}/maintenance/{action}')
    def maintenance(job:str,action:str,value:Selection):
        a=module();store,_=a.job_store(job);run=store.one('SELECT * FROM crawl_runs WHERE id=?',(job,))
        if action=='backup':return {'path':str(backup(store))}
        if action=='database':
            store.checkpoint();return {'integrity':store.one('PRAGMA integrity_check')['integrity_check'],'foreign_keys':store.rows('PRAGMA foreign_key_check')}
        if a.alive(run['worker_pid']):raise HTTPException(409,'أوقف المهمة مؤقتاً لإجراء فحص ثابت للأرشيف')
        if action=='audit':return audit(store)
        if action=='reprocess':return offline_reprocess(store,load_profile(run['profile'],run['seed']),value.scope,job,value.item_id,value.person_id)
        raise HTTPException(404)
    @app.get('/api/failures')
    def failures(site:str='',ignored:bool=True):
        a=module();result=[]
        for ref in a.settings()['jobs']:
            store,_=a.job_store(ref['id'])
            if site and site not in store.path.name:continue
            for row in store.rows("SELECT * FROM urls WHERE job_id=? AND (status IN ('failed','ignored','waiting') OR (status='skipped' AND last_error IS NOT NULL))",(ref['id'],)):
                if not ignored and row['status']=='ignored':continue
                events=store.one('SELECT status,kind,created_at FROM fetch_events WHERE job_id=? AND url=? ORDER BY id DESC LIMIT 1',(ref['id'],row['url']))
                result.append({**row,'site':store.path.name,'last_event':events,'retry_history':store.rows('SELECT * FROM retry_history WHERE job_id=? AND url=? ORDER BY id DESC LIMIT 20',(ref['id'],row['url']))})
        return result
    @app.post('/api/failures/action')
    def failure_action(value:FailedAction):
        a=module();groups={}
        for item in value.items:
            store,_=a.job_store(item['job_id']);run=store.one('SELECT * FROM crawl_runs WHERE id=?',(item['job_id'],))
            if a.alive(run['worker_pid']):raise HTTPException(409,'أوقف المهمة مؤقتاً أولاً')
            url=item['url'];row=store.one('SELECT * FROM urls WHERE job_id=? AND url=?',(item['job_id'],url))
            if not row:raise ValueError('العنصر غير موجود')
            if value.action=='ignore':store.execute("UPDATE urls SET status='ignored' WHERE job_id=? AND url=?",(item['job_id'],url))
            elif value.action in ('retry','approve'):
                if value.action=='approve':
                    opts=json.loads(run['options']);opts.setdefault('approved_urls',[]).append(url)
                    store.execute('UPDATE crawl_runs SET options=? WHERE id=?',(dumps(opts),item['job_id']))
                store.execute("UPDATE urls SET status='pending',retries=0 WHERE job_id=? AND url=?",(item['job_id'],url))
                groups[item['job_id']]=store
            else:raise ValueError('إجراء غير معروف')
        for job,store in groups.items():
            store.execute("UPDATE crawl_runs SET status='ready',desired='running',consecutive_errors=0,pause_reason=NULL WHERE id=?",(job,))
        return {'changed':len(value.items),'queued_jobs':list(groups)}
    @app.post('/api/source-links')
    def links(value:SourceLink):return link_sources(module().settings()['archive_root'],value.left,value.right,value.relation)
    @app.get('/api/optional-archive')
    def optional():
        import shutil
        return {'docker_command_available':bool(shutil.which('docker')),'mode':'أرشفة عالية الدقة','automatic_run':False,
            'status':'تكامل اختياري مخطط؛ راجع docs/HIGH_FIDELITY_ARCHITECTURE.md'}