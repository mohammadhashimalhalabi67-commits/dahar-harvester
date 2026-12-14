"""Hard budgets, durable domain cooldown and conservative crawl frontier rules."""
import json,re,shutil,time
from urllib.parse import urlsplit,parse_qsl
import psutil
from .storage import now,normalize
DEFAULTS={'max_download_mb':1024,'max_runtime_minutes':0,'max_queue_size':5000,
    'max_consecutive_errors':5,'max_total_failures':20,'min_free_gb':20,'db_integrity_interval_seconds':21600,
    'max_file_mb':100,'max_audio_mb':100,'max_video_mb':500,'large_file_policy':'skip',
    'max_concurrency':1,'query_variants':100,'date_variants':60,
    'adaptive_rate':False,'adaptive_max_rate':1.5,'adaptive_increase_every':20,
    'adaptive_increase_factor':1.35,'adaptive_latency_limit':1.5,
    'refresh_policy':'new','sitemaps':False,'priorities':['page','metadata','documents','images','audio','video']}
class SafetyPause(Exception):pass
def pause(store,job,reason):
    store.execute("UPDATE crawl_runs SET desired='paused',pause_reason=?,activity=?,checkpoint_at=? WHERE id=?",(__import__('harvester.recovery',fromlist=['category']).category(reason),reason,now(),job))
    raise SafetyPause(reason)
class Budget:
    def __init__(self,store,run,options):
        self.store=store;self.job=run['id'];self.options={**DEFAULTS,**options};self.started=time.monotonic();self.elapsed=run['elapsed'];self.last_disk=0;self.last_db=time.monotonic();self.current_bytes=0
    def check(self,extra=0):
        o=self.options;row=self.store.one('SELECT desired FROM crawl_runs WHERE id=?',(self.job,))
        if row['desired']!='running':raise SafetyPause()
        if time.monotonic()-self.last_disk>=1:
            self.last_disk=time.monotonic()
            if shutil.disk_usage(self.store.path).free<o['min_free_gb']*1024**3:pause(self.store,self.job,'تم إيقاف المهمة لحماية مساحة القرص.')
        if o['max_runtime_minutes'] and self.elapsed+time.monotonic()-self.started>=o['max_runtime_minutes']*60:pause(self.store,self.job,'بلغت المهمة حد الوقت؛ ارفع الحد ثم تابع.')
        downloaded=self.store.one('SELECT coalesce(sum(bytes),0) n FROM fetch_events WHERE job_id=?',(self.job,))['n']
        if o['max_download_mb'] and downloaded+self.current_bytes+extra>o['max_download_mb']*1024**2:pause(self.store,self.job,'بلغت المهمة حد حجم التحميل؛ ارفع الحد ثم تابع.')
        # Full SQLite quick_check becomes expensive as the archive grows; do it periodically,
        # not once per minute and not immediately at the start of every poet job.
        if time.monotonic()-self.last_db>=self.options.get('db_integrity_interval_seconds',21600):
            self.last_db=time.monotonic()
            if self.store.one('PRAGMA quick_check')['quick_check']!='ok':pause(self.store,self.job,'db_safety')
    def frontier(self,url):
        count=self.store.one('SELECT count(*) n FROM urls WHERE job_id=?',(self.job,))['n']
        if count>=self.options['max_queue_size']:
            reject(self.store,self.job,url,'بلغت المهمة الحد الأقصى لقائمة الانتظار',True);return False
        return True
def reject(store,job,url,reason,deferred=False):
    store.execute('INSERT OR IGNORE INTO frontier_rejections(job_id,url,reason,created_at,deferred) VALUES (?,?,?,?,?)',(job,url,reason,now(),int(deferred)))
def trap_reason(store,job,url,options):
    p=urlsplit(url);pairs=parse_qsl(p.query,keep_blank_values=True);keys={k.lower() for k,v in pairs}
    if re.search(r'/(logout|logoff|delete|remove|action)([/.?]|$)',p.path,re.I) or any(k.lower() in ('action','do','cmd') and v.lower() in ('delete','logout','remove','unsubscribe') for k,v in pairs):return 'رابط إجراء أو حذف أو خروج'
    if keys & {'phpsessid','jsessionid','sessionid','session_id'}:return 'رابط جلسة متغير'
    if not options.get('allow_search',False) and (re.search(r'/(search|results)([/.]|$)',p.path,re.I) or 'search' in keys):return 'قائمة بحث مولدة'
    root=p.scheme+'://'+p.netloc+p.path
    variants=store.one("SELECT count(*) n FROM url_inventory WHERE job_id=? AND (url=? OR url LIKE ?)",(job,root,root+'?%'))['n']
    if pairs and not keys.intersection({'id','pm','pt','article_id','post_id','poem_id','content_id','slug'}) and variants>=options.get('query_variants',100):return 'تجاوز حد تنويعات معاملات الرابط'
    if re.search(r'/(calendar|archive)(/|[.])',p.path,re.I) and (keys & {'day','month','year','date'} or re.search(r'/\d{4}/\d{1,2}',p.path)):
        count=store.one("SELECT count(*) n FROM frontier_rejections WHERE job_id=? AND reason='تاريخ تم قبوله'",(job,))['n']
        if count>=options.get('date_variants',60):return 'تجاوز حد الأرشيف الزمني أو التقويم'
        reject(store,job,url,'تاريخ تم قبوله')
    return None
def domain_row(store,domain,rate):
    store.execute('INSERT OR IGNORE INTO domain_limits(domain,rate) VALUES (?,?)',(domain,rate))
    return store.one('SELECT * FROM domain_limits WHERE domain=?',(domain,))
def resource_health(store):
    return {'cpu':psutil.cpu_percent(),'ram_percent':psutil.virtual_memory().percent,
        'free_disk_bytes':shutil.disk_usage(store.path).free}
def dry_report(store,job):
    run=store.one('SELECT * FROM crawl_runs WHERE id=?',(job,))
    events=store.rows('SELECT status,count(*) n FROM fetch_events WHERE job_id=? GROUP BY status',(job,))
    metrics=store.one('SELECT count(*) requests,avg(latency) average_latency,sum(bytes) bytes FROM fetch_events WHERE job_id=?',(job,))
    return {'sample_pages':store.one("SELECT count(*) n FROM urls WHERE job_id=? AND kind='page' AND status='done'",(job,))['n'],
        'discovered':store.one('SELECT count(*) n FROM url_inventory WHERE job_id=?',(job,))['n'],
        'url_types':store.rows('SELECT kind,count(*) n FROM urls WHERE job_id=? GROUP BY kind',(job,)),
        'duplicates':run['duplicates_prevented'],'crawl_traps':store.rows('SELECT reason,count(*) n FROM frontier_rejections WHERE job_id=? AND deferred=0 GROUP BY reason',(job,)),
        'responses':events,'metrics':metrics,'media':store.one('SELECT count(*) n FROM media')['n'],
        'parser':store.rows('SELECT parse_status,count(*) n FROM content_items WHERE page_id IN (SELECT id FROM pages WHERE url IN (SELECT url FROM urls WHERE job_id=?)) GROUP BY parse_status',(job,)),
        'estimated_scope':'تقدير من العينة؛ لا يثبت الحجم الكلي للموقع'}