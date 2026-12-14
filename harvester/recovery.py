"""Durable retry scheduling and additive recovery migration; no archive content is rewritten."""
import json,random,sqlite3,time
from urllib.parse import urlsplit
from .storage import now,dumps
AUTO_REASONS={'network_wait','rate_limit_wait','retry_wait'}
PROTECTED={'user_pause','manual_stop','disk_safety','db_safety','site_block','internal_safety','resource_limit'}
DELAYS=(10,30,60,120,300,900,1800,3600)
FIELDS={
 'crawl_runs':{'next_retry_at':'REAL','last_error':'TEXT','last_success':'TEXT'},
 'poet_queues':{'pause_reason':'TEXT','next_retry_at':'REAL'},
 'urls':{'next_retry_at':'REAL','retry_reason':'TEXT','http_status':'INTEGER'},
 'queue_poets':{'retry_count':'INTEGER DEFAULT 0','failed_at':'TEXT'}}
def category(message):
    if message in AUTO_REASONS|PROTECTED|{'runtime_limit'}:return message
    text=message or ''
    if 'القرص' in text:return 'disk_safety'
    if 'الوقت' in text:return 'runtime_limit'
    if '403' in text or 'block' in text.lower():return 'site_block'
    if '429' in text:return 'rate_limit_wait'
    return 'resource_limit' if text else None
def migrate(store):
    with store.connect() as db:version=db.execute('PRAGMA user_version').fetchone()[0]
    if version>=3:return
    from .archive_history import backup
    backup(store,'before-schema-3')
    from .poet_queue import SCHEMA
    with store.connect() as db:
        db.execute('BEGIN IMMEDIATE')
        if db.execute('PRAGMA user_version').fetchone()[0]>=3:return
        for statement in SCHEMA.split(';'):
            if statement.strip():db.execute(statement)
        for table,fields in FIELDS.items():
            columns={r[1] for r in db.execute('PRAGMA table_info('+table+')')}
            for name,kind in fields.items():
                if name not in columns:db.execute('ALTER TABLE '+table+' ADD COLUMN '+name+' '+kind)
        db.execute('CREATE TABLE IF NOT EXISTS retry_history(id INTEGER PRIMARY KEY,job_id TEXT,url TEXT,attempt INTEGER,reason TEXT,http_status INTEGER,error TEXT,next_retry_at REAL,created_at TEXT)')
        db.execute('CREATE TABLE IF NOT EXISTS domain_blocks(domain TEXT,url TEXT,created_at REAL)')
        db.execute('CREATE INDEX IF NOT EXISTS retry_due ON urls(job_id,status,next_retry_at)')
        for row in db.execute('SELECT id,pause_reason,desired,status FROM crawl_runs').fetchall():
            reason=category(row['pause_reason'])
            if not reason and row['desired']=='stopped':reason='manual_stop'
            if not reason and row['desired']=='paused' and row['status']=='paused':reason='user_pause'
            db.execute('UPDATE crawl_runs SET pause_reason=? WHERE id=?',(reason,row['id']))
        for q in db.execute('SELECT * FROM poet_queues').fetchall():
            current=db.execute("SELECT r.pause_reason FROM queue_poets p JOIN crawl_runs r ON r.id=p.job_id WHERE p.queue_id=? AND p.status IN ('running','exporting') ORDER BY p.position LIMIT 1",(q['id'],)).fetchone()
            reason=current[0] if current else category(q['activity'])
            if q['desired']=='stopped':reason='manual_stop'
            # Legacy unexplained pauses require an explicit Continue.
            if not reason and q['desired']=='paused':reason='user_pause'
            db.execute('UPDATE poet_queues SET pause_reason=? WHERE id=?',(reason,q['id']))
        if db.execute('PRAGMA quick_check').fetchone()[0]!='ok':raise sqlite3.DatabaseError('Migration integrity failure')
        db.execute('PRAGMA user_version=3')
def delay(attempt,retry_after=0,reason='retry_wait'):
    base=DELAYS[min(max(0,attempt-1),len(DELAYS)-1)]
    if reason=='forbidden':base=max(300,base)
    if reason=='rate_limit_wait':base=max(30,base)
    return max(float(retry_after or 0),base*random.uniform(1,1.2))
def retry_after(value):
    if not value:return 0
    try:return max(0,float(value))
    except (ValueError,TypeError):
        from email.utils import parsedate_to_datetime
        try:return max(0,parsedate_to_datetime(value).timestamp()-time.time())
        except (ValueError,TypeError,OverflowError):return 30
def block_check(store,job,url):
    domain=urlsplit(url).netloc;stamp=time.time()
    with store.connect() as db:
        db.execute('DELETE FROM domain_blocks WHERE created_at<?',(stamp-3600,))
        db.execute('INSERT INTO domain_blocks VALUES (?,?,?)',(domain,url,stamp))
        count=db.execute('SELECT count(DISTINCT url) FROM domain_blocks WHERE domain=?',(domain,)).fetchone()[0]
        robots=db.execute("SELECT count(*) FROM domain_blocks WHERE domain=? AND url=?",(domain,url)).fetchone()[0] if urlsplit(url).path=='/robots.txt' else 0
        if count>=3 or robots>=2:
            db.execute("UPDATE domain_limits SET cooldown_until=max(cooldown_until,?) WHERE domain=?",(stamp+3600,domain))
            db.execute("UPDATE crawl_runs SET desired='paused',pause_reason='site_block',next_retry_at=?,activity=? WHERE id=?",(stamp+3600,'متوقف للحماية — رفض متكرر عبر روابط الموقع',job))
    return count>=3 or robots>=2
def schedule(store,job,url,exc,options=None):
    """Network/429 wait indefinitely; finite HTTP page retries do not stop other pages."""
    options=options or {};status=getattr(exc,'status',0);after=getattr(exc,'retry_after',0)
    reason='network_wait' if not status else 'rate_limit_wait' if status==429 else 'forbidden' if status==403 else 'retry_wait'
    row=store.one('SELECT retries,last_attempt FROM urls WHERE job_id=? AND url=?',(job,url))
    attempt=row['retries']+1
    online=bool(not status and row['last_attempt'] and store.one("SELECT id FROM fetch_events WHERE job_id=? AND created_at>=? AND status IN (200,206,304,404,410) LIMIT 1",(job,row['last_attempt'])))
    terminal=(online and attempt>=int(options.get('item_retry_limit',10))) or (status==403 and attempt>=2) or (reason=='retry_wait' and attempt>=int(options.get('item_retry_limit',10)))
    wake=time.time()+delay(attempt,after,reason)
    with store.connect() as db:
        db.execute('UPDATE urls SET status=?,retries=?,last_error=?,retry_reason=?,next_retry_at=?,http_status=? WHERE job_id=? AND url=?',
            ('failed' if terminal else 'waiting',attempt,str(exc),reason,None if terminal else wake,status,job,url))
        db.execute('INSERT INTO retry_history(job_id,url,attempt,reason,http_status,error,next_retry_at,created_at) VALUES (?,?,?,?,?,?,?,?)',(job,url,attempt,reason,status,str(exc),None if terminal else wake,now()))
        db.execute('UPDATE crawl_runs SET last_error=? WHERE id=?',(str(exc),job))
        if not terminal and reason in ('network_wait','rate_limit_wait'):
            db.execute("UPDATE crawl_runs SET desired='waiting',pause_reason=?,next_retry_at=?,activity=? WHERE id=?",(reason,wake,'بانتظار عودة الاتصال' if reason=='network_wait' else 'بانتظار انتهاء مهلة الموقع',job))
    return reason,terminal,wake
def finish_wait(store,job):
    row=store.one("SELECT min(next_retry_at) wake FROM urls WHERE job_id=? AND status='waiting'",(job,))
    if row['wake'] is not None:
        store.execute("UPDATE crawl_runs SET desired='waiting',pause_reason='retry_wait',next_retry_at=? WHERE id=? AND desired='running'",(row['wake'],job))
def awaken(store,job):
    run=store.one('SELECT * FROM crawl_runs WHERE id=?',(job,))
    if run['pause_reason'] not in AUTO_REASONS or (run['next_retry_at'] or 0)>time.time():return False
    with store.connect() as db:
        db.execute("UPDATE urls SET status='pending' WHERE job_id=? AND status='waiting' AND next_retry_at<=?",(job,time.time()))
        db.execute("UPDATE crawl_runs SET status='ready',desired='running' WHERE id=?",(job,))
    return True
def can_resume(reason):return reason is None or reason in AUTO_REASONS
def info(store,job):
    run=store.one('SELECT * FROM crawl_runs WHERE id=?',(job,)) or {}
    retry=store.one('SELECT * FROM retry_history WHERE job_id=? ORDER BY id DESC LIMIT 1',(job,)) or {}
    success=store.one('SELECT created_at FROM fetch_events WHERE job_id=? AND status IN (200,206,304) ORDER BY id DESC LIMIT 1',(job,)) or {}
    return {'pause_reason':run.get('pause_reason'),'next_retry_at':run.get('next_retry_at'),'attempts':retry.get('attempt',0),'last_error':run.get('last_error'),'last_success':run.get('last_success') or success.get('created_at')}
def patch_queue(store,qid):
    """Explicitly authorized upgrade of one existing queue, preserving every poet/URL row."""
    from .archive_history import backup
    path=backup(store,'before-unlimited-queue')
    with store.connect() as db:
        q=db.execute('SELECT * FROM poet_queues WHERE id=?',(qid,)).fetchone()
        if not q:raise ValueError('Queue missing')
        options=json.loads(q['options']);options['max_runtime_minutes']=0
        db.execute('UPDATE poet_queues SET options=? WHERE id=?',(dumps(options),qid))
        for row in db.execute("SELECT r.id,r.options FROM crawl_runs r JOIN queue_poets p ON p.job_id=r.id WHERE p.queue_id=? AND p.status IN ('running','exporting')",(qid,)).fetchall():
            opt=json.loads(row['options']);opt['max_runtime_minutes']=0
            db.execute('UPDATE crawl_runs SET options=? WHERE id=?',(dumps(opt),row['id']))
        if db.execute('PRAGMA integrity_check').fetchone()[0]!='ok':raise sqlite3.DatabaseError('Queue migration integrity failure')
    return path
