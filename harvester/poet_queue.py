"""Durable sequential queue state. Network work remains in existing workers."""
import json,uuid,time
from .storage import dumps,now
from .profiles import canonical,identity
from .poet_workflow import known

SCHEMA="""
CREATE TABLE IF NOT EXISTS poet_queues(
 id TEXT PRIMARY KEY,status TEXT,desired TEXT,options TEXT,created_at TEXT,updated_at TEXT,
 elapsed REAL DEFAULT 0,activity TEXT DEFAULT '',catalog_job TEXT);
CREATE TABLE IF NOT EXISTS queue_poets(
 queue_id TEXT,position INTEGER,source_id TEXT,url TEXT,status TEXT DEFAULT 'pending',
 job_id TEXT,person_id INTEGER,name TEXT,error TEXT,export_path TEXT,
 PRIMARY KEY(queue_id,position),UNIQUE(queue_id,source_id));
CREATE TABLE IF NOT EXISTS queue_activity(
 id INTEGER PRIMARY KEY,queue_id TEXT,message TEXT,created_at TEXT);
CREATE TABLE IF NOT EXISTS library_completed_jobs(job_id TEXT PRIMARY KEY,path TEXT,created_at TEXT);
"""
def initialize(store):
    with store.connect() as db:db.executescript(SCHEMA)

def urls_from_input(values):
    result=[]
    for value in values:
        value=value.strip()
        if not value:continue
        if value.isdigit():value='https://poetsgate.com/poet.php?pt='+value
        from urllib.parse import urlsplit
        if urlsplit(value).hostname!='poetsgate.com':raise ValueError('أدخل رابط شاعر من بوابة الشعراء أو رقم الشاعر')
        value=canonical(value)
        if not identity(value,'poet'):raise ValueError('أدخل رابط شاعر من بوابة الشعراء أو رقم الشاعر')
        if value not in result:result.append(value)
    return result

def create(store,urls,options,queue_id=None,catalog_job=None):
    initialize(store);qid=queue_id or uuid.uuid4().hex
    with store.connect() as db:
        db.execute("INSERT INTO poet_queues(id,status,desired,options,created_at,updated_at,catalog_job) VALUES (?,'running','running',?,?,?,?)",(qid,dumps(options),now(),now(),catalog_job))
        db.executemany("INSERT INTO queue_poets(queue_id,position,source_id,url) VALUES (?,?,?,?)",[(qid,i,identity(url,'poet'),url) for i,url in enumerate(urls,1)])
    activity(store,qid,'تم حفظ مجموعة الشعراء')
    return qid

def activity(store,qid,message):
    store.execute('INSERT INTO queue_activity(queue_id,message,created_at) VALUES (?,?,?)',(qid,message,now()))
    store.execute('UPDATE poet_queues SET activity=?,updated_at=? WHERE id=?',(message,now(),qid))

def reusable_job(store,url):
    if known(store,identity(url,"poet")):return None
    # Reuse only a complete successful poet inventory, never a page-limited crawl.
    for job in store.rows("SELECT * FROM crawl_runs WHERE seed=? AND scope='poet' AND status='completed' ORDER BY created_at DESC",(url,)):
        options=json.loads(job['options'])
        if options.get('scan'):continue
        discovered=store.one('SELECT count(*) n FROM url_inventory WHERE job_id=?',(job['id'],))['n']
        done=store.one("SELECT count(*) n FROM urls WHERE job_id=? AND kind='page' AND status='done'",(job['id'],))['n']
        source_id=identity(url,'poet')
        person=store.one('SELECT id FROM people WHERE source_id=?',(source_id,))
        if person and discovered+1<=done:return job
    return None

_LIGHT_TOTALS={}
def snapshot(store,qid,light=False):
    initialize(store);q=store.one('SELECT * FROM poet_queues WHERE id=?',(qid,))
    statuses=['completed','completed_with_errors','deferred','failed','skipped','skipped_collection','pending','running','exporting']
    if light:
        grouped_counts=store.rows('SELECT status,count(*) n FROM queue_poets WHERE queue_id=? GROUP BY status',(qid,))
        counts={k:0 for k in statuses}
        for r in grouped_counts:
            if r['status'] in counts:counts[r['status']]=r['n']
        current=store.one("SELECT * FROM queue_poets WHERE queue_id=? AND status IN ('running','exporting','pending') ORDER BY position LIMIT 1",(qid,))
        total=store.one('SELECT count(*) n FROM queue_poets WHERE queue_id=?',(qid,))['n']
        if current:
            lo=max(1,current['position']-20);hi=min(total,current['position']+40)
            rows=store.rows('SELECT * FROM queue_poets WHERE queue_id=? AND position BETWEEN ? AND ? ORDER BY position',(qid,lo,hi))
        else:
            rows=list(reversed(store.rows('SELECT * FROM queue_poets WHERE queue_id=? ORDER BY position DESC LIMIT 60',(qid,))))
        key=(str(store.db_path),qid);cached=_LIGHT_TOTALS.get(key);stamp=time.monotonic()
        if cached and stamp-cached[0]<30:
            totals=cached[1]
        else:
            totals=store.one("""SELECT count(*) poems,coalesce(sum(c.parse_status='needs_review'),0) review
                FROM queue_poets q JOIN content_items c INDEXED BY content_person ON c.person_id=q.person_id
                WHERE q.queue_id=? AND q.status!='skipped_collection' AND q.person_id IS NOT NULL AND c.type='poem'""",(qid,))
            _LIGHT_TOTALS[key]=(stamp,totals)
    else:
        rows=store.rows('SELECT * FROM queue_poets WHERE queue_id=? ORDER BY position',(qid,))
        counts={k:sum(r['status']==k for r in rows) for k in statuses}
        current=next((r for r in rows if r['status'] in ('running','exporting','pending')),None)
        total=len(rows)
        totals=store.one("SELECT count(*) poems,coalesce(sum(c.parse_status='needs_review'),0) review FROM content_items c WHERE c.type='poem' AND c.person_id IN (SELECT p.id FROM people p JOIN queue_poets q ON q.source_id=p.source_id WHERE q.queue_id=? AND q.status!='skipped_collection')",(qid,))
    poems,review=totals['poems'],totals['review']
    from datetime import datetime,timezone,timedelta
    cutoff=(datetime.now(timezone.utc)-timedelta(seconds=15)).isoformat()
    # Aggregate in SQLite instead of reading all HTTP events into the UI process.
    grouped=store.rows("SELECT status,count(*) n,sum(bytes) bytes,sum(created_at>=?) fresh FROM fetch_events WHERE job_id LIKE ? GROUP BY status",(cutoff,qid+'-%'))
    downloaded=sum(e['bytes'] or 0 for e in grouped)
    recent_requests=sum(e['fresh'] or 0 for e in grouped)
    from .recovery import info
    recovery=info(store,current['job_id']) if current and current['job_id'] else {}
    return {**q,'recovery':recovery,'options':json.loads(q['options']),'poets':rows,'counts':counts,'current':current,'total':total,
        'poems':poems,'needs_review':review,'bytes':downloaded,'current_rps':recent_requests/15,
        'http':{str(code):sum(e['n'] for e in grouped if e['status']==code) for code in [200,301,302,403,404,429,500,502,503,0]},
        'recent':store.rows('SELECT * FROM queue_activity WHERE queue_id=? ORDER BY id DESC LIMIT 15',(qid,))}