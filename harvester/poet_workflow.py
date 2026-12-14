"""Real-poet workflow boundaries. Historical collections remain in the archive."""
import json
from urllib.parse import urlsplit,parse_qs
from .storage import now,dumps
KNOWN_COLLECTIONS={'4968','4741','5030','1027','4918','2089','2100'}
REASON='thematic_collection_excluded'
SCHEMA=[
 "CREATE TABLE IF NOT EXISTS entity_classifications(source_id TEXT PRIMARY KEY,url TEXT,entity_type TEXT,section_key TEXT,name TEXT,reason TEXT,excluded_from_poet_workflow INTEGER DEFAULT 0,classified_at TEXT)",
 "CREATE TABLE IF NOT EXISTS poet_export_refresh(person_id INTEGER PRIMARY KEY,requested_at TEXT,last_error TEXT)"]
def source_id(url):
    from .profiles import identity
    return identity(url,'poet')
def known(store,sid):
    if not sid:return False
    if store.path.name=='poetsgate.com' and sid in KNOWN_COLLECTIONS:return True
    row=store.one("SELECT 1 found FROM entity_classifications WHERE source_id=? AND excluded_from_poet_workflow=1",(sid,))
    if row:return True
    if store.one("SELECT id FROM content_items WHERE type='collection' AND source_id=?",(sid,)):return True
    person=store.one('SELECT metadata FROM people WHERE source_id=?',(sid,))
    if person:
        meta=json.loads(person['metadata']);return meta.get('entity_type')=='collection' or meta.get('excluded_from_poet_workflow',False)
    return False
def remember(db,info,reason=REASON):
    sid=info['source_poet_id']
    db.execute("""INSERT INTO entity_classifications(source_id,url,entity_type,section_key,name,reason,excluded_from_poet_workflow,classified_at)
      VALUES (?,?,'collection',?,?,?,?,?)
      ON CONFLICT(source_id) DO UPDATE SET entity_type='collection',excluded_from_poet_workflow=1,
        name=coalesce(excluded.name,entity_classifications.name),section_key=coalesce(excluded.section_key,entity_classifications.section_key),reason=excluded.reason""",
      (sid,info.get('source_url'),info.get('section_key'),info.get('name'),reason,1,now()))
def cancel(db,job):
    changed=db.execute("UPDATE urls SET status='skipped',last_error=?,next_retry_at=NULL,retry_reason=NULL WHERE job_id=? AND status IN ('pending','processing','waiting')",(REASON,job)).rowcount
    db.execute("UPDATE crawl_runs SET status='skipped_collection',desired='completed',worker_pid=NULL,next_retry_at=NULL,pause_reason=NULL,activity=?,updated_at=? WHERE id=?",(REASON,now(),job))
    db.execute("UPDATE queue_poets SET status='skipped_collection',error=?,person_id=NULL WHERE job_id=?",(REASON,job))
    return changed
def exclude_job(store,job,info=None):
    with store.connect() as db:
        if info:remember(db,info)
        return cancel(db,job)
def mark_queue(store,qid,row):
    with store.connect() as db:
        db.execute("UPDATE queue_poets SET status='skipped_collection',person_id=NULL,error=? WHERE queue_id=? AND position=?",(REASON,qid,row['position']))
        if row.get('job_id'):cancel(db,row['job_id'])
def migrate(store):
    with store.connect() as db:version=db.execute('PRAGMA user_version').fetchone()[0]
    if version>=4:return
    from .archive_history import backup
    backup(store,'before-real-poets-schema-4')
    with store.connect() as db:
        db.execute('BEGIN IMMEDIATE')
        if db.execute('PRAGMA user_version').fetchone()[0]>=4:return
        for statement in SCHEMA:db.execute(statement)
        candidates={}
        if store.path.name=='poetsgate.com':
            for sid in KNOWN_COLLECTIONS:candidates[sid]={'source_poet_id':sid,'source_url':'https://poetsgate.com/poet.php?pt='+sid}
            # Catalog provenance is sufficient: no root requests or raw-poem reprocessing.
            for row in db.execute('SELECT url,source_page FROM url_inventory'):
                if parse_qs(urlsplit(row['source_page'] or '').query).get('Section_ID')==['lbodq']:
                    sid=source_id(row['url'])
                    if sid:candidates[sid]={'source_poet_id':sid,'source_url':row['url'],'section_key':'lbodq'}
        for row in db.execute("SELECT source_id,source_url,title,metadata,type FROM content_items WHERE type IN ('poet','collection')").fetchall():
            meta=json.loads(row['metadata']);info=meta.get('collection') or meta.get('poet') or {}
            if row['type']=='collection' or info.get('entity_type')=='collection' or 'lbodq' in (info.get('section_key') or '').split(','):
                candidates[row['source_id']]={**info,'source_poet_id':row['source_id'],'source_url':row['source_url'],'name':row['title']}
        for sid,info in candidates.items():
            remember(db,info)
            for row in db.execute("SELECT id,metadata FROM content_items WHERE source_id=? AND type IN ('poet','collection')",(sid,)).fetchall():
                meta=json.loads(row['metadata']);meta['excluded_from_poet_workflow']=True
                db.execute('UPDATE content_items SET metadata=? WHERE id=?',(dumps(meta),row['id']))
            for row in db.execute('SELECT id,metadata FROM people WHERE source_id=?',(sid,)).fetchall():
                meta=json.loads(row['metadata']);meta['excluded_from_poet_workflow']=True;meta['entity_type']='collection'
                db.execute('UPDATE people SET metadata=? WHERE id=?',(dumps(meta),row['id']))
            db.execute("UPDATE queue_poets SET status='skipped_collection',person_id=NULL,error=? WHERE source_id=?",(REASON,sid))
        for row in db.execute('SELECT id,seed,profile FROM crawl_runs').fetchall():
            if row['profile']=='poetsgate' and source_id(row['seed']) in candidates:cancel(db,row['id'])
        if db.execute('PRAGMA integrity_check').fetchone()[0]!='ok':raise ValueError('Migration integrity failed')
        if db.execute('PRAGMA foreign_key_check').fetchone():raise ValueError('Migration foreign keys failed')
        db.execute('PRAGMA user_version=4')
def request_export_refresh(store,person_id):
    if person_id and store.one('SELECT id FROM exports WHERE person_id=? LIMIT 1',(person_id,)):
        store.execute('INSERT INTO poet_export_refresh(person_id,requested_at) VALUES (?,?) ON CONFLICT(person_id) DO UPDATE SET requested_at=excluded.requested_at,last_error=NULL',(person_id,now()))
def real_person(store,sid):
    if known(store,sid):return None
    return store.one('SELECT * FROM people WHERE source_id=?',(sid,))
def root_context(store,job,url):
    """Only a poem actually discovered under this real poet's root gets context attribution."""
    run=store.one('SELECT seed,profile FROM crawl_runs WHERE id=?',(job,))
    if not run or run['profile']!='poetsgate':return None
    sid=source_id(run['seed']);person=real_person(store,sid)
    if not person:return None
    if not store.one('SELECT url FROM url_inventory WHERE job_id=? AND url=? AND source_page=?',(job,url,run['seed'])):return None
    return json.loads(person['metadata'])
def link_local_poems(store,person,parent):
    """Resolve explicit local author references after that real poet record becomes available."""
    sid=person['source_id']
    for row in store.rows("SELECT * FROM content_items WHERE type='poem' AND person_id IS NULL AND json_extract(metadata,'$.poet.source_poet_id')=?",(sid,)):
        meta=json.loads(row['metadata'])
        if meta.get('attribution_status')!='awaiting_poet_record':continue
        meta['attribution_status']='source_explicit';meta['poet']=json.loads(person['metadata'])
        store.execute('UPDATE content_items SET person_id=?,metadata=? WHERE id=?',(person['id'],dumps(meta),row['id']))
        store.execute('INSERT OR IGNORE INTO relationships VALUES (?,?,?)',(parent['id'],row['id'],'authored'))
        page=store.one('SELECT raw_path,fetched_at FROM pages WHERE id=?',(row['page_id'],))
        if page:
            from .storage import atomic
            atomic(store.path/'structured'/f"{row['id']}.json",dumps({**meta,'source_url':row['source_url'],'raw_html_path':page['raw_path'],'fetched_at':page['fetched_at']}))
        request_export_refresh(store,person['id'])
