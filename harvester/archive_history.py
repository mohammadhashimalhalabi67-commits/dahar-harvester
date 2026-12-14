"""Additive, backed-up schema migration and immutable source/extraction history."""
import hashlib,json,os,sqlite3,uuid
from pathlib import Path
from contextlib import closing
from .storage import now,dumps,atomic
from .formats import sniff,decode_html,normalized_utf8
PARSER_VERSION='0.3.4'
TABLES=[
"CREATE TABLE IF NOT EXISTS page_versions(id INTEGER PRIMARY KEY,url TEXT,sha256 TEXT,raw_path TEXT,http_status INTEGER,headers TEXT,reported_mime TEXT,detected_mime TEXT,encoding TEXT,decoded_path TEXT,first_seen TEXT,last_seen TEXT,fetched_at TEXT,job_id TEXT,profile_name TEXT,profile_version TEXT,parser_version TEXT,UNIQUE(url,sha256,http_status))",
"CREATE INDEX IF NOT EXISTS version_url ON page_versions(url,id)",
"CREATE TABLE IF NOT EXISTS extraction_history(id INTEGER PRIMARY KEY,item_id INTEGER,version_id INTEGER,profile_name TEXT,profile_version TEXT,parser_version TEXT,extracted_at TEXT,metadata TEXT,sha256 TEXT,UNIQUE(item_id,version_id,profile_version,parser_version,sha256))",
"CREATE TABLE IF NOT EXISTS frontier_rejections(id INTEGER PRIMARY KEY,job_id TEXT,url TEXT,reason TEXT,created_at TEXT,deferred INTEGER DEFAULT 0,UNIQUE(job_id,url,reason))",
"CREATE TABLE IF NOT EXISTS domain_limits(domain TEXT PRIMARY KEY,rate REAL,next_at REAL DEFAULT 0,cooldown_until REAL DEFAULT 0,robots_delay REAL DEFAULT 0,blocked403 INTEGER DEFAULT 0,blocked429 INTEGER DEFAULT 0)",
"CREATE TABLE IF NOT EXISTS sitemap_progress(job_id TEXT,url TEXT,path TEXT,status TEXT DEFAULT 'pending',offset INTEGER DEFAULT 0,sha256 TEXT,error TEXT,PRIMARY KEY(job_id,url))",
"CREATE TABLE IF NOT EXISTS download_parts(url TEXT PRIMARY KEY,path TEXT,offset INTEGER DEFAULT 0,expected_size INTEGER,etag TEXT,last_modified TEXT,status TEXT,actual_size INTEGER,sha256 TEXT,last_error TEXT,updated_at TEXT)"]
COLUMNS={'pages':{'first_seen':'TEXT','last_seen':'TEXT','source_status':"TEXT DEFAULT 'present'",'change_status':"TEXT DEFAULT 'new'",'latest_http_status':'INTEGER','reported_mime':'TEXT','detected_mime':'TEXT','detected_encoding':'TEXT','decoded_path':'TEXT'},
'crawl_runs':{'pause_reason':'TEXT','checkpoint_at':'TEXT','consecutive_errors':'INTEGER DEFAULT 0'},
'urls':{'last_attempt':'TEXT'},
'media':{'reported_mime':'TEXT','detected_mime':'TEXT','expected_size':'INTEGER','actual_size':'INTEGER'}}
def backup(store,label='manual'):
    directory=store.path/'backups';directory.mkdir(exist_ok=True)
    name=now().replace(':','-')+'-'+label+'-'+uuid.uuid4().hex[:8]+'.sqlite'
    path=directory/name;temporary=path.with_suffix('.tmp')
    try:
        with closing(sqlite3.connect(store.db_path)) as source,closing(sqlite3.connect(temporary)) as target:source.backup(target)
        with closing(sqlite3.connect(temporary)) as check:
            if check.execute('PRAGMA integrity_check').fetchone()[0]!='ok':raise ValueError('فشل التحقق من النسخة الاحتياطية')
        os.replace(temporary,path)
    finally:temporary.unlink(missing_ok=True)
    return path
def migrate(store,existing):
    with store.connect() as db:version=db.execute('PRAGMA user_version').fetchone()[0]
    if version>=2:return
    if existing:backup(store,'before-schema-2')
    with store.connect() as db:
        db.execute('BEGIN IMMEDIATE')
        if db.execute('PRAGMA user_version').fetchone()[0]>=2:return
        for statement in TABLES:db.execute(statement)
        for table,fields in COLUMNS.items():
            names={r[1] for r in db.execute('PRAGMA table_info('+table+')')}
            for name,kind in fields.items():
                if name not in names:db.execute('ALTER TABLE '+table+' ADD COLUMN '+name+' '+kind)
        for page in db.execute('SELECT * FROM pages').fetchall():
            page=dict(page)
            db.execute('INSERT OR IGNORE INTO page_versions(url,sha256,raw_path,http_status,headers,reported_mime,detected_mime,first_seen,last_seen,fetched_at,profile_version,parser_version) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
                (page['url'],page['sha256'],page['raw_path'],page['http_status'],page['headers'],page['mime'],page['mime'],page['fetched_at'],page['fetched_at'],page['fetched_at'],'legacy-unknown','legacy-unknown'))
            db.execute("UPDATE pages SET first_seen=?,last_seen=?,latest_http_status=?,reported_mime=?,detected_mime=?,change_status='unchanged' WHERE id=?",
                (page['fetched_at'],page['fetched_at'],page['http_status'],page['mime'],page['mime'],page['id']))
        for item in db.execute('SELECT * FROM content_items').fetchall():
            item=dict(item);v=db.execute('SELECT id FROM page_versions WHERE url=? ORDER BY id DESC LIMIT 1',(item['source_url'],)).fetchone()
            db.execute('INSERT OR IGNORE INTO extraction_history(item_id,version_id,profile_version,parser_version,metadata,sha256) VALUES (?,?,?,?,?,?)',
                (item['id'],v[0] if v else None,'legacy-unknown','legacy-unknown',item['metadata'],hashlib.sha256(item['metadata'].encode()).hexdigest()))
        db.execute('PRAGMA user_version=2')
def capture(store,url,body,status,headers,canonical=None,job_id=None,profile_name=None,profile_version=None):
    previous=store.one('SELECT * FROM pages WHERE url=?',(url,));stamp=now()
    if status==304:
        if not previous:raise ValueError('HTTP 304 بدون نسخة أصلية محفوظة')
        merged={**json.loads(previous['headers']),**headers}
        store.execute("UPDATE pages SET source_status='present',change_status='unchanged',last_seen=?,latest_http_status=304,headers=? WHERE url=?",(stamp,dumps(merged),url))
        store.execute('UPDATE page_versions SET last_seen=? WHERE url=? AND sha256=?',(stamp,url,previous['sha256']))
        return store.one('SELECT * FROM pages WHERE url=?',(url,))
    digest,raw,_=store.blob(body,'raw_html');detected=sniff(body,url,headers.get('content-type',''))
    encoding=decoded_path=None
    if detected in ('text/html','application/xhtml+xml','text/plain','application/xml','text/xml'):
        text,encoding,confidence=decode_html(body,headers.get('content-type',''))
        decoded_path=raw+'.utf8.txt';atomic(store.path/decoded_path,normalized_utf8(text))
    with store.connect() as db:
        db.execute('INSERT INTO page_versions(url,sha256,raw_path,http_status,headers,reported_mime,detected_mime,encoding,decoded_path,first_seen,last_seen,fetched_at,job_id,profile_name,profile_version,parser_version) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(url,sha256,http_status) DO UPDATE SET last_seen=excluded.last_seen',
            (url,digest,raw,status,dumps(headers),headers.get('content-type',''),detected,encoding,decoded_path,stamp,stamp,stamp,job_id,profile_name,str(profile_version or 'legacy-unknown'),PARSER_VERSION))
    if previous and previous['http_status']==200 and status in (404,410):
        store.execute("UPDATE pages SET source_status='missing',change_status='missing',last_seen=?,latest_http_status=? WHERE url=?",(stamp,status,url))
        return store.one('SELECT * FROM pages WHERE url=?',(url,))
    if previous and status!=200:
        store.execute('UPDATE pages SET last_seen=?,latest_http_status=? WHERE url=?',(stamp,status,url));return previous
    page=store._save_page_current(url,body,status,headers,canonical)
    changed='unchanged' if previous and previous['sha256']==digest else 'updated' if previous else 'new'
    store.execute("UPDATE pages SET first_seen=?,last_seen=?,source_status='present',change_status=?,latest_http_status=?,reported_mime=?,detected_mime=?,detected_encoding=?,decoded_path=? WHERE id=?",
        (previous['first_seen'] if previous else stamp,stamp,changed,status,headers.get('content-type',''),detected,encoding,decoded_path,page['id']))
    return store.one('SELECT * FROM pages WHERE id=?',(page['id'],))
def provenance(store,page,job_id=None,profile_name=None,profile_version=None):
    version=store.one('SELECT * FROM page_versions WHERE url=? AND sha256=? AND http_status=200 ORDER BY id DESC LIMIT 1',(page['url'],page['sha256'])) or {}
    return {'source_site':page['source_domain'],'source_url':page['url'],'canonical_url':page['canonical_url'] or page['url'],
        'fetched_at':page['fetched_at'],'crawl_job_id':job_id or version.get('job_id'),'response_hash':page['sha256'],
        'raw_snapshot':page['raw_path'],'page_version_id':version.get('id'),
        'profile_name':profile_name or version.get('profile_name') or 'legacy-unknown',
        'profile_version':str(profile_version or version.get('profile_version') or 'legacy-unknown'),
        'parser_version':PARSER_VERSION,'extracted_at':now(),'detected_encoding':page.get('detected_encoding'),
        'reported_mime':page.get('reported_mime'),'detected_mime':page.get('detected_mime')}
def extract(store,item,page,job_id=None,profile_name=None,profile_version=None):
    meta={**item,'provenance':provenance(store,page,job_id,profile_name,profile_version)}
    saved=store._save_item_current(meta,page);p=meta['provenance'];encoded=dumps(meta)
    store.execute('INSERT OR IGNORE INTO extraction_history(item_id,version_id,profile_name,profile_version,parser_version,extracted_at,metadata,sha256) VALUES (?,?,?,?,?,?,?,?)',
        (saved['id'],p['page_version_id'],p['profile_name'],p['profile_version'],p['parser_version'],p['extracted_at'],encoded,hashlib.sha256(encoded.encode()).hexdigest()))
    return saved
