"""Durable, idempotent archive index and content-addressed storage."""
import hashlib, json, os, re, sqlite3, tempfile, threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode, quote, unquote

def now():
    return datetime.now(timezone.utc).isoformat()

def dumps(value):
    return json.dumps(value, ensure_ascii=False, indent=2)

def normalize(url):
    p = urlsplit(url.strip())
    if p.scheme.lower() not in ('http','https') or not p.hostname or p.username or p.password:
        raise ValueError('Enter a public HTTP(S) URL without credentials.')
    host = p.hostname.encode('idna').decode().lower()
    port = p.port
    netloc = host + (f':{port}' if port and (p.scheme,port) not in [('http',80),('https',443)] else '')
    path = quote(p.path or '/',safe="/:@!$&'()*+,;=-._~%")
    query = [(k,v) for k,v in parse_qsl(p.query,keep_blank_values=True) if not k.lower().startswith('utm_') and k.lower() not in ('fbclid','gclid')]
    return urlunsplit((p.scheme.lower(),netloc,path,urlencode(sorted(query)),''))

def site_key(url):
    return re.sub(r'[^a-zA-Z0-9._-]', '_', urlsplit(normalize(url)).netloc)

def atomic(path, content):
    path = Path(path); path.parent.mkdir(parents=True,exist_ok=True)
    if isinstance(content,str): content = content.encode('utf-8')
    fd, tmp = tempfile.mkstemp(dir=path.parent,suffix='.tmp')
    try:
        with os.fdopen(fd,'wb') as f:
            f.write(content); f.flush(); os.fsync(f.fileno())
        os.replace(tmp,path)
    finally:
        if os.path.exists(tmp): os.unlink(tmp)

SCHEMA = """
CREATE TABLE IF NOT EXISTS sites(id INTEGER PRIMARY KEY,domain TEXT UNIQUE,created_at TEXT);
CREATE TABLE IF NOT EXISTS profiles(name TEXT PRIMARY KEY,configuration TEXT);
CREATE TABLE IF NOT EXISTS crawl_runs(
 id TEXT PRIMARY KEY,seed TEXT,profile TEXT,mode TEXT,options TEXT,
 status TEXT,desired TEXT,created_at TEXT,updated_at TEXT,rate REAL,
 max_pages INTEGER,max_assets INTEGER,scope TEXT,activity TEXT DEFAULT '',
 elapsed REAL DEFAULT 0,worker_pid INTEGER,duplicates_prevented INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS urls(
 job_id TEXT,url TEXT,kind TEXT,depth INTEGER DEFAULT 0,status TEXT DEFAULT 'pending',
 retries INTEGER DEFAULT 0,last_error TEXT,PRIMARY KEY(job_id,url));
CREATE INDEX IF NOT EXISTS urls_state ON urls(job_id,status);
CREATE TABLE IF NOT EXISTS url_inventory(
 job_id TEXT,url TEXT,source_page TEXT,PRIMARY KEY(job_id,url));
CREATE TABLE IF NOT EXISTS pages(
 id INTEGER PRIMARY KEY,url TEXT UNIQUE,canonical_url TEXT,http_status INTEGER,
 mime TEXT,fetched_at TEXT,sha256 TEXT,raw_path TEXT,headers TEXT,bytes INTEGER,
 extraction_status TEXT,source_domain TEXT);
CREATE TABLE IF NOT EXISTS content_items(
 id INTEGER PRIMARY KEY,source_id TEXT,type TEXT,title TEXT,text TEXT,
 normalized_text TEXT,source_url TEXT UNIQUE,page_id INTEGER REFERENCES pages(id),
 person_id INTEGER REFERENCES people(id),metadata TEXT,parse_status TEXT,
 parse_confidence REAL,content_hash TEXT);
CREATE INDEX IF NOT EXISTS content_type ON content_items(type);
CREATE INDEX IF NOT EXISTS content_person ON content_items(person_id);
CREATE TABLE IF NOT EXISTS people(
 id INTEGER PRIMARY KEY,source_id TEXT UNIQUE,name TEXT,normalized_name TEXT,
 source_url TEXT,metadata TEXT);
CREATE TABLE IF NOT EXISTS relationships(
 parent_id INTEGER REFERENCES content_items(id),child_id INTEGER REFERENCES content_items(id),
 type TEXT,PRIMARY KEY(parent_id,child_id,type));
CREATE TABLE IF NOT EXISTS media(
 id INTEGER PRIMARY KEY,source_url TEXT UNIQUE,type TEXT,mime TEXT,bytes INTEGER,
 sha256 TEXT,blob_path TEXT,metadata TEXT,status TEXT,retrieved_at TEXT);
CREATE TABLE IF NOT EXISTS attachments(
 parent_id INTEGER REFERENCES content_items(id),media_id INTEGER REFERENCES media(id),
 source_page TEXT,metadata TEXT,PRIMARY KEY(parent_id,media_id,source_page));
CREATE TABLE IF NOT EXISTS media_refs(
 source_page TEXT,media_id INTEGER REFERENCES media(id),metadata TEXT,
 PRIMARY KEY(source_page,media_id));
CREATE TABLE IF NOT EXISTS errors(
 id INTEGER PRIMARY KEY,job_id TEXT,url TEXT,kind TEXT,message TEXT,created_at TEXT);
CREATE TABLE IF NOT EXISTS fetch_events(
 id INTEGER PRIMARY KEY,job_id TEXT,url TEXT,status INTEGER,kind TEXT,latency REAL,
 bytes INTEGER,rate REAL,created_at TEXT);
CREATE INDEX IF NOT EXISTS event_job ON fetch_events(job_id);
CREATE TABLE IF NOT EXISTS benchmarks(
 id INTEGER PRIMARY KEY,job_id TEXT,rate REAL,samples TEXT,created_at TEXT);
CREATE TABLE IF NOT EXISTS exports(
 id INTEGER PRIMARY KEY,person_id INTEGER,format TEXT,path TEXT,sha256 TEXT,created_at TEXT);

"""

class Store:
    def __init__(self, root, url):
        self._local = threading.local()
        self.path = Path(root)/site_key(url)
        for d in ['jobs','raw_html','assets/blobs','structured','exports','logs','warc']:
            (self.path/d).mkdir(parents=True,exist_ok=True)
        self.db_path = self.path/'database.sqlite'
        existing=self.db_path.exists()
        with self.connect() as db:
            # NTFS local archive root is recommended; SQLite locking on UNC is unsuitable.
            db.execute('PRAGMA journal_mode=WAL')
            db.executescript(SCHEMA)
            db.execute('INSERT OR IGNORE INTO sites(domain,created_at) VALUES (?,?)',(site_key(url),now()))
        from .archive_history import migrate
        migrate(self,existing)
        from .recovery import migrate as migrate_recovery
        migrate_recovery(self)
        from .poet_workflow import migrate as migrate_workflow
        migrate_workflow(self)
        for log in ['app','crawl','errors']:
            (self.path/'logs'/f'{log}.log').touch(exist_ok=True)

    def _new_connection(self,timeout=30):
        db = sqlite3.connect(self.db_path,timeout=timeout)
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA foreign_keys=ON')
        db.execute('PRAGMA synchronous=FULL')
        db.execute('PRAGMA busy_timeout='+str(max(0,int(timeout*1000))))
        return db

    @contextmanager
    def connect(self):
        local=getattr(self,'_local',None)
        active=getattr(local,'db',None) if local is not None else None
        if active is not None:
            # Reuse the current thread's transaction instead of creating and committing
            # a new SQLite connection for every helper call.
            yield active
            return
        db=self._new_connection()
        try:
            yield db
            db.commit()
        except BaseException:
            db.rollback(); raise
        finally:
            db.close()

    @contextmanager
    def transaction(self):
        if not hasattr(self,'_local'):self._local=threading.local()
        active=getattr(self._local,'db',None)
        if active is not None:
            yield active
            return
        db=self._new_connection()
        self._local.db=db
        try:
            # Acquire the single SQLite writer slot before any reads in this unit of work.
            # In WAL mode this avoids read->write upgrade failures (SQLITE_BUSY_SNAPSHOT / 'database is locked').
            db.execute('BEGIN IMMEDIATE')
            yield db
            db.commit()
        except BaseException:
            db.rollback(); raise
        finally:
            self._local.db=None
            db.close()

    def rows(self,sql,args=()):
        with self.connect() as db: return [dict(r) for r in db.execute(sql,args)]
    def one(self,sql,args=()):
        rows=self.rows(sql,args);return rows[0] if rows else None
    def execute(self,sql,args=()):
        with self.connect() as db: return db.execute(sql,args).lastrowid
    def try_execute(self,sql,args=(),timeout=.05):
        # Best-effort tiny write: return False on transient SQLite writer contention.
        db=self._new_connection(timeout)
        try:
            rowid=db.execute(sql,args).lastrowid
            db.commit()
            return rowid if rowid is not None else True
        except sqlite3.OperationalError as exc:
            db.rollback()
            code=getattr(exc,'sqlite_errorcode',None)
            base=(code & 0xff) if isinstance(code,int) else None
            text=str(exc).lower()
            if base in (sqlite3.SQLITE_BUSY,sqlite3.SQLITE_LOCKED) or 'database is locked' in text or 'database table is locked' in text:
                return False
            raise
        finally:
            db.close()
    def log(self,message,error=False,target=None):
        from logging import getLogger, Formatter
        from logging.handlers import RotatingFileHandler
        target=target or ('errors' if error else 'crawl')
        logger=getLogger(str(self.path)+target)
        if not logger.handlers:
            handler=RotatingFileHandler(self.path/'logs'/f'{target}.log',maxBytes=2_000_000,backupCount=3,encoding='utf-8')
            handler.setFormatter(Formatter('%(asctime)s %(message)s'));logger.addHandler(handler);logger.setLevel(20)
        logger.info(message)
    def error(self,job,url,kind,message):
        self.execute('INSERT INTO errors(job_id,url,kind,message,created_at) VALUES (?,?,?,?,?)',(job,url,kind,str(message),now()))
        self.log(f'{job} {kind} {url} {message}',True)
    def enqueue(self,job,url,kind='page',depth=0):
        with self.connect() as db:
            run=db.execute('SELECT * FROM crawl_runs WHERE id=?',(job,)).fetchone()
            limit=run['max_pages'] if kind=='page' else run['max_assets']
            count=db.execute('SELECT count(*) FROM urls WHERE job_id=? AND kind=?',(job,kind)).fetchone()[0]
            if count>=limit:return False
            return db.execute('INSERT OR IGNORE INTO urls(job_id,url,kind,depth) VALUES (?,?,?,?)',(job,normalize(url),kind,depth)).rowcount==1

    def blob(self,data,category='assets/blobs',ext=''):
        digest=hashlib.sha256(data).hexdigest()
        # No extension in physical key: identical content with different MIME still shares one blob.
        relative=f'{category}/{digest}'
        target=self.path/relative
        existed=target.exists()
        if not existed:atomic(target,data)
        return digest,relative,existed

    def checkpoint(self,mode='PASSIVE'):
        with self.connect() as db:return tuple(db.execute('PRAGMA wal_checkpoint('+mode+')').fetchone())
    def save_page(self,url,body,status,headers,canonical=None,**provenance):
        from .archive_history import capture
        # One durable transaction per page: all page/version metadata commits together.
        with self.transaction():
            return capture(self,url,body,status,headers,canonical,**provenance)
    def _save_page_current(self,url,body,status,headers,canonical=None):
        digest,raw_path,_=self.blob(body,'raw_html')
        self.execute("""INSERT INTO pages(url,canonical_url,http_status,mime,fetched_at,sha256,raw_path,headers,bytes,extraction_status,source_domain)
          VALUES (?,?,?,?,?,?,?,?,?,'pending',?)
          ON CONFLICT(url) DO UPDATE SET canonical_url=excluded.canonical_url,http_status=excluded.http_status,
          mime=excluded.mime,fetched_at=excluded.fetched_at,sha256=excluded.sha256,raw_path=excluded.raw_path,headers=excluded.headers,bytes=excluded.bytes""",
          (url,canonical,status,headers.get('content-type',''),now(),digest,raw_path,dumps(headers),len(body),urlsplit(url).hostname))
        page=self.one('SELECT * FROM pages WHERE url=?',(url,))
        atomic(self.path/'raw_html'/f'{digest}.metadata-{page["id"]}.json',dumps({**page,'headers':headers}))
        return page

    def save_item(self,item,page,**provenance):
        from .archive_history import extract
        # One durable transaction per extracted item instead of dozens of tiny commits.
        with self.transaction():
            return extract(self,item,page,**provenance)
    def _save_item_current(self,item,page):
        meta=dict(item)
        person_id=None
        collection_info=item.get('collection')
        poet=item.get('poet')
        from .poet_workflow import known,real_person,request_export_refresh,link_local_poems,remember
        previous_item=self.one('SELECT id,person_id,content_hash FROM content_items WHERE source_url=?',(page['url'],))
        if item.get('type')=='collection':
            meta['excluded_from_poet_workflow']=True
            with self.connect() as db:remember(db,collection_info)
        if item.get('type')=='poem':
            context=item.get('poet_context')
            if context and real_person(self,context['source_poet_id']):
                meta['source_author']=poet;poet=context;meta['poet']=poet
                meta['attribution_status']='discovered_under_real_poet'
            elif poet and known(self,poet['source_poet_id']):
                collection_info=poet;meta['collection']=poet
                candidates=[p for p in item.get('poet_candidates') or [] if real_person(self,p.get('source_poet_id'))]
                candidates={p['source_poet_id']:p for p in candidates}
                poet=next(iter(candidates.values())) if len(candidates)==1 else None
                meta['poet']=poet;meta['attribution_status']='source_explicit' if poet else 'unresolved'
            elif poet and not real_person(self,poet['source_poet_id']):
                meta['poet']=poet;meta['attribution_status']='awaiting_poet_record';poet=None
        if poet:
            previous = self.one('SELECT metadata FROM people WHERE source_id=?', (poet['source_poet_id'],))
            if previous:
                poet = {**json.loads(previous['metadata']), **{k:v for k,v in poet.items() if v is not None}}
            poet['entity_type']='poet'
            self.execute("""INSERT INTO people(source_id,name,normalized_name,source_url,metadata) VALUES (?,?,?,?,?)
              ON CONFLICT(source_id) DO UPDATE SET name=excluded.name,normalized_name=excluded.normalized_name,
              source_url=excluded.source_url,metadata=excluded.metadata""",
              (poet['source_poet_id'],poet['name'],poet.get('normalized_name',poet['name']),poet['source_url'],dumps(poet)))
            person_id=self.one('SELECT id FROM people WHERE source_id=?',(poet['source_poet_id'],))['id']
        text=item.get('full_original_text',item.get('text',''))
        self.execute("""INSERT INTO content_items(source_id,type,title,text,normalized_text,source_url,page_id,person_id,metadata,parse_status,parse_confidence,content_hash)
          VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
          ON CONFLICT(source_url) DO UPDATE SET source_id=excluded.source_id,type=excluded.type,title=excluded.title,text=excluded.text,normalized_text=excluded.normalized_text,
          page_id=excluded.page_id,person_id=excluded.person_id,metadata=excluded.metadata,parse_status=excluded.parse_status,
          parse_confidence=excluded.parse_confidence,content_hash=excluded.content_hash""",
          (item.get('source_id'),item['type'],item.get('title',''),text,item.get('normalized_text'),page['url'],page['id'],person_id,dumps(meta),
           item.get('parse_status','parsed'),item.get('parse_confidence',1),hashlib.sha256(text.encode()).hexdigest()))
        saved=self.one('SELECT * FROM content_items WHERE source_url=?',(page['url'],))
        atomic(self.path/'structured'/f'{saved["id"]}.json',dumps({**meta,'raw_html_path':page['raw_path'],'fetched_at':page['fetched_at'],'source_url':page['url']}))
        self.execute('UPDATE pages SET extraction_status=? WHERE id=?',(saved['parse_status'],page['id']))
        if person_id:
            parent=self.one("SELECT id FROM content_items WHERE type='poet' AND person_id=?",(person_id,))
            if parent and parent['id']!=saved['id']:
                self.execute('INSERT OR IGNORE INTO relationships VALUES (?,?,?)',(parent['id'],saved['id'],'authored'))
            if saved['type']=='poet':
                for child in self.rows("SELECT id FROM content_items WHERE type='poem' AND person_id=?",(person_id,)):
                    if child['id']!=saved['id']:
                        self.execute('INSERT OR IGNORE INTO relationships VALUES (?,?,?)',(saved['id'],child['id'],'authored'))
        if person_id and saved['type']=='poet':
            link_local_poems(self,self.one('SELECT * FROM people WHERE id=?',(person_id,)),saved)
        if saved['type']=='poem' and previous_item and previous_item['person_id']!=person_id:
            previous_person=self.one('SELECT source_id FROM people WHERE id=?',(previous_item['person_id'],)) if previous_item['person_id'] else None
            if previous_person and not known(self,previous_person['source_id']):
                self.execute("DELETE FROM relationships WHERE child_id=? AND type='authored' AND parent_id IN (SELECT id FROM content_items WHERE type='poet' AND person_id=?)",(saved['id'],previous_item['person_id']))
            request_export_refresh(self,previous_item['person_id'])
            request_export_refresh(self,person_id)
        for ref in self.rows('SELECT * FROM media_refs WHERE source_page=?',(page['url'],)):
            self.execute('INSERT OR IGNORE INTO attachments VALUES (?,?,?,?)',(saved['id'],ref['media_id'],page['url'],ref['metadata']))
        return saved

    def media_ref(self,url,kind,page,metadata):
        self.execute("INSERT OR IGNORE INTO media(source_url,type,status,metadata) VALUES (?,?,'discovered',?)",(url,kind,dumps(metadata)))
        row=self.one('SELECT * FROM media WHERE source_url=?',(url,))
        self.execute('INSERT OR REPLACE INTO media_refs VALUES (?,?,?)',(page,row['id'],dumps(metadata)))
        item=self.one('SELECT id FROM content_items WHERE source_url=?',(page,))
        if item:self.execute('INSERT OR REPLACE INTO attachments VALUES (?,?,?,?)',(item['id'],row['id'],page,dumps(metadata)))
        return row