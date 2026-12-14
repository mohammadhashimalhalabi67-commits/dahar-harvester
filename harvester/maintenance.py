"""Offline repair diagnostics, scoped reprocessing and cross-source links; no network."""
import hashlib,json,sqlite3,uuid,zipfile
from pathlib import Path
from bs4 import BeautifulSoup
from .storage import now,dumps,atomic,Store,normalize,site_key
from .formats import decode_html
from .profiles import load_profile
def offline_reprocess(store,profile,scope='site',job_id=None,item_id=None,person_id=None):
    sql='SELECT * FROM pages WHERE http_status=200';args=()
    if scope=='item':sql+=' AND id IN (SELECT page_id FROM content_items WHERE id=?)';args=(item_id,)
    elif scope=='poet':sql+=' AND id IN (SELECT page_id FROM content_items WHERE person_id=?)';args=(person_id,)
    elif scope=='job':sql+=' AND url IN (SELECT url FROM urls WHERE job_id=? AND kind="page")';args=(job_id,)
    elif scope!='site':raise ValueError('نطاق إعادة الاستخراج غير معروف')
    before=store.one('SELECT count(*) n FROM fetch_events')['n'];count=0
    for page in store.rows(sql,args):
        body=(store.path/page['raw_path']).read_bytes()
        item=profile.parse(BeautifulSoup(decode_html(body,page['mime'])[0],'html.parser'),page['url'])
        if item:store.save_item(item,page,profile_name=profile.name,profile_version=profile.config.get('profile_version',1));count+=1
    assert store.one('SELECT count(*) n FROM fetch_events')['n']==before
    return {'reextracted':count,'network_requests':0,'scope':scope}
def audit(store):
    issues=[];checked=0
    def problem(kind,path,message):issues.append({'kind':kind,'path':str(path),'message':str(message),'repair':'استعد الملف من نسخة سليمة أو أعد تنزيل المصدر؛ لا تحذف السجل تلقائياً'})
    integrity=store.one('PRAGMA integrity_check')['integrity_check']
    if integrity!='ok':problem('sqlite',store.db_path,integrity)
    for row in store.rows('PRAGMA foreign_key_check'):problem('relationship',store.db_path,row)
    blobs={}
    for table in ['pages','page_versions','media']:
        for row in store.rows('SELECT * FROM '+table):
            path=row.get('raw_path') or row.get('blob_path')
            digest=row.get('sha256')
            if path and digest:blobs[path]=digest
            if table=='media' and row['status']=='downloaded' and not path:problem('missing_blob',row['source_url'],'سجل مكتمل دون ملف')
    for path,digest in blobs.items():
        target=store.path/path;checked+=1
        if not target.is_file():problem('missing_blob',target,'الملف غير موجود');continue
        with target.open('rb') as source:actual=hashlib.file_digest(source,'sha256').hexdigest()
        if actual!=digest:problem('sha256',target,'التجزئة لا تطابق سجل الأرشيف')
    for row in store.rows('SELECT e.* FROM exports e JOIN (SELECT path,max(id) id FROM exports GROUP BY path) newest ON e.id=newest.id'):
        path=Path(row['path'])
        try:
            if row['format']=='json':json.loads(path.read_text('utf-8'))
            if row['format']=='zip':
                with zipfile.ZipFile(path) as z:
                    if z.testzip():problem('zip',path,'فشل CRC')
                    if 'manifest.json' in z.namelist():
                        manifest=json.loads(z.read('manifest.json'))
                        for f in manifest.get('files',[]):
                            with z.open(f['path']) as source:digest=hashlib.file_digest(source,'sha256').hexdigest()
                            if digest!=f['sha256']:problem('zip_hash',path,f['path'])
            with path.open('rb') as source:digest=hashlib.file_digest(source,'sha256').hexdigest()
            if digest!=row['sha256']:problem('export_hash',path,'تجزئة التصدير تغيرت')
        except (OSError,ValueError,KeyError,zipfile.BadZipFile) as exc:problem('export',path,exc)
    from warcio.archiveiterator import ArchiveIterator
    warcs=0
    for path in (store.path/'warc').rglob('*.warc.gz'):
        try:
            with path.open('rb') as f:
                for record in ArchiveIterator(f,check_digests=True):
                    while record.content_stream().read(65536):pass
                    if record.rec_type=='response':warcs+=1
                    if record.digest_checker and record.digest_checker.passed is False:problem('warc_digest',path,'فشل تحقق WARC')
        except Exception as exc:problem('warc',path,exc)
    for row in store.rows('SELECT * FROM content_items WHERE page_id IS NULL OR page_id NOT IN (SELECT id FROM pages)'):problem('orphan',row['source_url'],'مادة دون صفحة مصدر')
    report={'created_at':now(),'sqlite_integrity':integrity,'checked_blobs':checked,'warc_records':warcs,'issues':issues,
        'healthy':not issues,'repair_plan':'لا تغييرات تلقائية. أنشئ نسخة احتياطية ثم أصلح الملفات المذكورة مع الحفاظ على السجلات.'}
    path=store.path/'logs'/('integrity-'+uuid.uuid4().hex+'.json');atomic(path,dumps(report));return {**report,'report_path':str(path)}
def link_sources(root,left,right,relation):
    if relation not in ('same_as','alternate_source','possible_duplicate'):raise ValueError('نوع علاقة غير مسموح')
    left,right=normalize(left),normalize(right)
    for url in (left,right):
        database=Path(root)/site_key(url)/'database.sqlite'
        if not database.exists():raise ValueError('المصدر غير محفوظ في الأرشيف')
        with sqlite3.connect(database) as db:
            if not db.execute('SELECT id FROM content_items WHERE source_url=?',(url,)).fetchone():raise ValueError('المادة غير موجودة')
    path=Path(root)/'source-links.sqlite'
    with sqlite3.connect(path) as db:
        db.execute('CREATE TABLE IF NOT EXISTS links(left_url TEXT,right_url TEXT,relation TEXT,created_at TEXT,PRIMARY KEY(left_url,right_url,relation))')
        db.execute('INSERT OR IGNORE INTO links VALUES (?,?,?,?)',(left,right,relation,now()))
    return {'left':left,'right':right,'relation':relation,'path':str(path)}
