import csv,hashlib,io,json,re,zipfile,os,tempfile
from pathlib import Path
from openpyxl import Workbook
from .storage import atomic,dumps,now

_XLSX_ILLEGAL_RE=re.compile(r'[\x00-\x08\x0b\x0c\x0e-\x1f\ufffe\uffff]')

def _xlsx_value(value):
    if not isinstance(value,str):return value
    value=_XLSX_ILLEGAL_RE.sub('',value)
    return "'"+value if value.startswith(('=','+','-','@')) else value

def package(store,person_id=None):
    person=store.one('SELECT * FROM people WHERE id=?',(person_id,)) if person_id else None
    if person_id and not person:raise ValueError('Poet not found')
    from .poet_workflow import known
    if person and known(store,person['source_id']):raise ValueError('المجموعات الموضوعية مستبعدة من تصدير الشعراء')
    if person:
        items=store.rows('SELECT * FROM content_items WHERE person_id=? ORDER BY id',(person_id,))
    else:items=store.rows('SELECT * FROM content_items ORDER BY id')
    if store.path.name=='poetsgate.com':
        items=[i for i in items if i['type']!='collection' and not (i['type']=='poem' and not i['person_id']) and not (i['type']=='poet' and known(store,i['source_id']))]
    records=[]
    for item in items:
        data=json.loads(item['metadata'])
        if 'provenance' not in data:
            from .archive_history import provenance
            source_page=store.one('SELECT * FROM pages WHERE id=?',(item['page_id'],))
            if source_page:
                data['provenance']={**provenance(store,source_page),'parser_version':'legacy-unknown','extracted_at':None}
        page=store.one('SELECT * FROM pages WHERE id=?',(item['page_id'],))
        related=store.rows('SELECT m.*,a.metadata reference_metadata FROM attachments a JOIN media m ON m.id=a.media_id WHERE a.parent_id=?',(item['id'],))
        records.append({**data,'source_url':item['source_url'],'raw_html_path':page['raw_path'] if page else None,
            'fetched_at':page['fetched_at'] if page else None,'sha256':page['sha256'] if page else None,
            'source_status':page.get('source_status') if page else None,'change_status':page.get('change_status') if page else None,
            'assets':related})
    return {'schema_version':1,'software':'Dahar Harvester 0.3.5','created_at':now(),
        'poet':json.loads(person['metadata']) if person else None,'records':records,
        'poems':[r for r in records if r['type']=='poem'],
        'pages':store.rows('SELECT * FROM pages ORDER BY id') if not person else []}

def export(store,format,person_id=None,destination=None,data=None):
    if format not in ['json','zip','txt','csv','xlsx']:raise ValueError('Unsupported export format')
    data=data if data is not None else package(store,person_id)
    name=data['poet']['name'] if data['poet'] else store.path.name
    name=re.sub(r'[<>:"/\\|?*\x00-\x1f]','_',name).strip('. ')[:110] or 'archive'
    path=store.path/'exports'/(name+('_COMPLETE' if format=='zip' else '_ALL_POEMS' if data['poet'] and format=='json' else '_CONTENTS')+'.'+format)
    if destination is not None:path=Path(destination);path.parent.mkdir(parents=True,exist_ok=True)
    if format=='json':atomic(path,dumps(data))
    elif format=='txt':
        atomic(path,'\n\n'.join(r.get('title','')+'\n'+r.get('full_original_text',r.get('text',''))+'\n'+r['source_url'] for r in data['records']))
    elif format in ('csv','xlsx'):
        rows=[['type','source_id','title','text','source_url','parse_status','verse_count','story']]
        for r in data['records']:
            rows.append([r.get('type'),r.get('source_id'),r.get('title'),r.get('full_original_text',r.get('text','')),r['source_url'],r.get('parse_status'),r.get('verse_count'),r.get('story')])
        if format=='csv':
            buf=io.StringIO();csv.writer(buf).writerows(rows);atomic(path,'\ufeff'+buf.getvalue())
        else:
            wb=Workbook();ws=wb.active;ws.title='Contents';ws.sheet_view.rightToLeft=True
            for row in rows:
                # XLSX/XML cannot contain some control characters that may legitimately exist in archived source text.
                # Sanitize only the workbook representation; JSON/TXT/master archive remain byte-faithful to the source.
                ws.append([_xlsx_value(v) for v in row])
            ws.freeze_panes='A2';ws.auto_filter.ref=ws.dimensions
            buf=io.BytesIO();wb.save(buf);atomic(path,buf.getvalue())
    else:
        files={'data.json':dumps(data).encode('utf-8')};seen=set()
        for record in data['records']:
            raw=record.get('raw_html_path')
            if raw and (store.path/raw).is_file():files[raw+'.html']=store.path/raw
            page=store.one('SELECT id FROM pages WHERE url=?',(record['source_url'],))
            meta_path=raw+f'.metadata-{page["id"]}.json' if raw and page else None
            if meta_path and (store.path/meta_path).is_file():files[meta_path]=store.path/meta_path
            for asset in record.get('assets',[]):
                blob=asset.get('blob_path')
                if blob and blob not in seen and (store.path/blob).is_file():
                    files[blob]=store.path/blob;seen.add(blob)
        if not person_id:
            for page in data['pages']:
                raw=page['raw_path']
                if raw and (store.path/raw).is_file():files[raw+'.html']=store.path/raw
        urls=list(dict.fromkeys([r['source_url'] for r in data['records']]+[p['url'] for p in data['pages']]))
        history=[]
        for url in urls:
            for version in store.rows('SELECT * FROM page_versions WHERE url=? ORDER BY id',(url,)):
                raw=version['raw_path']
                archive_path=raw+'.html' if raw+'.html' in files else 'versions/'+raw
                history.append({**version,'archive_path':archive_path})
                if raw and (store.path/raw).is_file() and archive_path not in files:files[archive_path]=store.path/raw
        files['source-history.json']=dumps(history).encode('utf-8')
        entries=[]
        for n,b in files.items():
            if isinstance(b,Path):
                with b.open('rb') as source:digest=hashlib.file_digest(source,'sha256').hexdigest()
                size=b.stat().st_size
            else:
                digest=hashlib.sha256(b).hexdigest();size=len(b)
            entries.append({'path':n,'bytes':size,'sha256':digest})
        manifest={'schema_version':1,'created_at':now(),'poet':data['poet'],
            'record_count':len(data['records']),'poem_count':len(data['poems']),'files':entries}
        files['manifest.json']=dumps(manifest).encode('utf-8')
        fd,temp_name=tempfile.mkstemp(dir=path.parent,suffix='.zip.tmp')
        os.close(fd)
        try:
            with zipfile.ZipFile(temp_name,'w',zipfile.ZIP_DEFLATED) as z:
                for name,body in files.items():
                    if isinstance(body,Path):z.write(body,name)
                    else:z.writestr(name,body)
            with open(temp_name,'r+b') as f:f.flush();os.fsync(f.fileno())
            os.replace(temp_name,path)
        finally:
            if os.path.exists(temp_name):os.unlink(temp_name)
    with path.open('rb') as source:digest=hashlib.file_digest(source,'sha256').hexdigest()
    store.execute('INSERT INTO exports(person_id,format,path,sha256,created_at) VALUES (?,?,?,?,?)',(person_id,format,str(path),digest,now()))
    return path
