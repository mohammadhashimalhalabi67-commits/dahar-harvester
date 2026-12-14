"""Incremental XML/text/gzip sitemap iteration and durable cursor; no giant URL list."""
import fnmatch,gzip,hashlib,io,json
from pathlib import Path
from urllib.parse import urlsplit,urljoin
from xml.etree.ElementTree import iterparse
from .storage import normalize
def entries(path):
    with Path(path).open('rb') as raw:
        magic=raw.read(2);raw.seek(0)
        stream=gzip.GzipFile(fileobj=raw) if magic==b'\x1f\x8b' else raw
        buffered=io.BufferedReader(stream)
        sample=buffered.peek(1024).lstrip()
        if sample.startswith(b'<'):
            # No entity expansion or unbounded external DTD/network loading.
            if b'<!DOCTYPE' in sample.upper() or b'<!ENTITY' in sample.upper():raise ValueError('تعريفات XML الخارجية غير مسموحة')
            stack=[];root=None
            for event,node in iterparse(buffered,events=('start','end')):
                tag=node.tag.rsplit('}',1)[-1]
                if event=='start':
                    stack.append(tag)
                    if root is None:root=node
                else:
                    if tag=='loc' and node.text:
                        yield ('sitemap' if 'sitemap' in stack else 'url',node.text.strip())
                    stack.pop();node.clear()
                    if tag in ('url','sitemap') and root is not None:root.clear()
        else:
            for line in buffered:
                value=line.decode('utf-8-sig').strip()
                if value and not value.startswith('#'):yield 'url',value
async def ingest(store,run,fetcher,enqueue):
    opts=json.loads(run['options']);host=urlsplit(run['seed']).netloc
    urls=opts.get('sitemap_urls') or [urljoin(run['seed'],'/sitemap.xml')]
    for url in urls:store.execute('INSERT OR IGNORE INTO sitemap_progress(job_id,url) VALUES (?,?)',(run['id'],normalize(url)))
    while True:
        row=store.one("SELECT * FROM sitemap_progress WHERE job_id=? AND status!='done' AND status!='failed' ORDER BY rowid LIMIT 1",(run['id'],))
        if not row:return
        fetcher.active()
        if not row['path']:
            # Streams through the same resumable file engine and task/domain safeguards.
            from .large_files import download
            result=await download(fetcher,row['url'],'documents',opts,limit_override=opts.get('max_sitemap_mb',100))
            path=result['blob_path']
            store.execute("UPDATE sitemap_progress SET path=?,sha256=?,status='reading' WHERE job_id=? AND url=?",(path,result['sha256'],run['id'],row['url']))
        else:path=row['path']
        for index,(kind,url) in enumerate(entries(store.path/path),1):
            if index<=row['offset']:continue
            fetcher.active()
            try:url=normalize(urljoin(row['url'],url))
            except ValueError:continue
            if urlsplit(url).netloc!=host:continue
            if kind=='sitemap':
                if store.one('SELECT count(*) n FROM sitemap_progress WHERE job_id=?',(run['id'],))['n']>=opts.get('max_sitemaps',1000):raise ValueError('تجاوز حد خرائط الموقع المتداخلة')
                store.execute('INSERT OR IGNORE INTO sitemap_progress(job_id,url) VALUES (?,?)',(run['id'],url))
            else:
                includes=opts.get('sitemap_include',[]);excludes=opts.get('sitemap_exclude',[])
                if (not includes or any(fnmatch.fnmatch(url,v) for v in includes)) and not any(fnmatch.fnmatch(url,v) for v in excludes):
                    # Pause at the bounded frontier; the cursor still points before the deferred entry.
                    if not await enqueue(url):return
            store.execute('UPDATE sitemap_progress SET offset=? WHERE job_id=? AND url=?',(index,run['id'],row['url']))
        store.execute("UPDATE sitemap_progress SET status='done' WHERE job_id=? AND url=?",(run['id'],row['url']))
