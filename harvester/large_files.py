"""Validated, streaming HTTP Range download. Partial bytes never become completed media."""
import hashlib,json,os,re,time
from pathlib import Path
from urllib.parse import urlsplit,urljoin
import httpx
from .storage import now,normalize
from .formats import sniff
from .reliability import DEFAULTS,SafetyPause,reject
class FileSkipped(Exception):pass
async def download(fetcher,url,kind,options,limit_override=None):
    from .worker import public_url,Transient,Denied
    store=fetcher.store;job=fetcher.job;opts={**DEFAULTS,**options}
    public_url(url);robots=await fetcher.robots_for(url)
    if not robots.can_fetch(url,'DaharHarvester'):raise Denied('robots.txt disallows this URL')
    delay=robots.crawl_delay('DaharHarvester')
    if delay:fetcher.rate.rate=min(fetcher.rate.rate,1/delay)
    limit=limit_override if limit_override is not None else opts.get('max_'+('video' if kind=='video' else 'audio' if kind=='audio' else 'file')+'_mb',100)
    if opts.get('large_file_policy')=='unlimited' or url in opts.get('approved_urls',[]):limit=0
    row=store.one('SELECT * FROM download_parts WHERE url=?',(url,))
    part=store.path/(row['path'] if row else 'assets/partials/'+hashlib.sha256(url.encode()).hexdigest()+'.part')
    part.parent.mkdir(parents=True,exist_ok=True)
    offset=part.stat().st_size if part.exists() else 0
    validator=(row.get('etag') if row and not (row.get('etag') or '').startswith('W/') else None) or (row.get('last_modified') if row else None)
    if offset and not validator:offset=0
    headers={'Accept-Encoding':'identity'}
    cached=store.path/'assets/blobs'/row['sha256'] if row and row.get('sha256') else None
    if row and row['status']=='completed' and cached and cached.is_file() and opts.get('refresh_policy')=='changed':
        if row.get('etag'):headers['If-None-Match']=row['etag']
        if row.get('last_modified'):headers['If-Modified-Since']=row['last_modified']
    if offset:headers.update({'Range':f'bytes={offset}-','If-Range':validator})
    target=url
    for redirect in range(6):
        await fetcher.wait();start=time.perf_counter();downloaded=0;status=0
        try:
            async with fetcher.client.stream('GET',target,headers=headers) as response:
                status=response.status_code
                if status in (301,302,303,307,308):
                    next_url=normalize(urljoin(target,response.headers.get('location','')))
                    if urlsplit(next_url).netloc!=fetcher.host:raise Denied('Redirect leaves allowed domain')
                    target=next_url;continue
                if status==304:
                    if not cached or not cached.is_file():raise ValueError('HTTP 304 بدون ملف مكتمل محفوظ')
                    with cached.open('rb') as source:prefix=source.read(65536)
                    media=store.one('SELECT reported_mime FROM media WHERE source_url=?',(url,)) or {}
                    reported=media.get('reported_mime') or ''
                    return {'sha256':row['sha256'],'blob_path':str(cached.relative_to(store.path)).replace('\\','/'),'bytes':cached.stat().st_size,
                        'expected_size':row['expected_size'],'reported_mime':reported,'detected_mime':sniff(prefix,url,reported),'existed':True}
                if status==416:
                    if offset:
                        offset=0;headers={'Accept-Encoding':'identity'};continue
                    raise ValueError('تعذر التحقق من حجم الملف')
                if status not in (200,206):
                    from .recovery import retry_after,block_check
                    after=retry_after(response.headers.get('retry-after'))
                    fetcher.rate.observe(status,time.perf_counter()-start,after)
                    if status==403:
                        if block_check(store,job,target):raise SafetyPause('site_block')
                        raise Transient('HTTP 403',403,max(300,after))
                    if status in (408,425,429) or status>=500:raise Transient('HTTP '+str(status),status,after)
                    raise ValueError('HTTP '+str(status))
                if response.headers.get('content-encoding','identity') not in ('','identity'):raise ValueError('لا يمكن استئناف ملف بترميز نقل مضغوط؛ لم يُسجل كمكتمل')
                expected=None
                if status==206:
                    match=re.fullmatch(r'bytes (\d+)-(\d+)/(\d+)',response.headers.get('content-range',''))
                    if not match or int(match[1])!=offset:raise ValueError('استجابة Range غير متطابقة مع الجزء المحفوظ')
                    expected=int(match[3])
                    if row and row.get('etag') and response.headers.get('etag') and row['etag']!=response.headers['etag']:raise ValueError('تغير الملف أثناء الاستئناف؛ يلزم إعادة الطلب')
                else:
                    offset=0
                    if response.headers.get('content-length','').isdigit():expected=int(response.headers['content-length'])
                store.execute('UPDATE media SET expected_size=? WHERE source_url=?',(expected,url))
                if expected and limit and expected>limit*1024**2:
                    reject(store,job,url,'تجاوز حد حجم الملف')
                    raise FileSkipped('تجاوز حد حجم الملف؛ يمكن الموافقة على تنزيله من العناصر الفاشلة')
                etag=response.headers.get('etag') or (row.get('etag') if row and status==206 else None)
                modified=response.headers.get('last-modified') or (row.get('last_modified') if row and status==206 else None)
                relative=str(part.relative_to(store.path)).replace('\\','/')
                store.execute("INSERT INTO download_parts(url,path,offset,expected_size,etag,last_modified,status,updated_at) VALUES (?,?,?,?,?,?,'partial',?) ON CONFLICT(url) DO UPDATE SET expected_size=excluded.expected_size,etag=excluded.etag,last_modified=excluded.last_modified,status='partial',updated_at=excluded.updated_at",
                    (url,relative,offset,expected,etag,modified,now()))
                with part.open('ab' if offset else 'wb') as output:
                    checkpoint=0
                    async for chunk in response.aiter_bytes(chunk_size=65536):
                        fetcher.active()
                        if fetcher.budget:fetcher.budget.check(extra=len(chunk))
                        if limit and offset+downloaded+len(chunk)>limit*1024**2:raise FileSkipped('تجاوز حد حجم الملف أثناء التحميل')
                        output.write(chunk);downloaded+=len(chunk)
                        if fetcher.budget:fetcher.budget.current_bytes=downloaded
                        if downloaded-checkpoint>=1024**2:
                            output.flush();os.fsync(output.fileno());checkpoint=downloaded
                            store.execute('UPDATE download_parts SET offset=?,updated_at=? WHERE url=?',(offset+downloaded,now(),url))
                    output.flush();os.fsync(output.fileno())
                actual=part.stat().st_size
                if expected is not None and actual!=expected:raise Transient('حجم الجزء لا يطابق الحجم المتوقع')
                with part.open('rb') as source:
                    digest=hashlib.file_digest(source,'sha256').hexdigest();source.seek(0);prefix=source.read(65536)
                destination=store.path/'assets/blobs'/digest;existed=destination.exists()
                if existed:part.unlink()
                else:os.replace(part,destination)
                store.execute("UPDATE download_parts SET status='completed',offset=?,actual_size=?,sha256=?,last_error=NULL,updated_at=? WHERE url=?",(actual,actual,digest,now(),url))
                return {'sha256':digest,'blob_path':str(destination.relative_to(store.path)).replace('\\','/'),'bytes':actual,
                    'expected_size':expected,'reported_mime':response.headers.get('content-type',''),
                    'detected_mime':sniff(prefix,url,response.headers.get('content-type','')),'existed':existed}
        except (httpx.TimeoutException,httpx.NetworkError,httpx.RemoteProtocolError) as exc:
            if part.exists():store.execute("UPDATE download_parts SET offset=?,actual_size=?,last_error=?,updated_at=? WHERE url=?",(part.stat().st_size,part.stat().st_size,str(exc),now(),url))
            raise Transient(str(exc)) from exc
        except BaseException as exc:
            if part.exists():store.execute("UPDATE download_parts SET offset=?,actual_size=?,last_error=?,updated_at=? WHERE url=?",(part.stat().st_size,part.stat().st_size,str(exc),now(),url))
            raise
        finally:
            latency=time.perf_counter()-start
            store.execute('INSERT INTO fetch_events(job_id,url,status,kind,latency,bytes,rate,created_at) VALUES (?,?,?,?,?,?,?,?)',(job,target,status,'http' if status else 'connection_error',latency,downloaded,fetcher.rate.rate,now()))
            if fetcher.budget:fetcher.budget.current_bytes=0
            fetcher.persist_domain(status,latency)
    raise ValueError('حلقة تحويلات في رابط الملف')