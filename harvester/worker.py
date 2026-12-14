"""One isolated Crawlee process per job. SQLite checkpoints recover stale queue leases."""
import asyncio,io,ipaddress,json,os,socket,sys,time,uuid
from datetime import timedelta
from pathlib import Path
from urllib.parse import urlsplit,urljoin
import httpx
from bs4 import BeautifulSoup
from protego import Protego
from crawlee import Request
from crawlee.configuration import Configuration
from crawlee.crawlers import BasicCrawler
from crawlee.storage_clients import FileSystemStorageClient
from crawlee.storages import RequestQueue
from crawlee import ConcurrencySettings
from .storage import Store,now,dumps,atomic,normalize
from .profiles import load_profile,canonical,assets,EXT_TYPES,identity
from .reliability import Budget,DEFAULTS,SafetyPause,pause,reject,trap_reason,domain_row
from .formats import decode_html

if __name__=='__main__':sys.modules['harvester.worker']=sys.modules[__name__]
UA='DaharHarvester/0.3 (local research archive; conservative public crawling)'
class Paused(SafetyPause):pass
class Transient(Exception):
    def __init__(self,message,status=0,retry_after=0):
        super().__init__(message);self.status=status;self.retry_after=retry_after
class Denied(Exception):pass

def public_url(url):
    p=urlsplit(normalize(url))
    if os.environ.get('DAHAR_ALLOW_LOCAL_TEST')=='1':return
    try:addresses=socket.getaddrinfo(p.hostname,p.port or (443 if p.scheme=='https' else 80),type=socket.SOCK_STREAM)
    except socket.gaierror as exc:raise Transient('DNS: '+str(exc)) from exc
    for item in addresses:
        if not ipaddress.ip_address(item[4][0]).is_global:
            raise ValueError('Only public website addresses can be harvested.')

class RateControl:
    def __init__(self,rate,adaptive=False,max_rate=1.0,increase_every=20,increase_factor=1.35,latency_limit=1.5):
        self.min_rate=.1
        self.rate=min(3,max(self.min_rate,rate))
        self.adaptive=bool(adaptive)
        self.max_rate=max(self.rate,min(3,max(self.min_rate,float(max_rate)))) if self.adaptive else self.rate
        self.increase_every=max(5,int(increase_every))
        self.increase_factor=max(1.05,float(increase_factor))
        self.latency_limit=max(.3,float(latency_limit))
        self.next=0.;self.latencies=[];self.blocked403=0;self.blocked429=0
        self.success_streak=0;self.slow_streak=0;self.last_increase=time.monotonic();self.last_change=None
    def backoff(self,delay=0,factor=.5):
        old=self.rate
        self.rate=max(self.min_rate,self.rate*factor)
        self.success_streak=0;self.slow_streak=0
        self.next=max(self.next,time.monotonic()+max(0,float(delay or 0)))
        return old,self.rate
    def observe(self,status,latency,retry_after=None):
        self.latencies.append(latency)
        self.latencies=self.latencies[-20:]
        retry_after=float(retry_after or 0)
        change=None;self.last_change=None
        healthy=status in (200,206,304)
        if status==403:
            self.blocked403+=1
            # Reduce request rate immediately. The durable recovery scheduler below owns
            # the 403 retry wait/site-block pause, so do not duplicate a 5-minute sleep here.
            old,new=self.backoff(0,.5);change=('backoff_403',old,new)
        elif status==429:
            self.blocked429+=1
            delay=max(min(3600,30*2**min(10,self.blocked429-1)),retry_after)
            old,new=self.backoff(delay,.5);change=('backoff_429',old,new)
        elif status in (408,425):
            old,new=self.backoff(max(10,retry_after),.5);change=('backoff_transient',old,new)
        elif status>=500:
            old,new=self.backoff(max(5,retry_after),.5);change=('backoff_5xx',old,new)
        elif healthy:
            # Treat latency as sustained only when requests are actually slow in sequence.
            # A single extreme outlier must not poison a rolling average and trigger repeated backoffs.
            slow_now=latency>self.latency_limit
            if slow_now:
                self.success_streak=0;self.slow_streak+=1
                if self.slow_streak>=3:
                    old,new=self.backoff(0,.75);change=('backoff_sustained_latency',old,new)
            else:
                self.slow_streak=0;self.success_streak+=1
                if self.adaptive and self.rate<self.max_rate and self.success_streak>=self.increase_every and time.monotonic()-self.last_increase>=20:
                    old=self.rate
                    self.rate=min(self.max_rate,max(self.rate+.05,self.rate*self.increase_factor))
                    self.success_streak=0;self.last_increase=time.monotonic()
                    change=('increase',old,self.rate)
        else:
            self.success_streak=0;self.slow_streak=0
        self.last_change=change
        return False # Domain blocking is evaluated across distinct URLs in SQLite.

class Fetcher:
    def __init__(self,store,job,client,rate,host,adaptive=False,max_rate=1.0,increase_every=20,increase_factor=1.35,latency_limit=1.5):
        self.store=store;self.job=job;self.client=client;self.host=host;self.robots={};self.budget=None;self.throttler=None
        self.rate=RateControl(rate,adaptive,max_rate,increase_every,increase_factor,latency_limit)
        row=domain_row(store,host,rate)
        persisted=float(row['rate'] or rate)
        if self.rate.adaptive and float(row['cooldown_until'] or 0)<=time.time():
            self.rate.rate=min(self.rate.max_rate,max(self.rate.rate,persisted))
        else:
            self.rate.rate=min(self.rate.rate,persisted)
    def persist_domain(self,status,latency):
        if self.throttler:
            if status==429:self.throttler.record_domain_delay('https://'+self.host,retry_after=timedelta(seconds=max(30,self.rate.next-time.monotonic())))
            elif status in (200,206,304):self.throttler.record_success('https://'+self.host)
        cooldown=time.time()+max(0,self.rate.next-time.monotonic())
        self.store.execute('UPDATE domain_limits SET rate=?,cooldown_until=max(cooldown_until,?),blocked403=?,blocked429=? WHERE domain=?',
            (self.rate.rate,cooldown,self.rate.blocked403,self.rate.blocked429,self.host))
    def active(self):
        if self.budget:self.budget.check()
        supervisor = os.environ.get('DAHAR_SUPERVISOR_PID')
        if supervisor:
            import psutil
            if not psutil.pid_exists(int(supervisor)):
                self.store.execute("UPDATE crawl_runs SET desired='paused' WHERE id=?", (self.job,))
        row=self.store.one('SELECT desired FROM crawl_runs WHERE id=?',(self.job,))
        if row and row['desired']!='running':raise Paused()
    async def wait(self):
        row=domain_row(self.store,self.host,self.rate.rate)
        self.rate.next=max(self.rate.next,time.monotonic()+max(0,max(row['next_at'],row['cooldown_until'])-time.time()))
        while time.monotonic()<self.rate.next:
            self.active();await asyncio.sleep(min(.2,self.rate.next-time.monotonic()))
        self.active()
        self.rate.next=time.monotonic()+1/self.rate.rate
        self.store.execute('UPDATE domain_limits SET next_at=? WHERE domain=?',(time.time()+1/self.rate.rate,self.host))
    async def robots_for(self,url):
        origin=urlsplit(url)
        origin=f'{origin.scheme}://{origin.netloc}'
        if origin not in self.robots:
            response,body=await self.request(origin+'/robots.txt',check_robots=False,max_bytes=1_000_000)
            if response.status_code in (404,410):rules=''
            elif response.status_code!=200:raise Denied('robots.txt unavailable; crawl paused')
            else:rules=body.decode('utf-8','replace')
            self.robots[origin]=Protego.parse(rules)
            self.store.execute('INSERT OR REPLACE INTO profiles(name,configuration) VALUES (?,?)',('robots:'+origin,rules))
        return self.robots[origin]
    async def request(self,url,method='GET',data=None,check_robots=True,max_bytes=50_000_000,headers=None):
        public_url(url)
        if check_robots:
            robots=await self.robots_for(url)
            if not robots.can_fetch(url,'DaharHarvester'):
                raise Denied('robots.txt disallows this URL')
            crawl_delay=robots.crawl_delay('DaharHarvester')
            if crawl_delay:
                robots_cap=max(self.rate.min_rate,1/crawl_delay)
                self.rate.max_rate=min(self.rate.max_rate,robots_cap)
                self.rate.rate=min(self.rate.rate,robots_cap)
                if self.throttler:self.throttler.set_crawl_delay(url,max(1,__import__('math').ceil(crawl_delay)))
        for redirect in range(6):
            await self.wait()
            start=time.perf_counter();length=0;chunks=[]
            self.store.execute('UPDATE crawl_runs SET activity=?,rate=?,updated_at=? WHERE id=?',(method+' '+url,self.rate.rate,now(),self.job))
            try:
                async with self.client.stream(method,url,data=data,headers=headers) as response:
                    async for chunk in response.aiter_bytes(chunk_size=65536):
                        self.active()
                        if self.budget:self.budget.check(extra=len(chunk));self.budget.current_bytes=length+len(chunk)
                        length+=len(chunk)
                        if length>max_bytes:raise ValueError('Response exceeds selected download size limit')
                        chunks.append(chunk)
                body=b''.join(chunks);latency=time.perf_counter()-start
            except SafetyPause:
                self.store.execute('INSERT INTO fetch_events(job_id,url,status,kind,latency,bytes,rate,created_at) VALUES (?,?,?,?,?,?,?,?)',(self.job,url,response.status_code if 'response' in locals() else 0,'budget',time.perf_counter()-start,length,self.rate.rate,now()))
                if self.budget:self.budget.current_bytes=0
                raise
            except (httpx.TimeoutException,httpx.NetworkError,httpx.RemoteProtocolError) as exc:
                kind='timeout' if isinstance(exc,httpx.TimeoutException) else 'connection_error'
                self.store.execute('INSERT INTO fetch_events(job_id,url,status,kind,latency,bytes,rate,created_at) VALUES (?,?,?,?,?,?,?,?)',
                    (self.job,url,0,kind,time.perf_counter()-start,length,self.rate.rate,now()))
                if self.budget:self.budget.current_bytes=0
                self.store.error(self.job,url,kind,exc)
                old,new=self.rate.backoff(10,.5)
                self.persist_domain(0,time.perf_counter()-start)
                self.store.log(f'{self.job} adaptive-rate backoff_network {old:.3f}->{new:.3f} rps')
                raise Transient(str(exc)) from exc
            self.store.execute('INSERT INTO fetch_events(job_id,url,status,kind,latency,bytes,rate,created_at) VALUES (?,?,?,?,?,?,?,?)',
                (self.job,url,response.status_code,'http',latency,length,self.rate.rate,now()))
            self.store.log(f'{self.job} {response.status_code} {url} bytes={length} latency={latency:.3f} rate={self.rate.rate}')
            if self.budget:self.budget.current_bytes=0
            after=response.headers.get('retry-after')
            try:after=float(after) if after else 0
            except ValueError:
                from email.utils import parsedate_to_datetime
                from datetime import datetime,timezone
                try:after=max(0,(parsedate_to_datetime(after)-datetime.now(timezone.utc)).total_seconds())
                except Exception:after=30
            self.rate.observe(response.status_code,latency,after);change=self.rate.last_change;self.persist_domain(response.status_code,latency)
            if change:
                reason,old,new=change
                self.store.log(f'{self.job} adaptive-rate {reason} {old:.3f}->{new:.3f} rps')
                self.store.execute('UPDATE crawl_runs SET rate=?,activity=?,updated_at=? WHERE id=?',(new,'adaptive '+reason,now(),self.job))
            if response.status_code==403:
                from .recovery import block_check
                if block_check(self.store,self.job,url):raise Paused('site_block')
                raise Transient('HTTP 403',403,max(300,after))
            if response.status_code in (301,302,303,307,308):
                target=normalize(urljoin(url,response.headers.get('location','')))
                if urlsplit(target).netloc!=self.host:raise Denied('Redirect leaves allowed domain')
                if check_robots and not (await self.robots_for(target)).can_fetch(target,'DaharHarvester'):
                    raise Denied('Redirect disallowed by robots.txt')
                url=target
                if response.status_code==303:method='GET';data=None
                continue
            if response.status_code in (408,425,429) or response.status_code>=500:
                raise Transient(f'HTTP {response.status_code}',response.status_code,after)
            return response,body
        raise ValueError('Too many redirects')

def metadata(body,kind):
    result={}
    try:
        if kind=='images':
            from PIL import Image
            with Image.open(io.BytesIO(body)) as image:result={'width':image.width,'height':image.height}
        elif kind=='audio':
            import wave
            with wave.open(io.BytesIO(body),'rb') as audio:
                result={'duration':audio.getnframes()/audio.getframerate()}
    except Exception:pass
    return result

async def run(root,seed,job):
    store=Store(root,seed);run=store.one('SELECT * FROM crawl_runs WHERE id=?',(job,))
    options={**DEFAULTS,**json.loads(run['options'])};profile=load_profile(run['profile'],seed)
    from .poet_workflow import known,source_id,exclude_job,root_context
    if profile.name=='poetsgate' and known(store,source_id(seed)):
        exclude_job(store,job);return
    options['refresh_policy']='full' if options.get('refresh') else options['refresh_policy']
    budget=Budget(store,run,options)
    atomic(store.path/'profile.yaml',__import__('yaml').safe_dump(profile.config,allow_unicode=True))
    start=time.monotonic()
    if options.get('catalog'):
        from .catalog import collect
        store.execute("UPDATE crawl_runs SET worker_pid=? WHERE id=?",(os.getpid(),job))
        try:await collect(store,run)
        except Paused:
            state=store.one('SELECT desired FROM crawl_runs WHERE id=?',(job,))
            store.execute('UPDATE crawl_runs SET status=?,worker_pid=NULL WHERE id=?',(state['desired'],job))
        return
    if options.get('benchmark'):
        from .benchmarks import benchmark
        await benchmark(store,run)
        return
    store.execute("UPDATE urls SET status='pending' WHERE job_id=? AND status='processing'",(job,))
    store.execute("UPDATE crawl_runs SET status='running',worker_pid=?,updated_at=? WHERE id=?",(os.getpid(),now(),job))
    # A named persisted Crawlee queue per execution avoids stale process leases after a hard kill.
    # Durable SQLite URL checkpoints rehydrate only unfinished requests into the next execution.
    config=Configuration(storage_dir=str(store.path/'jobs'/job),purge_on_start=False)
    queue=await RequestQueue.open(name=f'{job}-{uuid.uuid4().hex}',configuration=config,storage_client=FileSystemStorageClient())
    # Fetcher owns all single-domain pacing, 429 backoff and robots crawl-delay.
    # Using a second domain-throttling request manager caused 40-60s idle gaps between healthy request bursts.
    throttler=None
    crawler=BasicCrawler(configuration=config,request_manager=queue,storage_client=FileSystemStorageClient(),
        concurrency_settings=ConcurrencySettings(min_concurrency=1,max_concurrency=options['max_concurrency'],desired_concurrency=1),
        use_session_pool=False,retry_on_blocked=False,max_request_retries=0,
        request_handler_timeout=timedelta(minutes=65),configure_logging=False)
    def priority(row):
        media=store.one('SELECT type FROM media WHERE source_url=?',(row['url'],)) if row['kind']=='asset' else None
        kind=media['type'] if media else row['kind']
        return options['priorities'].index(kind) if kind in options['priorities'] else 99
    async def enqueue(url,kind='page',depth=0):
        url=canonical(url) if profile.name=='poetsgate' and kind=='page' else normalize(url)
        if urlsplit(url).netloc!=urlsplit(seed).netloc:return True
        if kind=='asset' and profile.name=='poetsgate' and '/rnd_img_code/' in urlsplit(url).path.lower():
            reject(store,job,url,'صورة تحقق مؤقتة من بوابة الشعراء');return True
        if any(x.lower() in url.lower() for x in profile.config.get('exclusions',[])):reject(store,job,url,'مستبعد بملف الموقع');return True
        if store.one('SELECT url FROM urls WHERE job_id=? AND url=?',(job,url)):return True
        reason=trap_reason(store,job,url,options)
        if reason:reject(store,job,url,reason);return True
        if not budget.frontier(url):return False
        if store.enqueue(job,url,kind,depth):
            if kind=='asset' and options['priorities'][0]=='page':return True
            row={'url':url,'kind':kind}
            await queue.add_request(Request.from_url(url,user_data={'kind':kind,'depth':depth}),forefront=priority(row)==0);return True
        reject(store,job,url,'بلغت المهمة حد الصفحات أو الوسائط',True);return False
    for row in sorted(store.rows("SELECT * FROM urls WHERE job_id=? AND status='pending'",(job,)),key=priority):
        if row['kind']=='asset' and options['priorities'][0]=='page':continue
        await queue.add_request(Request.from_url(row['url'],user_data={'kind':row['kind'],'depth':row['depth']}))
    async with httpx.AsyncClient(headers={'User-Agent':UA},timeout=40,follow_redirects=False,trust_env=False) as client:
        fetcher=Fetcher(store,job,client,run['rate'],urlsplit(seed).netloc,
            adaptive=options.get('adaptive_rate',False),max_rate=options.get('adaptive_max_rate',run['rate']),
            increase_every=options.get('adaptive_increase_every',20),increase_factor=options.get('adaptive_increase_factor',1.35),
            latency_limit=options.get('adaptive_latency_limit',1.5));fetcher.budget=budget;fetcher.throttler=throttler
        if options.get('sitemaps'):
            from .sitemaps import ingest
            await ingest(store,run,fetcher,enqueue)
        @crawler.router.default_handler
        async def process(context):
            url=context.request.url;kind=context.request.user_data.get('kind','page');depth=context.request.user_data.get('depth',0)
            state=store.one('SELECT * FROM urls WHERE job_id=? AND url=?',(job,url))
            if not state or state['status'] not in ('pending','processing'):return
            try:
                fetcher.active()
                store.execute("UPDATE urls SET status='processing',last_attempt=? WHERE job_id=? AND url=?",(now(),job,url))
                if kind=='page':
                    cached=store.one('SELECT * FROM pages WHERE url=? AND http_status=200',(url,))
                    if cached and options['refresh_policy']=='new':
                        body=(store.path/cached['raw_path']).read_bytes();page=cached
                        store.execute('UPDATE crawl_runs SET duplicates_prevented=duplicates_prevented+1 WHERE id=?',(job,))
                    else:
                        validators={}
                        if cached and options['refresh_policy']=='changed':
                            old_headers=json.loads(cached['headers'])
                            if old_headers.get('etag'):validators['If-None-Match']=old_headers['etag']
                            if old_headers.get('last-modified'):validators['If-Modified-Since']=old_headers['last-modified']
                        response,body=await fetcher.request(url,max_bytes=20_000_000,headers=validators)
                        page=store.save_page(url,body,response.status_code,dict(response.headers),str(response.url),job_id=job,profile_name=profile.name,profile_version=profile.config.get('profile_version',1))
                        if response.status_code==304:body=(store.path/page['raw_path']).read_bytes()
                        if response.status_code not in (200,304):
                            store.error(job,url,'http',f'HTTP {response.status_code}')
                            store.execute('UPDATE crawl_runs SET consecutive_errors=consecutive_errors+1 WHERE id=?',(job,))
                            store.execute("UPDATE urls SET status='failed',last_error=? WHERE job_id=? AND url=?",(f'HTTP {response.status_code}',job,url));return
                    mime=page.get('detected_mime') or page['mime'].split(';')[0]
                    if mime not in ('text/html','application/xhtml+xml'):
                        store.execute("UPDATE urls SET status='skipped',last_error='Non-HTML page' WHERE job_id=? AND url=?",(job,url));return
                    soup=BeautifulSoup(decode_html(body,page['mime'])[0],'html.parser')
                    root_saved=None
                    root_parsed=profile.parse(soup,url) if profile.name=='poetsgate' and identity(url,'poet') else None
                    if root_parsed and root_parsed['type']=='collection':
                        exclude_job(store,job,root_parsed['collection'])
                        crawler.stop('Thematic collection excluded before discovery');return
                    if root_parsed and run['mode']!='archive' and options.get('structured',True):
                        root_saved=store.save_item(root_parsed,page,job_id=job,profile_name=profile.name,profile_version=profile.config.get('profile_version',1))
                    if profile.hook and hasattr(profile.hook,'enrich'):
                        inventory=store.path/'jobs'/job/('inventory-'+__import__('hashlib').sha256(url.encode()).hexdigest()+'.json')
                        if inventory.exists() and options['refresh_policy']=='new':
                            target=soup.select_one('#AllDivCat')
                            if target:
                                for link in json.loads(inventory.read_text('utf-8')):
                                    tag=soup.new_tag('a',href=link);target.append(tag)
                        else:
                            prior=store.rows('SELECT DISTINCT url FROM url_inventory WHERE source_page=?',(url,)) if cached and options['refresh_policy']=='new' else []
                            target=soup.select_one('#AllDivCat')
                            if prior and target:
                                for link in prior:target.append(soup.new_tag('a',href=link['url']))
                            else:await profile.hook.enrich(soup,url,fetcher.request,store,job)
                            atomic(inventory,dumps(profile.discover(soup,url,run['scope'])))
                    links=profile.discover(soup,url,run['scope'])
                    atomic(store.path/'jobs'/job/('discovered-'+str(page['id'])+'.json'),dumps(links))
                    with store.connect() as db:
                        db.executemany('INSERT OR IGNORE INTO url_inventory VALUES (?,?,?)',[(job,link,url) for link in links])
                    page_links=[link for link in links if Path(urlsplit(link).path).suffix.lower() not in EXT_TYPES] if run['scope']!='single' else []
                    remaining=max(0,run['max_pages']-store.one("SELECT count(*) n FROM urls WHERE job_id=? AND kind='page'",(job,))['n'])
                    selected=[];added=0
                    for link in page_links:
                        if store.one('SELECT url FROM urls WHERE job_id=? AND url=?',(job,link)):continue
                        reason=trap_reason(store,job,link,options)
                        if reason:reject(store,job,link,reason);continue
                        if added>=remaining:reject(store,job,link,'بلغت المهمة حد الصفحات أو الوسائط',True);continue
                        selected.append(link);added+=1
                    for link in reversed(selected) if options['priorities'][0]=='page' else selected:await enqueue(link,'page',depth+1)
                    item=None
                    if run['mode']!='archive' and options.get('structured',True):
                        parsed=root_parsed or profile.parse(soup,url)
                        if parsed and parsed['type']=='poem':
                            context_poet=root_context(store,job,url)
                            if context_poet:parsed['poet_context']=context_poet
                        if root_saved:item=root_saved
                        elif parsed:item=store.save_item(parsed,page,job_id=job,profile_name=profile.name,profile_version=profile.config.get('profile_version',1))
                        else:store.execute("UPDATE pages SET extraction_status='profile_not_configured' WHERE id=?",(page['id'],))
                    if not options.get('scan') and not options.get('dry_run'):
                        # Preserve every discovered media reference, but commit the page's
                        # metadata as one SQLite transaction instead of ~3-4 commits per asset.
                        queued_assets=[]
                        with store.transaction():
                            for link,asset_kind,meta in assets(soup,url):
                                row=store.media_ref(link,asset_kind,url,meta)
                                if asset_kind=='embed' or urlsplit(link).netloc!=urlsplit(seed).netloc:
                                    store.execute("UPDATE media SET status='external_reference' WHERE id=?",(row['id'],));continue
                                if options.get(asset_kind,False):queued_assets.append((link,depth))
                        # Network/request-queue awaits stay outside the DB transaction.
                        for link,asset_depth in queued_assets:
                            await enqueue(link,'asset',asset_depth)
                    if options.get('warc'):
                        from .warc import response_segment
                        response_segment(store,job,page,body)
                else:
                    media=store.one('SELECT * FROM media WHERE source_url=?',(url,))
                    if media and media['status']=='downloaded' and options['refresh_policy']=='new':
                        store.execute('UPDATE crawl_runs SET duplicates_prevented=duplicates_prevented+1 WHERE id=?',(job,))
                    else:
                        from .large_files import download
                        result=await download(fetcher,url,media['type'],options)
                        meta={**json.loads(media['metadata'])}
                        try:
                            if result['detected_mime'].startswith('image/'):
                                from PIL import Image
                                with Image.open(store.path/result['blob_path']) as image:meta.update({'width':image.width,'height':image.height})
                            elif result['detected_mime'] in ('audio/wav','audio/x-wav','audio/wave','audio/vnd.wave'):
                                import wave
                                with wave.open(str(store.path/result['blob_path']),'rb') as audio:
                                    meta['duration']=audio.getnframes()/audio.getframerate()
                        except Exception:pass
                        store.execute("UPDATE media SET mime=?,reported_mime=?,detected_mime=?,bytes=?,actual_size=?,expected_size=?,sha256=?,blob_path=?,metadata=?,status='downloaded',retrieved_at=? WHERE id=?",
                            (result['detected_mime'],result['reported_mime'],result['detected_mime'],result['bytes'],result['bytes'],result['expected_size'],result['sha256'],result['blob_path'],dumps(meta),now(),media['id']))
                        if result['existed']:store.execute('UPDATE crawl_runs SET duplicates_prevented=duplicates_prevented+1 WHERE id=?',(job,))
                store.execute("UPDATE urls SET status='done',last_error=NULL WHERE job_id=? AND url=?",(job,url))
                store.execute('UPDATE crawl_runs SET consecutive_errors=0,checkpoint_at=?,last_success=? WHERE id=?',(now(),now(),job))
                if store.one("SELECT count(*) n FROM urls WHERE job_id=? AND status='done'",(job,))['n']%25==0:store.checkpoint()
            except SafetyPause:
                store.execute("UPDATE urls SET status='pending' WHERE job_id=? AND url=?",(job,url))
                crawler.stop('Pause requested')
            except Transient as exc:
                from .recovery import schedule
                reason,terminal,wake=schedule(store,job,url,exc,options)
                store.error(job,url,'transient',exc)
                if not terminal and reason in ('network_wait','rate_limit_wait'):crawler.stop('Durable automatic wait')
            except __import__('harvester.large_files',fromlist=['FileSkipped']).FileSkipped as exc:
                store.execute("UPDATE urls SET status='skipped',last_error=? WHERE job_id=? AND url=?",(str(exc),job,url))
                store.execute("UPDATE media SET status='oversize' WHERE source_url=?",(url,))
                store.error(job,url,'file_policy',exc)
            except Denied as exc:
                store.execute("UPDATE urls SET status='skipped',last_error=? WHERE job_id=? AND url=?",(str(exc),job,url))
                store.error(job,url,'scope_or_robots',exc)
            except Exception as exc:
                store.execute("UPDATE urls SET status='failed',last_error=? WHERE job_id=? AND url=?",(str(exc),job,url))
                store.error(job,url,'processing',exc)
                store.execute('UPDATE crawl_runs SET consecutive_errors=consecutive_errors+1 WHERE id=?',(job,))
        async def watch():
            while True:
                await asyncio.sleep(.2)
                supervisor = os.environ.get('DAHAR_SUPERVISOR_PID')
                if supervisor:
                    import psutil
                    if not psutil.pid_exists(int(supervisor)):
                        store.execute("UPDATE crawl_runs SET desired='paused' WHERE id=?", (job,))
                try:budget.check()
                except SafetyPause:
                    crawler.stop('Safety budget requested');return
                state=store.one('SELECT desired FROM crawl_runs WHERE id=?',(job,))
                if state['desired']!='running':
                    crawler.stop('Safe stop requested');return
        watcher=asyncio.create_task(watch())
        try:
            await crawler.run()
            if store.one('SELECT desired FROM crawl_runs WHERE id=?',(job,))['desired']=='running':
                pending=sorted(store.rows("SELECT * FROM urls WHERE job_id=? AND kind='asset' AND status='pending'",(job,)),key=priority)
                for row in pending:await queue.add_request(Request.from_url(row['url'],user_data={'kind':'asset','depth':row['depth']}))
                if pending:await crawler.run()
        finally:
            watcher.cancel()
            try:await watcher
            except asyncio.CancelledError:pass
    if store.one('SELECT status FROM crawl_runs WHERE id=?',(job,))['status']=='skipped_collection':return
    if options.get('warc'):
        from .warc import assemble
        assemble(store,job)
    from .recovery import finish_wait
    finish_wait(store,job)
    try:budget.check()
    except SafetyPause:pass
    deferred=store.one('SELECT count(*) n FROM frontier_rejections WHERE job_id=? AND deferred=1',(job,))['n']
    if deferred and not options.get('scan') and not options.get('dry_run'):
        store.execute("UPDATE crawl_runs SET desired='paused',pause_reason='resource_limit',activity='بلغت المهمة حد قائمة الصفحات؛ الروابط المؤجلة محفوظة' WHERE id=?",(job,))
    state=store.one('SELECT desired FROM crawl_runs WHERE id=?',(job,))
    failed=store.one("SELECT count(*) n FROM urls WHERE job_id=? AND status='failed'",(job,))['n']
    status=state['desired'] if state['desired']!='running' else ('completed_with_errors' if failed else 'completed')
    store.execute('UPDATE crawl_runs SET status=?,worker_pid=NULL,elapsed=elapsed+?,updated_at=?,activity=? WHERE id=?',
        (status,time.monotonic()-start,now(),store.one('SELECT pause_reason FROM crawl_runs WHERE id=?',(job,))['pause_reason'] or 'تم حفظ موضع المهمة',job))
    store.checkpoint()
    store.log(f'{job} {status}')
if __name__=='__main__':
    root,seed,job=sys.argv[1:4]
    try:asyncio.run(run(root,seed,job))
    except BaseException as exc:
        store=Store(root,seed);store.error(job,seed,'worker',repr(exc))
        store.execute("UPDATE crawl_runs SET status='interrupted',desired='paused',worker_pid=NULL,pause_reason=? WHERE id=?",('db_safety' if isinstance(exc,__import__('sqlite3').DatabaseError) else 'internal_safety',job))
        raise
