import time
import httpx
from .storage import now,dumps
from .worker import Fetcher,Paused,Transient,Denied
from urllib.parse import urlsplit

async def benchmark(store,run):
    job=run['id'];started=time.monotonic()
    status='completed'
    async with httpx.AsyncClient(headers={'User-Agent':__import__('harvester.worker',fromlist=['UA']).UA},timeout=40,follow_redirects=False,trust_env=False) as client:
        fetch=Fetcher(store,job,client,.5,urlsplit(run['seed']).netloc)
        try:
            baseline=None
            for rate in [.5,1.,2.]:
                fetch.rate.rate=rate
                samples=[];healthy=True
                for _ in range(3):
                    started_request=time.monotonic()
                    response,body=await fetch.request(run['seed'],max_bytes=20_000_000)
                    event=store.one('SELECT * FROM fetch_events WHERE job_id=? ORDER BY id DESC LIMIT 1',(job,))
                    samples.append({'status':response.status_code,'latency':event['latency'],'bytes':len(body),'request_cycle_seconds':time.monotonic()-started_request})
                    if response.status_code!=200:healthy=False;break
                store.execute('INSERT INTO benchmarks(job_id,rate,samples,created_at) VALUES (?,?,?,?)',(job,rate,dumps(samples),now()))
                average=sum(s['latency'] for s in samples)/len(samples)
                if baseline is None:baseline=average
                if not healthy or average>max(2,baseline*2) or fetch.rate.rate<rate:
                    fetch.rate.rate=max(.1,rate/2);break
            store.execute('UPDATE crawl_runs SET rate=? WHERE id=?',(fetch.rate.rate,job))
        except (Paused,Transient,Denied) as exc:
            status='paused';store.error(job,run['seed'],'benchmark',str(exc))
    store.execute("UPDATE urls SET status='done' WHERE job_id=?",(job,))
    store.execute('UPDATE crawl_runs SET status=?,desired=?,elapsed=elapsed+?,worker_pid=NULL,activity=? WHERE id=?',
        (status,'paused',time.monotonic()-started,'Benchmark saved; use conservative rate for longer crawls',job))
