import json,os,subprocess,sys,threading,time
from pathlib import Path
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
import pytest
from harvester.storage import Store
from test_core import add_job

class FixtureHandler(BaseHTTPRequestHandler):
    hits=[]
    def log_message(self,*args):pass
    def do_GET(self):
        self.__class__.hits.append(self.path)
        if self.path=='/robots.txt':body=b'User-agent: *\nDisallow: /blocked\n';mime='text/plain'
        elif self.path=='/a.jpg':body=b'same physical asset';mime='image/jpeg'
        elif self.path=='/b.jpg':body=b'same physical asset';mime='image/jpeg'
        elif self.path=='/':
            body=b'<html><title>Generic</title><a href="/second">Next</a><a href="/blocked">Blocked</a><img src="/a.jpg"><img src="/b.jpg"></html>';mime='text/html; charset=utf-8'
        elif self.path=='/second':body=b'<html><p>Second page</p><img src="/a.jpg"></html>';mime='text/html; charset=utf-8'
        else:self.send_response(404);self.end_headers();return
        self.send_response(200);self.send_header('Content-Type',mime);self.end_headers();self.wfile.write(body)
@pytest.fixture
def server():
    FixtureHandler.hits=[]
    s=ThreadingHTTPServer(('127.0.0.1',0),FixtureHandler)
    t=threading.Thread(target=s.serve_forever,daemon=True);t.start()
    yield f'http://127.0.0.1:{s.server_port}/'
    s.shutdown();s.server_close()
def worker(store,seed,job,timeout=80):
    env=dict(os.environ);env['DAHAR_ALLOW_LOCAL_TEST']='1';env.pop('DAHAR_SUPERVISOR_PID',None)
    p=subprocess.run([sys.executable,'-X','utf8','-m','harvester.worker',str(store.path.parent),seed,job],
        cwd=Path(__file__).resolve().parents[1],env=env,capture_output=True,text=True,encoding='utf-8',timeout=timeout)
    assert p.returncode==0,p.stdout+p.stderr
def test_generic_real_worker_robots_assets_dedupe(tmp_path,server):
    store=Store(tmp_path,server);add_job(store,seed=server)
    worker(store,server,'test')
    assert store.one('SELECT status FROM crawl_runs')['status']=='completed'
    assert store.one("SELECT count(*) n FROM pages")['n']==2
    assert '/blocked' not in FixtureHandler.hits
    assert len(store.rows("SELECT * FROM urls WHERE status='skipped'"))==1
    assert len(store.rows("SELECT * FROM media WHERE status='downloaded'"))==2
    assert len(list((store.path/'assets/blobs').iterdir()))==1
    assert len(store.rows('SELECT * FROM media_refs'))==3
    assert store.one('PRAGMA integrity_check')['integrity_check']=='ok'
    before=len(FixtureHandler.hits)
    add_job(store,job='second',seed=server)
    worker(store,server,'second')
    assert FixtureHandler.hits.count('/a.jpg')==1
    assert FixtureHandler.hits.count('/b.jpg')==1
    assert store.one("SELECT duplicates_prevented FROM crawl_runs WHERE id='second'")['duplicates_prevented']>=4
def test_single_scope(tmp_path,server):
    store=Store(tmp_path,server);add_job(store,seed=server,scope='single',options={'structured':True})
    worker(store,server,'test')
    assert store.one('SELECT count(*) n FROM pages')['n']==1
    assert '/second' not in FixtureHandler.hits
@pytest.mark.parametrize('pause_state',['paused','stopped'])
def test_paused_worker_recovery(tmp_path,server,pause_state):
    store=Store(tmp_path,server);add_job(store,seed=server)
    store.execute("UPDATE crawl_runs SET desired=?",(pause_state,))
    worker(store,server,'test')
    assert store.one('SELECT status FROM crawl_runs')['status']==pause_state
    assert store.one('SELECT status FROM urls')['status']=='pending'
    store.execute("UPDATE crawl_runs SET desired='running'")
    worker(store,server,'test')
    assert store.one('SELECT status FROM crawl_runs')['status']=='completed'
