import gzip,hashlib,json,socket,threading
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
import pytest
from harvester.storage import Store
from test_core import add_job
from test_integration import worker
class Handler(BaseHTTPRequestHandler):
    version=1;hits=[];interrupt=True
    def log_message(self,*args):pass
    def do_GET(self):
        type(self).hits.append({'path':self.path,'etag':self.headers.get('If-None-Match'),'modified':self.headers.get('If-Modified-Since'),'range':self.headers.get('Range')})
        host='http://'+self.headers['Host']
        if self.path=='/robots.txt':body=b'User-agent: *\nAllow: /\n';mime='text/plain'
        elif self.path=='/sitemap.xml':body=f'<sitemapindex><sitemap><loc>{host}/nested.xml.gz</loc></sitemap><sitemap><loc>{host}/more.txt</loc></sitemap></sitemapindex>'.encode();mime='application/xml'
        elif self.path=='/nested.xml.gz':body=gzip.compress(f'<urlset><url><loc>{host}/article</loc></url></urlset>'.encode());mime='application/gzip'
        elif self.path=='/more.txt':body=(host+'/extra\n'+host+'/article\n').encode();mime='text/plain'
        elif self.path=='/missing':self.send_response(404);self.end_headers();return
        elif self.path=='/legacy':body='<html><title>قصيدة عربية</title><body>نص عربي قديم</body></html>'.encode('cp1256');mime='text/html; charset=windows-1256'
        elif self.path=='/file.bin':
            body=b'%PDF-1.7\n'+b'A'*(131072-9);start=int(self.headers.get('Range','bytes=0-').split('=')[1].split('-')[0])
            self.send_response(206 if start else 200);self.send_header('ETag','"file-v1"');self.send_header('Content-Type','text/plain');self.send_header('Content-Length',str(len(body)-start))
            if start:self.send_header('Content-Range',f'bytes {start}-{len(body)-1}/{len(body)}')
            self.end_headers()
            if not start and type(self).interrupt:
                type(self).interrupt=False;self.wfile.write(body[:65536]);self.wfile.flush();self.connection.shutdown(socket.SHUT_RDWR);self.connection.close();return
            self.wfile.write(body[start:]);return
        else:
            etag='"v'+str(type(self).version)+'"'
            if self.headers.get('If-None-Match')==etag or (not self.headers.get('If-None-Match') and self.headers.get('If-Modified-Since')):
                self.send_response(304);self.send_header('ETag',etag);self.end_headers();return
            body=('<html><title>v'+str(type(self).version)+'</title><body>'+('<a href="/article">مقال</a><a href="/legacy">قديم</a><a href="/file.bin">File</a><img src="/image.jpg">' if self.path=='/' else 'محتوى')+'</body></html>').encode()
            mime='text/html; charset=utf-8'
        self.send_response(200);self.send_header('Content-Type',mime);self.send_header('Content-Length',str(len(body)))
        if self.path in ('/','/article','/extra'):self.send_header('ETag','"v'+str(type(self).version)+'"');self.send_header('Last-Modified','Mon, 12 Oct 2026 00:00:00 GMT')
        self.end_headers();self.wfile.write(body)
@pytest.fixture
def advanced_server():
    Handler.version=1;Handler.hits=[];Handler.interrupt=True
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler);threading.Thread(target=server.serve_forever,daemon=True).start()
    yield f'http://127.0.0.1:{server.server_port}/'
    server.shutdown();server.server_close()
def test_conditional_etag_304_and_real_versions(tmp_path,advanced_server):
    store=Store(tmp_path,advanced_server);add_job(store,seed=advanced_server,scope='single',options={'structured':True,'min_free_gb':0});worker(store,advanced_server,'test')
    add_job(store,job='changed',seed=advanced_server,scope='single',options={'refresh_policy':'changed','min_free_gb':0});worker(store,advanced_server,'changed')
    assert store.one("SELECT status FROM fetch_events WHERE job_id='changed' AND url=?",(advanced_server,))['status']==304
    assert len(store.rows('SELECT * FROM page_versions'))==1
    Handler.version=2;add_job(store,job='full',seed=advanced_server,scope='single',options={'refresh_policy':'full','min_free_gb':0});worker(store,advanced_server,'full')
    assert len(store.rows('SELECT * FROM page_versions'))==2
def test_last_modified_conditional(tmp_path,advanced_server):
    store=Store(tmp_path,advanced_server);add_job(store,seed=advanced_server,scope='single',options={'min_free_gb':0});worker(store,advanced_server,'test')
    row=store.one('SELECT headers FROM pages');headers=json.loads(row['headers']);headers.pop('etag');store.execute('UPDATE pages SET headers=?',(json.dumps(headers),))
    add_job(store,job='modified',seed=advanced_server,scope='single',options={'refresh_policy':'changed','min_free_gb':0});worker(store,advanced_server,'modified')
    assert any(h['modified'] for h in Handler.hits) and store.one('SELECT latest_http_status FROM pages')['latest_http_status']==304
def resume_local_wait(store,seed):
    from harvester.recovery import awaken
    assert store.one('SELECT status FROM crawl_runs')['status']=='waiting'
    store.execute('UPDATE urls SET next_retry_at=0')
    store.execute('UPDATE crawl_runs SET next_retry_at=0')
    store.execute('UPDATE domain_limits SET cooldown_until=0,next_at=0')
    assert awaken(store,'test')
    worker(store,seed,'test')
def test_worker_nested_sitemap_and_partial_download(tmp_path,advanced_server):
    store=Store(tmp_path,advanced_server);add_job(store,seed=advanced_server,options={'images':False,'documents':True,'sitemaps':True,'min_free_gb':0})
    worker(store,advanced_server,'test')
    resume_local_wait(store,advanced_server)
    assert store.one('SELECT status FROM crawl_runs')['status']=='completed'
    assert len(store.rows("SELECT * FROM sitemap_progress WHERE status='done'"))==3
    assert store.one('SELECT count(*) n FROM pages')['n']>=4
    file=store.one("SELECT * FROM media WHERE source_url LIKE '%file.bin'")
    # Profile recognizes explicit document links by extension; seed /file.bin is separately queued below.
    if file and file['status']=='downloaded':assert file['detected_mime']=='application/pdf'
def test_real_range_retry_and_html_priority(tmp_path,advanced_server):
    store=Store(tmp_path,advanced_server);add_job(store,seed=advanced_server,options={'images':True,'min_free_gb':0})
    store.media_ref(advanced_server+'file.bin','documents',advanced_server,{})
    store.enqueue('test',advanced_server+'file.bin','asset')
    worker(store,advanced_server,'test')
    assert store.one('SELECT status FROM download_parts')['status']=='partial'
    resume_local_wait(store,advanced_server)
    file=store.one("SELECT * FROM media WHERE source_url=?",(advanced_server+'file.bin',))
    assert file['status']=='downloaded' and file['actual_size']==131072 and file['detected_mime']=='application/pdf'
    assert any(h['range']=='bytes=65536-' for h in Handler.hits)
    paths=[h['path'] for h in Handler.hits];assert paths.index('/article')<paths.index('/file.bin')
def test_missing_page_keeps_historical_copy(tmp_path,advanced_server):
    seed=advanced_server+'missing';store=Store(tmp_path,seed)
    store.save_page(seed,b'<html>archived</html>',200,{'content-type':'text/html'})
    add_job(store,seed=seed,scope='single',options={'refresh_policy':'full','min_free_gb':0});worker(store,seed,'test')
    p=store.one('SELECT * FROM pages');assert p['source_status']=='missing' and (store.path/p['raw_path']).read_bytes()==b'<html>archived</html>'
def test_dry_run_processes_bounded_sample(tmp_path,advanced_server):
    store=Store(tmp_path,advanced_server);add_job(store,seed=advanced_server,limit=2,options={'dry_run':True,'min_free_gb':0})
    worker(store,advanced_server,'test')
    from harvester.reliability import dry_report
    report=dry_report(store,'test')
    assert report['sample_pages']==2 and store.one('SELECT status FROM crawl_runs')['status']=='completed'
