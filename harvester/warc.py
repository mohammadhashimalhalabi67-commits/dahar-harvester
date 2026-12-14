"""Atomic response segments make the optional WARC layer recoverable."""
import io,os,shutil,tempfile
from datetime import datetime
from pathlib import Path
from warcio.statusandheaders import StatusAndHeaders
from warcio.warcwriter import WARCWriter
from .storage import atomic

def response_segment(store,job,page,body):
    import json
    target=store.path/'warc'/job/f'{page["id"]}.warc.gz'
    if target.exists():return target
    headers=[(k,v) for k,v in json.loads(page['headers']).items() if k.lower() not in ('content-encoding','transfer-encoding','content-length')]
    date=datetime.fromisoformat(page['fetched_at']).isoformat(timespec='seconds').replace('+00:00','Z')
    stream=io.BytesIO();writer=WARCWriter(stream,gzip=True)
    record=writer.create_warc_record(page['url'],'response',payload=io.BytesIO(body),
        http_headers=StatusAndHeaders(f'{page["http_status"]} OK',headers,protocol='HTTP/1.1'),
        warc_headers_dict={'WARC-Date':date})
    writer.write_record(record);atomic(target,stream.getvalue())
    return target

def assemble(store,job):
    folder=store.path/'warc'/job
    target=store.path/'warc'/f'{job}.warc.gz'
    fd,tmp=tempfile.mkstemp(dir=target.parent,suffix='.warc.tmp')
    try:
        with os.fdopen(fd,'wb') as out:
            for path in sorted(folder.glob('*.warc.gz'),key=lambda p:int(p.name.split('.')[0])):
                with path.open('rb') as source:shutil.copyfileobj(source,out)
            out.flush();os.fsync(out.fileno())
        os.replace(tmp,target)
    finally:
        if os.path.exists(tmp):os.unlink(tmp)
    return target
