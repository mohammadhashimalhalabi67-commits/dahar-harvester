"""Isolated mock-HTTP worker process for tests; the only socket target is the loopback bridge."""
import asyncio,base64,json,sys
import httpx
from harvester import worker as w
root,seed,bridge=sys.argv[1:]
def handler(request):
    with httpx.Client(trust_env=False,timeout=30) as client:
        r=client.post(bridge,json={'method':request.method,'url':str(request.url),'headers':dict(request.headers),'body':base64.b64encode(request.content).decode()})
        r.raise_for_status();data=r.json()
    return httpx.Response(data['status'],headers=data['headers'],content=base64.b64decode(data['body']))
original=httpx.AsyncClient
w.httpx.AsyncClient=lambda **kwargs:original(transport=httpx.MockTransport(handler),**kwargs)
w.public_url=lambda url:None
async def immediate(self):self.active()
w.Fetcher.wait=immediate
asyncio.run(w.run(root,seed,'test'))
