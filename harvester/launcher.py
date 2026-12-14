"""Idempotent double-click launcher: reuse a running local application."""
import json,sys,threading,urllib.error,urllib.request,webbrowser

def main():
    url='http://127.0.0.1:8766'
    try:
        opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(url+'/api/health',timeout=2) as response:health=json.load(response)
        if health.get('application')=='Dahar Harvester':
            webbrowser.open(url)
            return
    except (OSError,ValueError,urllib.error.URLError):pass
    from .app import app
    import uvicorn
    threading.Timer(1.5,lambda:webbrowser.open(url)).start()
    uvicorn.run(app,host='127.0.0.1',port=8766,log_level='info',access_log=False)
if __name__=='__main__':main()
