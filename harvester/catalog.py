"""Public PoetsGate directory pagination, run only on explicit all-poets action."""
import json
from urllib.parse import urljoin,urlsplit,parse_qs
from bs4 import BeautifulSoup
import httpx
from .storage import atomic,dumps,now
from .worker import Fetcher,UA,Paused
from .profiles import canonical
async def collect(store,run):
    state_path=store.path/'jobs'/run['id']/'catalog.json'
    state=json.loads(state_path.read_text('utf-8')) if state_path.exists() else {'sections':None,'section':0,'offset':0,'poets':[]}
    options=json.loads(run['options']);maximum=options.get('max_poets',20000)
    async with httpx.AsyncClient(headers={'User-Agent':UA},timeout=40,follow_redirects=False,trust_env=False) as client:
        f=Fetcher(store,run['id'],client,run['rate'],urlsplit(run['seed']).netloc)
        if state['sections'] is None:
            response,body=await f.request(run['seed'])
            if response.status_code!=200:raise ValueError('تعذر قراءة دليل الموقع')
            store.save_page(run['seed'],body,response.status_code,dict(response.headers))
            soup=BeautifulSoup(body.decode('utf-8'),'html.parser');sections={}
            for a in soup.select('a[href*="QSection_page.php"]'):
                url=urljoin(run['seed'],a['href']);p=urlsplit(url);query=parse_qs(p.query,keep_blank_values=True)
                sid=query.get('Section_ID',[''])[0]
                if p.netloc!=urlsplit(run['seed']).netloc or not sid or query.get('SectionType',[''])[0] not in ('',"''"):continue
                sections[sid]=url
            if not sections:raise ValueError('تعذر العثور على أقسام الشعراء؛ يلزم تحديث ملف الموقع')
            state['sections']=list(sections.values());atomic(state_path,dumps(state))
        while state['section']<len(state['sections']):
            url=state['sections'][state['section']]
            # Public section page sets the same session category as the normal UI.
            response,body=await f.request(url)
            if response.status_code!=200:raise ValueError('تعذر قراءة قسم الشعراء')
            store.save_page(url,body,response.status_code,dict(response.headers))
            while True:
                response,body=await f.request(urljoin(run['seed'],'GetSectionPage_jQury.php'),method='POST',
                    data={'PageStart':state['offset'],'TableSorting':'Visits'})
                if response.status_code!=200:raise ValueError('تعذر قراءة قائمة الشعراء')
                values=json.loads(body.decode('utf-8-sig'))
                if not isinstance(values,list):raise ValueError('تغير تنسيق دليل الشعراء')
                store.blob(body,'raw_html')
                for value in values:
                    ident=str(value['poet_id'])
                    if not ident.isdigit():raise ValueError('رقم شاعر غير صالح')
                    poet=canonical(urljoin(run['seed'],'poet.php?pt='+ident))
                    if poet not in state['poets']:state['poets'].append(poet)
                if len(state['poets'])>maximum:raise ValueError('دليل الشعراء تجاوز الحد المحدد؛ ارفع الحد ثم تابع')
                total=int(values[0].get('Poetscount',0)) if values else 0
                state['offset']+=20;atomic(state_path,dumps(state))
                with store.connect() as db:db.executemany('INSERT OR IGNORE INTO url_inventory VALUES (?,?,?)',[(run['id'],p,url) for p in state['poets']])
                if not values or state['offset']>=total:break
            state['section']+=1;state['offset']=0;atomic(state_path,dumps(state))
    store.execute("UPDATE crawl_runs SET status='completed',worker_pid=NULL,activity='اكتمل دليل الشعراء',updated_at=? WHERE id=?",(now(),run['id']))
