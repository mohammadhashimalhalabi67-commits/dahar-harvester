"""Configuration-driven DOM adapters; optional named local Python hooks."""
import importlib, re, unicodedata
from pathlib import Path
from urllib.parse import urljoin, urlsplit, parse_qs
import yaml
from bs4 import BeautifulSoup
from .storage import normalize

PROFILE_DIR=Path(__file__).resolve().parent.parent/'profiles'

def arabic_search(text):
    text=unicodedata.normalize('NFKC',text)
    return ''.join(c for c in text if not unicodedata.combining(c)).replace('ـ','').replace('أ','ا').replace('إ','ا').replace('آ','ا')

def identity(url,kind):
    p=urlsplit(url)
    q=parse_qs(p.query)
    key='pt' if kind=='poet' else 'pm'
    if key in q:return q[key][0]
    if 'id' in q and kind.lower() in p.path.lower():return q['id'][0]
    m=re.search(rf'{kind}_(\d+)',p.path,re.I)
    return m.group(1) if m else None

def canonical(url):
    for kind in ('poet','poem'):
        ident=identity(url,kind)
        if ident:
            key = 'pt' if kind == 'poet' else 'pm'
            return f'https://poetsgate.com/{kind}.php?{key}={ident}'
    return normalize(url)

class Profile:
    def __init__(self,config):
        self.config=config
        self.name=config['name']
        self.hook=importlib.import_module(config['hook']) if config.get('hook') else None
    def discover(self,soup,url,scope='domain'):
        if self.hook:return self.hook.discover(soup,url,scope)
        result=[]
        for a in soup.select(self.config.get('links','a[href]')):
            try:
                link=normalize(urljoin(url,a.get('href','')))
                if urlsplit(link).netloc==urlsplit(url).netloc:result.append(link)
            except ValueError:pass
        return list(dict.fromkeys(result))
    def parse(self,soup,url):
        if self.hook:return self.hook.parse(soup,url)
        selectors=self.config.get('fields')
        if not selectors:return None
        fields={}
        for key,sel in selectors.items():
            node=soup.select_one(sel)
            fields[key]=node.get_text('\n',strip=True) if node else None
        return {'type':self.config.get('content_type','article'),'title':fields.get('title') or '',
                'text':fields.get('text') or '', 'metadata':fields,'parse_status':'parsed',
                'parse_confidence':1 if fields.get('text') else 0}

def load_profile(name,url):
    if name=='auto':
        name='generic'
        host=urlsplit(url).hostname
        for path in PROFILE_DIR.glob('*.yaml'):
            config=yaml.safe_load(path.read_text('utf-8'))
            if host in config.get('domains',[]):name=config['name'];break
    path=PROFILE_DIR/f'{name}.yaml'
    if not path.is_file():raise ValueError('Unknown profile')
    return Profile(yaml.safe_load(path.read_text('utf-8')))

EXT_TYPES={'.jpg':'images','.jpeg':'images','.png':'images','.gif':'images','.webp':'images','.svg':'images',
'.mp3':'audio','.wav':'audio','.ogg':'audio','.m4a':'audio','.flac':'audio',
'.mp4':'video','.webm':'video','.mov':'video',
'.pdf':'documents','.doc':'documents','.docx':'documents','.txt':'documents','.zip':'documents','.rar':'documents','.epub':'documents'}

def assets(soup,url):
    refs=[]
    for selector,attr,kind in [('img[src]','src','images'),('audio[src]','src','audio'),('video[src]','src','video'),
                               ('source[src]','src',None),('a[href]','href',None),('iframe[src]','src','embed')]:
        for node in soup.select(selector):
            link=urljoin(url,node.get(attr))
            suffix=Path(urlsplit(link).path).suffix.lower()
            actual=kind or EXT_TYPES.get(suffix)
            if actual is None:
                mime=node.get('type','')
                actual='audio' if mime.startswith('audio/') else 'video' if mime.startswith('video/') else None
            if not actual:continue
            try:link=normalize(link)
            except ValueError:continue
            refs.append((link,actual,{'alt':node.get('alt'),'title':node.get('title'),'provider':urlsplit(link).hostname,
                        'original_filename':Path(urlsplit(link).path).name}))
    return refs
