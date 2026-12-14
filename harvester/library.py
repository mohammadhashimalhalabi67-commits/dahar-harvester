"""Human-facing exports; SQLite and content-addressed blobs remain authoritative."""
import ctypes,hashlib,json,os,re,shutil,tempfile,io,zipfile
from pathlib import Path
from openpyxl import Workbook
from .storage import atomic,dumps,now
from .exports import export,package

def desktop_path():
    if os.name=='nt':
        # CSIDL_DESKTOPDIRECTORY honors Windows/OneDrive folder redirection.
        buf=ctypes.create_unicode_buffer(32768)
        result=ctypes.windll.shell32.SHGetFolderPathW(None,0x10,None,0,buf)
        if result!=0:raise OSError('تعذر تحديد مجلد سطح المكتب')
        return Path(buf.value)
    return Path.home()/'Desktop'

def default_library():return Path.home()/'DaharHarvesterOSSExports'

def safe_name(name,limit=80):
    value=re.sub(r'[<>:"/\\|?*\x00-\x1f]','_',str(name)).strip(' .')
    value=value[:limit].rstrip(' .') or 'بدون عنوان'
    if value.split('.')[0].upper() in {'CON','PRN','AUX','NUL',*[f'COM{i}' for i in range(1,10)],*[f'LPT{i}' for i in range(1,10)]}:value='_'+value
    return value

def replace_copy(source,target):
    target.parent.mkdir(parents=True,exist_ok=True)
    fd,tmp=tempfile.mkstemp(dir=target.parent,suffix='.tmp');os.close(fd);os.unlink(tmp)
    try:
        # A hardlink gives desktop access to the ZIP without a second huge raw archive.
        try:os.link(source,tmp)
        except OSError:shutil.copyfile(source,tmp)
        os.replace(tmp,target)
    finally:
        if os.path.exists(tmp):os.unlink(tmp)

def poet_folder(store,person,root):
    root=Path(root);root.mkdir(parents=True,exist_ok=True)
    key=store.path.name+':'+str(person['source_id'])
    name=person['name']
    if str(person['source_id'])=='64' and store.path.name=='poetsgate.com' and 'المهلهل' in name:name='المهلهل'
    stem=safe_name(name)
    # Serialized by the app scheduler; immutable identity prevents mixing namesakes.
    for suffix in ['', ' - '+safe_name(person['source_id'],24), ' - '+hashlib.sha256(key.encode()).hexdigest()[:10]]:
        folder=root/(stem+suffix);identity_file=folder/'هوية الأرشيف.json'
        if not folder.exists() or (identity_file.exists() and json.loads(identity_file.read_text('utf-8')).get('key')==key):
            folder.mkdir(parents=True,exist_ok=True);atomic(identity_file,dumps({'key':key,'source_id':person['source_id'],'original_name':person['name'],'master_archive':str(store.path)}));return folder
    raise ValueError('تعارض أسماء مجلدات الشعراء')

def export_poet(store,person_id,root):
    person=store.one('SELECT * FROM people WHERE id=?',(person_id,))
    if not person:raise ValueError('الشاعر غير موجود')
    from .poet_workflow import known
    if known(store,person['source_id']):raise ValueError('المجموعات الموضوعية مستبعدة من أرشفة الشعراء')
    data=package(store,person_id);folder=poet_folder(store,person,root)
    atomic(folder/'بيانات الشاعر.json',dumps({**data['poet'],'original_name':person['name'],'master_archive':str(store.path)}))
    for fmt,name in [('json','جميع القصائد.json'),('xlsx','جميع القصائد.xlsx'),('txt','جميع القصائد.txt'),('zip','الأرشيف الكامل.zip')]:
        cached=None
        if fmt=='zip':
            import zipfile
            for row in store.rows("SELECT path FROM exports WHERE person_id=? AND format='zip' ORDER BY id DESC",(person_id,)):
                candidate=Path(row['path'])
                try:
                    with zipfile.ZipFile(candidate) as z:
                        if json.loads(z.read('data.json')).get('records')==data['records']:cached=candidate;break
                except (OSError,ValueError,KeyError,zipfile.BadZipFile):continue
        if cached and cached.resolve()!=(folder/name).resolve():replace_copy(cached,folder/name)
        elif not cached:export(store,fmt,person_id,destination=folder/name,data=data)
    individual=folder/'القصائد';individual.mkdir(exist_ok=True)
    expected=set()
    for i,poem in enumerate(data['poems'],1):
        filename=f'{i:04d} - {safe_name(poem.get("title",""))}.json';expected.add(filename)
        atomic(individual/filename,dumps(poem))
    # Only remove files listed in our previous manifest, never unrelated user files.
    manifest=folder/'فهرس التصدير.json'
    previous=json.loads(manifest.read_text('utf-8')).get('individual_files',[]) if manifest.exists() else []
    for filename in set(previous)-expected:
        path=individual/filename
        if path.parent==individual and path.is_file():path.unlink()
    atomic(manifest,dumps({'source_id':person['source_id'],'poet_name':person['name'],'poem_count':len(data['poems']),
        'needs_review':sum(p.get('parse_status')=='needs_review' for p in data['poems']),
        'individual_files':sorted(expected),'updated_at':now(),'master_archive':str(store.path)}))
    return folder

def collection_folder(*args,**kwargs):
    raise ValueError('المجموعات الموضوعية مستبعدة من أرشفة الشعراء')
def export_collection(*args,**kwargs):
    raise ValueError('المجموعات الموضوعية مستبعدة من أرشفة الشعراء')
