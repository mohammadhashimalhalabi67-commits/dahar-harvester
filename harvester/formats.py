"""Byte-preserving format and Arabic encoding detection."""
import codecs,re,unicodedata
from pathlib import Path
from bs4 import UnicodeDammit
def sniff(body,url='',reported=''):
    head=body[:4096];mime=reported.split(';')[0].strip().lower()
    signatures=[(b'%PDF-','application/pdf'),(b'PK\x03\x04','application/zip'),(b'\x89PNG\r\n\x1a\n','image/png'),
        (b'\xff\xd8\xff','image/jpeg'),(b'GIF8','image/gif'),(b'ID3','audio/mpeg'),(b'OggS','audio/ogg'),
        (b'fLaC','audio/flac'),(b'\x1f\x8b','application/gzip')]
    for magic,value in signatures:
        if head.startswith(magic):return value
    if head.startswith(b'RIFF'):
        return 'image/webp' if head[8:12]==b'WEBP' else 'audio/wav' if head[8:12]==b'WAVE' else 'video/avi'
    if head[4:8]==b'ftyp':return 'video/mp4'
    if head[:2] in (b'\xff\xfb',b'\xff\xf3',b'\xff\xf2'):return 'audio/mpeg'
    if re.search(br'<(?:!doctype\s+html|html|head|body)\b',head,re.I):return 'text/html'
    ext=Path(__import__('urllib.parse',fromlist=['urlsplit']).urlsplit(url).path).suffix.lower()
    fallback={'.pdf':'application/pdf','.zip':'application/zip','.mp3':'audio/mpeg','.mp4':'video/mp4','.docx':'application/vnd.openxmlformats-officedocument.wordprocessingml.document','.xlsx':'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet','.txt':'text/plain','.xml':'application/xml'}
    return mime if mime and mime not in ('application/octet-stream','text/plain') else fallback.get(ext,mime or 'application/octet-stream')
def decode_html(body,reported=''):
    declared=re.search(r'charset\s*=\s*["\']?([\w.-]+)',reported,re.I)
    meta=re.search(br'charset\s*=\s*["\']?([\w.-]+)',body[:8192],re.I)
    hint=declared.group(1) if declared else meta.group(1).decode('ascii') if meta else None
    try:return body.decode('utf-8-sig'),'utf-8',1.0
    except UnicodeDecodeError:pass
    if hint:
        try:return body.decode(codecs.lookup(hint).name),codecs.lookup(hint).name,.95
        except (LookupError,UnicodeDecodeError):pass
    candidates=[]
    guessed=UnicodeDammit(body[:1_000_000],is_html=True).original_encoding
    for enc in dict.fromkeys(['cp1256','iso8859-6',guessed or 'cp1252']):
        try:
            text=body.decode(enc)
            arabic=sum('\u0600'<=c<='\u06ff' for c in text)
            controls=sum(ord(c)<32 and c not in '\r\n\t' for c in text)
            candidates.append((arabic-controls*10,text,enc))
        except (LookupError,UnicodeDecodeError):pass
    if candidates:
        _,text,enc=max(candidates,key=lambda row:row[0]);return text,enc,.6
    return body.decode('utf-8','replace'),'utf-8-replacement',.2
def normalized_utf8(text):return unicodedata.normalize('NFC',text.replace('\r\n','\n').replace('\r','\n'))
