"""PoetsGate public DOM and public poet-list adapter, verified 2026-10-11."""
import json,re
from urllib.parse import urljoin, urlsplit, parse_qs
from .profiles import identity,canonical,arabic_search

def text(soup,sel):
    node=soup.select_one(sel)
    return node.get_text(' ',strip=True) if node else None

def discover(soup,url,scope):
    if identity(url,'poet') and poet_info(soup,url).get('entity_type')=='collection':return []
    result=[]
    if not identity(url,'poet') and not identity(url,'poem') and scope=='domain':
        for a in soup.select('a[href]'):
            try:
                link=urljoin(url,a['href'])
                if urlsplit(link).netloc==urlsplit(url).netloc:
                    result.append(canonical(link))
            except ValueError:
                pass
        return list(dict.fromkeys(result))
    # Poet scope never follows related-poet, next-poem or global navigation links.
    if identity(url,'poem'):return []
    area=soup.select_one('#AllDivCat') if scope=='poet' else soup
    if area:
        for a in area.select('a[href]'):
            link=urljoin(url,a['href'])
            if identity(link,'poem') or (scope=='domain' and identity(link,'poet')):
                result.append(canonical(link))
    return list(dict.fromkeys(result))

def source_labels(soup):
    era = country = category = None
    for a in soup.select('a[href*="QSection_page.php"]'):
        query = parse_qs(urlsplit(a['href']).query)
        # Relative breadcrumb links identify this record. Global navigation links begin with /.
        if a['href'].startswith('/'):
            continue
        label = query.get('SectionTitle', [a.get_text(' ', strip=True)])[0]
        if query.get('SectionType') == ['CountryID']:
            country = label
        elif label.startswith('شعراء'):
            era = label
        else:
            category = label
    return {'era': era, 'country': country, 'category': category}

def section_key(soup):
    scripts='\n'.join(s.get_text() for s in soup.select('script'))
    match=re.search(r'var PCatkey\s*=\s*["\']([^"\']*)',scripts)
    return match.group(1) if match else None

def poet_info(soup,url):
    ident=identity(url,'poet')
    if not ident:return None
    title=soup.title.get_text(' ',strip=True) if soup.title else ''
    name=title.split('|')[0].strip()
    if name.startswith('الشاعر '):name=name[len('الشاعر '):]
    biography=text(soup,'#profile')
    count=text(soup,'#Poems')
    image=soup.select_one('img[alt="'+name.replace('"','')+'"]')
    key=section_key(soup)
    # PoetsGate places thematic anthologies under the same poet.php route as real poets.
    # The source category lbodq is explicitly labelled "أشعار موضوعية" in its own navigation.
    from .poet_workflow import KNOWN_COLLECTIONS
    entity_type='collection' if 'lbodq' in (key or '').split(',') or ident in KNOWN_COLLECTIONS else 'poet'
    # Keep the original document separately; all metadata here is source-derived.
    return {'source_poet_id':ident,'name':name,'normalized_name':arabic_search(name),
        'biography':biography,**source_labels(soup),'section_key':key,'entity_type':entity_type,
        'image':urljoin(url,image['src']) if image and image.get('src') else None,
        'number_of_poems':int(count.replace(',','')) if count and count.replace(',','').isdigit() else None,
        'source_url':canonical(url)}

def verses(soup):
    body=soup.select_one('#DivfinalPoem') or soup.select_one('#PoemTXT')
    if not body:return {'lines':[],'verses':[],'full_original_text':'','verse_parse_status':'needs_review'}
    nodes=body.select('.pmContainer')
    result=[];valid=bool(nodes)
    # Both source suffix and DOM ordering must match; do not pair merely adjacent strings.
    if len(nodes)%2:valid=False
    for i in range(0,len(nodes)-1,2):
        a,b=nodes[i],nodes[i+1]
        m=re.fullmatch(r'idB1_(\d+)',a.get('id',''))
        if not m or b.get('id')!='idB2_'+m.group(1) or not a.get_text().strip() or not b.get_text().strip():
            valid=False;break
        result.append({'number':len(result)+1,'sadr':a.get_text('',strip=False),'ajuz':b.get_text('',strip=False),
            'full_text':a.get_text('',strip=False)+' '+b.get_text('',strip=False),'parse_status':'source_explicit'})
    if valid:
        lines=[node.get_text('',strip=False) for node in nodes]
    else:
        # Some source layouts use a lone/empty pmContainer only as a separator while
        # the actual poem is stored as direct table cells (translations/free verse).
        # Preserve that source text instead of turning the whole poem into parse_failure.
        result=[]
        clone=__import__('bs4').BeautifulSoup(str(body),'html.parser')
        for n in clone.select('script,style'):n.decompose()
        lines=[line for line in clone.get_text('\n',strip=False).splitlines() if line.strip()]
    return {'lines':lines,'verses':result,'full_original_text':'\n'.join(lines),
        'verse_count':len(result) if valid else None,'verse_parse_status':'source_explicit' if valid else 'needs_review',
        'source_poem_fragment_html':str(body)}

def parse(soup,url):
    poet=poet_info(soup,url)
    if poet:
        key='collection' if poet.get('entity_type')=='collection' else 'poet'
        return {'type':key,'source_id':poet['source_poet_id'],'title':poet['name'],'text':poet['biography'] or '',key:poet}
    ident=identity(url,'poem')
    if not ident:return None
    parsed=verses(soup)
    title=text(soup,'#PoemTitle')
    if not title:
        heading=soup.select_one('h1')
        title=heading.get_text(' ',strip=True) if heading else ''
    # PoetsGate can show a thematic collection as the main "author" and a real poet in
    # a secondary source-attribution card. Preserve both candidates and let storage
    # resolve them against the already-saved collection record instead of guessing here.
    links=[a for a in soup.select('a[href]') if identity(urljoin(url,a['href']),'poet') and a.get_text(' ',strip=True)]
    author=next((a for a in links if 'btn-outline-link' in (a.get('class') or [])),None) or (links[0] if links else None)
    poet=None
    if author:
        pu=canonical(urljoin(url,author['href']))
        name=author.get_text(' ',strip=True)
        poet={'source_poet_id':identity(pu,'poet'),'name':name,'normalized_name':arabic_search(name),'source_url':pu}
    candidates=[];seen=set()
    for link in links:
        if link is author:continue
        pu=canonical(urljoin(url,link['href']));sid=identity(pu,'poet');name=link.get_text(' ',strip=True)
        if not sid or not name or sid in seen or (poet and sid==poet['source_poet_id']):continue
        seen.add(sid);candidates.append({'source_poet_id':sid,'name':name,'normalized_name':arabic_search(name),'source_url':pu})
    story=text(soup,'#PoemStory, #story, .poem-story')
    source_notes=text(soup,'#id_points') or None
    # Explicit story block on current source is recorded by selector; unknown source structure stays in raw HTML.
    return {'type':'poem','source_id':ident,'source_poem_id':ident,'title':title,'poet':poet,'poet_candidates':candidates,**parsed,
        'normalized_text':arabic_search(parsed['full_original_text']),'meter':text(soup,'[data-meter]'),
        'rhyme':text(soup,'[data-rhyme]'),'story':story,'notes':text(soup,'#PoemNotes, .poem-notes') or source_notes,
        'source_context':source_notes,**source_labels(soup),
        'parse_status':parsed['verse_parse_status'] if parsed['full_original_text'] else 'parse_failure',
        'parse_confidence':1.0 if parsed['verse_parse_status']=='source_explicit' and poet else 0.4}

async def enrich(soup,url,fetch,store,job):
    """Replay only the read-only public POST used by the visible poet-list pagination."""
    poet=poet_info(soup,url)
    if not poet or poet.get("entity_type")=="collection":return
    script='\n'.join(s.get_text() for s in soup.select('script'))
    category=re.search(r'var PCatkey\s*=\s*["\']([^"\']*)',script)
    categories=(category.group(1).split(',') if category else [''])
    expected=poet.get('number_of_poems')
    if expected==0:
        store.log(f'{job} public poet inventory {poet["source_poet_id"]}: 0 poems')
        return
    target=soup.select_one('#AllDivCat')
    if target is None:
        has_inventory_signal=bool(soup.select('a[href*="poem.php?pm="]')) or 'GetAllPoemsPote_jQury.php' in script or 'PCatkey' in script or expected is not None
        if not has_inventory_signal:
            store.log(f'{job} public poet inventory {poet["source_poet_id"]}: 0 poems (no inventory controls)')
            return
        raise ValueError('Poet list container missing; adapter needs review.')
    expected=expected or 30
    if expected>10000:raise ValueError('Unexpected poet inventory size')
    ids=set();saw_empty_sentinel=False
    for cat in categories:
        offset=0
        while offset<expected and offset<10000:
            endpoint=urljoin(url,'GetAllPoemsPote_jQury.php')
            response,body=await fetch(endpoint,method='POST',data={'PoetID':poet['source_poet_id'],'PageStart':offset,'Category':cat,'TableSorting':'visits'})
            digest,path,_=store.blob(body,'raw_html')
            store.execute('INSERT OR REPLACE INTO profiles(name,configuration) VALUES (?,?)',('poetsgate',json.dumps({'endpoint':endpoint,'category':cat})))
            values=json.loads(body.decode('utf-8-sig'))
            # PoetsGate uses JSON number 404 as an empty-category sentinel on some
            # poet/category combinations. Ignore only that category; never turn an
            # advertised non-zero poet into zero poems silently.
            if values==404:
                saw_empty_sentinel=True
                store.log(f'{job} public poet inventory category {cat}: empty sentinel 404')
                break
            if not isinstance(values,list):raise ValueError('Public poem list did not return an array')
            for value in values:
                pid=str(value['Poem_id'])
                if pid in ids:continue
                ids.add(pid)
                a=soup.new_tag('a',href=f'https://poetsgate.com/poem.php?pm={pid}')
                a.string=value.get('title','');target.append(a)
            if len(values)<30:break
            offset+=30
    # Some source pages advertise a stale category key while the public unfiltered
    # inventory still works. Fall back only after a 404 sentinel and only when the
    # category-specific pass did not reach the declared count.
    if expected>0 and len(ids)<expected and saw_empty_sentinel and '' not in categories:
        offset=0
        while offset<expected and offset<10000:
            endpoint=urljoin(url,'GetAllPoemsPote_jQury.php')
            response,body=await fetch(endpoint,method='POST',data={'PoetID':poet['source_poet_id'],'PageStart':offset,'Category':'','TableSorting':'visits'})
            store.blob(body,'raw_html')
            values=json.loads(body.decode('utf-8-sig'))
            if values==404:break
            if not isinstance(values,list):raise ValueError('Public poem list fallback did not return an array')
            for value in values:
                pid=str(value['Poem_id'])
                if pid in ids:continue
                ids.add(pid)
                a=soup.new_tag('a',href=f'https://poetsgate.com/poem.php?pm={pid}')
                a.string=value.get('title','');target.append(a)
            if len(values)<30:break
            offset+=30
    if expected>0 and not ids:raise ValueError('Public poem inventory empty despite declared poem count')
    store.log(f'{job} public poet inventory {poet["source_poet_id"]}: {len(ids)} poems')
