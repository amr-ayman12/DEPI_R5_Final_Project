"""Validate every PBIR JSON against Microsoft's public schemas and check BI contracts."""
import json, sys, hashlib, urllib.request
from pathlib import Path
from urllib.parse import urljoin, urldefrag
sys.path.insert(0,str(Path(__file__).resolve().parent/'vendor'))
import jsonschema

ROOT=Path(__file__).resolve().parents[1]
CACHE=ROOT/'tools'/'schemas'/'cache'
CACHE.mkdir(parents=True,exist_ok=True)
documents={}
def get(url):
    url=urldefrag(url)[0]
    if url in documents: return documents[url]
    p=CACHE/(hashlib.sha256(url.encode()).hexdigest()+'.json')
    if p.exists(): d=json.loads(p.read_text(encoding='utf-8'))
    elif '--fetch' in sys.argv:
        d=json.load(urllib.request.urlopen(url));p.write_text(json.dumps(d),encoding='utf-8')
    else: raise RuntimeError('Missing cached schema: '+url)
    documents[url]=d
    def walk(x):
        if isinstance(x,dict):
            if '$ref' in x and not x['$ref'].startswith('#'):
                target=urldefrag(urljoin(url,x['$ref']))[0]
                get(target)
            for v in x.values(): walk(v)
        elif isinstance(x,list):
            for v in x: walk(v)
    walk(d)
    return d

count=0
for p in (ROOT/'MagazineFeedback.Report'/'definition').rglob('*.json'):
    d=json.loads(p.read_text(encoding='utf-8'))
    if '$schema' not in d: continue
    schema=get(d['$schema'])
    resolver=jsonschema.RefResolver(base_uri=d['$schema'],referrer=schema,store=documents,handlers={'https':get})
    validator=jsonschema.Draft7Validator(schema,resolver=resolver)
    errors=list(validator.iter_errors(d))
    if errors:
        for e in errors: print(str(p.relative_to(ROOT)),list(e.path),e.message)
        raise SystemExit(1)
    count+=1
model=json.loads((ROOT/'MagazineFeedback.SemanticModel'/'model.bim').read_text(encoding='utf-8'))['model']
tables={t['name']:t for t in model['tables']}
fields={n:{c['name'] for c in t['columns']}|{m['name'] for m in t.get('measures',[])} for n,t in tables.items()}
for n,t in tables.items():
    names=[c['name'].casefold() for c in t['columns']]+[m['name'].casefold() for m in t.get('measures',[])]
    assert len(names)==len(set(names)),('Column/measure name collision',n)
for p in (ROOT/'MagazineFeedback.Report'/'definition').rglob('visual.json'):
    d=json.loads(p.read_text(encoding='utf-8'))
    for role in d['visual'].get('query',{}).get('queryState',{}).values():
        for pr in role['projections']:
            f=next(iter(pr['field'].values()))
            t=f['Expression']['SourceRef']['Entity']; c=f['Property']
            assert c in fields[t],(p,t,c)
    pos=d['position']
    assert pos['x']>=0 and pos['y']>=0 and pos['x']+pos['width']<=1440 and pos['y']+pos['height']<=900,p
for r in model['relationships']:
    assert r['fromColumn'] in fields[r['fromTable']]
    assert r['toColumn'] in fields[r['toTable']]
result={'schema_validated_files':count,'cached_schemas':len(documents),'model_tables':len(tables),'all_field_references_valid':True,'all_visuals_inside_canvas':True}
(ROOT/'validation'/'project_checks.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
print(json.dumps(result,indent=2))
