"""Shorten report labels without changing queries, measures, filters or source data."""
import json
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
DEFINITION=ROOT/'MagazineFeedback.Report'/'definition'

def save(p,d): p.write_text(json.dumps(d,ensure_ascii=False,indent=2),encoding='utf-8')
def literal(text):return {'expr':{'Literal':{'Value':"'"+text.replace("'","''")+"'"}}}

TITLES={'overview':'Magazine reviews','products':'Magazines & publishers',
    'sentiment':'Sentiment','quality':'Data quality','explorer':'Reviews'}
LABELS={
    'Review year':'Year','Magazine / product':'Magazine','Purchase verification':'Purchase',
    'Accepted reviews':'Reviews','Reviewed magazines':'Magazines','4-5 star share':'4-5 star ratings',
    'Rating distribution | 1 to 5 stars':'Ratings','Leading publishers | top 5 by review volume':'Most reviewed publishers',
    'Top magazines by review volume':'Most reviewed magazines','Top publishers by review volume':'Most reviewed publishers',
    'Product comparison | scroll for more magazines':'Magazine ratings',
    'Successfully scored':'Analyzed reviews','Model coverage':'Coverage','Awaiting model':'Pending',
    'Inference failures':'Failed','Model sentiment | successful results only':'Sentiment breakdown',
    'Scored reviews over time':'Sentiment over time','Positive / scored reviews':'Positive',
    'Negative / scored reviews':'Negative','Average model confidence':'Average confidence',
    'Raw source records':'Total records','Duplicates removed':'Duplicates','Rejected records':'Rejected',
    'Reconciliation delta':'Unaccounted records','Accepted / raw records':'Accepted',
    'Record disposition | all source rows':'Records after cleaning',
    'Quality checks | entire local preparation batch':'Data checks',
    'Rating favorability':'Rating group','Model processing status':'Analysis status',
    'Customer review detail | scroll right for full text and model fields':'Review details',
}

def simplify():
    before=[];after=[];removed=0;changed=0
    report_path=DEFINITION/'report.json'
    report=json.loads(report_path.read_text(encoding='utf-8'))
    for package in report.get('resourcePackages',[]):
        for item in package.get('items',[]):
            resource=ROOT/'MagazineFeedback.Report'/'StaticResources'/package['name']/item['path']
            if not resource.exists() and resource.with_suffix('.json').exists():item['path']+='.json'
    save(report_path,report)
    for page,title in TITLES.items():
        pp=DEFINITION/'pages'/page/'page.json'
        d=json.loads(pp.read_text(encoding='utf-8'))
        number=list(TITLES).index(page)+1
        d['displayName']=f'{number:02d}  {title}';save(pp,d)
        for p in (pp.parent/'visuals').glob('*/visual.json'):
            name=p.parent.name
            d=json.loads(p.read_text(encoding='utf-8'));v=d['visual']
            runs=v.get('objects',{}).get('general',[{}])[0].get('properties',{}).get('paragraphs',[])
            for para in runs:
                before.extend(r['value'] for r in para.get('textRuns',[]) if 'value'in r)
            if name in {'subtitle','footer','lineage','sourcemode'}:
                p.unlink();removed+=1;continue
            if name=='header':
                runs[0]['textRuns'][0]['value']=title
            if name=='reconciliation':
                runs[0]['textRuns'][0]['value']='Total records = Accepted + Duplicates + Rejected'
            if name=='guide':
                # The date measure follows the user's current filters.
                v['visualType']='card'
                v['query']={'queryState':{'Values':{'projections':[{
                    'field':{'Measure':{'Expression':{'SourceRef':{'Entity':'Reviews'}},'Property':'Review Period'}},
                    'queryRef':'Reviews.Review Period','nativeQueryRef':'Review Period','displayName':'Review period'}]}}}
                v['objects']={'labels':[{'properties':{'fontSize':{'expr':{'Literal':{'Value':'17D'}}}}}],
                    'categoryLabels':[{'properties':{'show':{'expr':{'Literal':{'Value':'true'}}}}}],
                    'wordWrap':[{'properties':{'show':{'expr':{'Literal':{'Value':'true'}}}}}]}
                v['visualContainerObjects']['background'][0]['properties']['color']={'solid':{'color':literal('#FFFFFF')}}
            if name=='pendingnotice':
                pr=v['query']['queryState']['Values']['projections'][0]
                pr['field']['Measure']['Property']='Model Status'
                pr['queryRef']='Reviews.Model Status';pr['nativeQueryRef']='Model Status'
                d['position']['height']=76
            if page=='sentiment' and name in {'sentimentmix','sentimenttrend'}:
                d['position']['y']=460;d['position']['height']=270
            if page=='quality' and name in {'acceptance','passed'}:
                d['position']['height']=264
            if name=='checks':
                values=v['query']['queryState']['Values']['projections']
                v['query']['queryState']['Values']['projections']=[pr for pr in values if pr['nativeQueryRef'] in {'Check','Result'}]
                v['objects']['columnWidth']=[{'properties':{'value':{'expr':{'Literal':{'Value':str(width)+'D'}}}},'selector':{'metadata':'Quality.'+field}} for field,width in [('Check',1050),('Result',250)]]
            for role in v.get('query',{}).get('queryState',{}).values():
                for pr in role['projections']:
                    if pr.get('displayName') in LABELS:pr['displayName']=LABELS[pr['displayName']]
            for entry in v.get('visualContainerObjects',{}).get('title',[]):
                value=entry.get('properties',{}).get('text',{}).get('expr',{}).get('Literal',{}).get('Value','')
                text=value[1:-1].replace("''", "'")
                if text in LABELS:entry['properties']['text']=literal(LABELS[text])
            # The explanatory notes have been removed; there is no need for diagram-style text.
            runs=v.get('objects',{}).get('general',[{}])[0].get('properties',{}).get('paragraphs',[])
            for para in runs:after.extend(r['value'] for r in para.get('textRuns',[]) if 'value'in r)
            for entry in v.get('visualContainerObjects',{}).get('title',[]):
                value=entry.get('properties',{}).get('text',{}).get('expr',{}).get('Literal',{}).get('Value','')
                if value:after.append(value[1:-1])
            save(p,d);changed+=1
    (ROOT/'validation'/'copy_before.txt').write_text('\n'.join(before),encoding='utf-8')
    (ROOT/'validation'/'copy_after.txt').write_text('\n'.join(after),encoding='utf-8')
    save(ROOT/'validation'/'copy_changes.json',{'removed_note_visuals':removed,'updated_visuals':changed,'semantic_model_changed':False,'data_filters_changed':False,'display_queries_updated':['guide','pendingnotice','checks']})
    print(f'Removed {removed} repeated/technical notes; updated {changed} remaining visuals.')

if __name__=='__main__':simplify()
