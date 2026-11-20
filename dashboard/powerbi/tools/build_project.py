"""Reproducible local BI preview. Does not implement or overwrite the team's ETL."""
from pathlib import Path
from datetime import datetime, timezone, date, timedelta
from collections import Counter
import csv, hashlib, html, json, re, unicodedata, uuid

OUT = Path(__file__).resolve().parents[1]
ROOT = OUT.parent.parent if OUT.parent.name == 'dashboard' else OUT.parent
DATA = OUT / 'data'
DATA.mkdir(parents=True, exist_ok=True)
SOURCE = ROOT / 'data' / 'raw'
if not SOURCE.is_dir():
    SOURCE = ROOT / 'Magazine_Subscriptions.jsonl'

def dump(path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding='utf-8')

def write_csv(name, rows, fields):
    with (DATA / name).open('w', encoding='utf-8-sig', newline='') as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)

def clean_text(value):
    s = html.unescape(str(value or ''))
    s = re.sub(r'<[^>]*>', ' ', s)
    s = re.sub(r'https?://\S+|www\.\S+', ' ', s)
    return re.sub(r'\s+', ' ', unicodedata.normalize('NFKC', s)).strip()

def prepare():
    products = {}
    for line in (SOURCE / 'meta_Magazine_Subscriptions.jsonl').open(encoding='utf-8'):
        r = json.loads(line)
        pid = r['parent_asin']
        title = clean_text(r.get('title')) or pid
        raw_price=r.get('price')
        try: price=float(raw_price) if raw_price is not None else None
        except (TypeError,ValueError): price=None
        products[pid] = dict(product_id=pid, product_title=title,
            product_label=f'{title} [{pid}]', category=r.get('main_category') or 'Unknown',
            store=clean_text(r.get('store')) or 'Unknown',
            average_rating=r.get('average_rating'), rating_number=r.get('rating_number'), price=price)
    reviews, rejected, seen, counts = [], [], set(), Counter()
    for n, line in enumerate((SOURCE / 'Magazine_Subscriptions.jsonl').open(encoding='utf-8'), 1):
        counts['raw'] += 1
        rid = f'MS-{n:06d}'
        reason = None
        try:
            r = json.loads(line)
            if not isinstance(r, dict): raise ValueError('not object')
        except (ValueError, json.JSONDecodeError):
            r, reason = {}, 'malformed_record'
        pid, uid = r.get('parent_asin'), r.get('user_id')
        text = clean_text(r.get('text'))
        if reason is None:
            if not uid: reason = 'missing_id'
            elif not pid: reason = 'missing_product'
            elif pid not in products: reason = 'unknown_product'
            elif not text: reason = 'empty_text'
        dt = None
        if reason is None:
            try:
                dt = datetime.fromtimestamp(float(r['timestamp']) / 1000, tz=timezone.utc).date()
            except (KeyError, ValueError, TypeError, OverflowError, OSError): reason = 'bad_date'
            if dt and dt > date(2026,11,20): reason = 'future_date'
        rating = r.get('rating')
        if reason is None and (not isinstance(rating, (int,float)) or rating not in (1,2,3,4,5)):
            reason = 'bad_rating'
        if reason:
            counts[reason] += 1
            rejected.append(dict(source_record_id=rid, reason=reason))
            continue
        th = hashlib.sha256(text.lower().encode()).hexdigest()
        key = (pid, uid, th)
        if key in seen:
            counts['duplicates'] += 1
            continue
        seen.add(key)
        fid = hashlib.sha256('|'.join(key).encode()).hexdigest()
        rating = int(rating)
        hv = r.get('helpful_vote')
        hv = hv if isinstance(hv,int) and hv >= 0 else None
        reviews.append(dict(feedback_id=fid, source_record_id=rid, product_id=pid,
            review_date=dt.isoformat(), rating=rating, review_title=clean_text(r.get('title')),
            text_clean=text, verified_purchase='Verified' if r.get('verified_purchase') is True else 'Unverified',
            helpful_vote=hv, rating_band='Favorable (4-5)' if rating>=4 else ('Mixed (3)' if rating==3 else 'Unfavorable (1-2)'),
            sentiment='Pending', confidence=None, status='pending', model_name='Not processed',
            processed_at=None, batch_id='local-preview'))
    counts['clean'] = len(reviews)
    counts['rejected'] = len(rejected)
    assert counts['raw'] == counts['clean'] + counts['rejected'] + counts['duplicates']
    assert len({r['feedback_id'] for r in reviews}) == len(reviews)
    assert all(r['product_id'] in products for r in reviews)
    write_csv('reviews.csv', reviews, list(reviews[0]))
    write_csv('products.csv', products.values(), list(next(iter(products.values()))))
    write_csv('rejected.csv', rejected, ['source_record_id','reason'])
    dates = [date.fromisoformat(r['review_date']) for r in reviews]
    dates_out = []
    d = date(min(dates).year,1,1)
    end = date(max(dates).year,12,31)
    while d <= end:
        dates_out.append(dict(date=d.isoformat(),year=d.year,month=f'{d:%Y-%m}',month_name=f'{d:%b}',month_number=d.month,quarter=f'Q{(d.month-1)//3+1}'))
        d += timedelta(days=1)
    write_csv('dates.csv',dates_out,list(dates_out[0]))
    stages = [dict(outcome='Accepted',records=counts['clean']),dict(outcome='Duplicates removed',records=counts['duplicates'])]
    stages += [dict(outcome=k,records=v) for k,v in counts.items() if k not in ('raw','clean','duplicates','rejected')]
    write_csv('quality_outcomes.csv',stages,['outcome','records'])
    checks = [
        ('silver','Row reconciliation',counts['raw']==counts['clean']+counts['rejected']+counts['duplicates'],'Raw = accepted + rejected + duplicates'),
        ('silver','Unique feedback IDs',len({r['feedback_id'] for r in reviews})==len(reviews),'One row per product / user / normalized text'),
        ('silver','Valid product references',all(r['product_id'] in products for r in reviews),'All accepted product IDs exist in product metadata'),
        ('silver','Valid ratings',all(1<=r['rating']<=5 for r in reviews),'Integer rating from 1 through 5'),
        ('silver','Nonempty review text',all(r['text_clean'] for r in reviews),'HTML, URLs and repeated whitespace removed'),
        ('silver','Valid review dates',all(date.fromisoformat(r['review_date'])<=date(2026,11,20) for r in reviews),'UTC epoch milliseconds; no future dates')]
    checked=datetime.now(timezone.utc).isoformat()
    dq=[dict(run_id='local-preview',stage=s,check_name=n,result='Passed' if ok else 'Failed',details=details,checked_at=checked) for s,n,ok,details in checks]
    write_csv('dq_checks.csv',dq,list(dq[0]))
    build=[dict(mode='LOCAL PREVIEW | REAL REVIEWS | AI PENDING',raw=counts['raw'],accepted=counts['clean'],rejected=counts['rejected'],duplicates=counts['duplicates'],first_date=min(dates).isoformat(),last_date=max(dates).isoformat(),built_at=checked)]
    write_csv('build_info.csv',build,list(build[0]))
    metrics=dict(counts=counts,products=len(products),reviewed_products=len({r['product_id'] for r in reviews}),
        average_rating=sum(r['rating'] for r in reviews)/len(reviews),
        verified_share=sum(r['verified_purchase']=='Verified' for r in reviews)/len(reviews),
        favorable_share=sum(r['rating']>=4 for r in reviews)/len(reviews),
        ratings=Counter(r['rating'] for r in reviews),first_date=min(dates).isoformat(),last_date=max(dates).isoformat(),
        ai_scored=0,ai_pending=len(reviews),dq_passed=len(checks),data_mode='local preview; no model sentiment generated')
    dump(OUT/'validation'/'expected_metrics.json',metrics)
    print(json.dumps(metrics,indent=2))

MODEL = OUT / 'MagazineFeedback.SemanticModel'
REPORT = OUT / 'MagazineFeedback.Report'
SCHEMA = 'https://developer.microsoft.com/json-schemas/fabric/item/'

def uid(): return str(uuid.uuid4())

def build_model():
    expressions = []
    def expression(name, value, parameter=False):
        expressions.append(dict(name=name,kind='m',expression=value,
            annotations=[dict(name='PBI_ResultType',value='Text' if parameter else 'Table')]))
    for n,v in [('DataFolder',str(DATA)),('SourceMode','Local'),('PostgresServer','localhost:5432'),('PostgresDatabase','feedback')]:
        expression(n, '"'+v.replace('"','""')+'" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]',True)
    def source(name,file,view):
        expression(name, f'''let
    Source = if SourceMode = "PostgreSQL" then
        Value.NativeQuery(PostgreSQL.Database(PostgresServer, PostgresDatabase), "SELECT * FROM {view}", null, [EnableFolding=true])
    else Table.PromoteHeaders(Csv.Document(File.Contents(DataFolder & "\\{file}"), [Delimiter=",", Encoding=65001, QuoteStyle=QuoteStyle.Csv]), [PromoteAllScalars=true])
in Source''')
    source('ReviewSource','reviews.csv','mart.bi_reviews')
    source('ProductSource','products.csv','mart.bi_products')
    source('DQSource','dq_checks.csv','mart.bi_dq_checks')
    source('BuildSource','build_info.csv','mart.bi_build_info')
    expression('OutcomeSource', '''let
    Source = if SourceMode = "PostgreSQL" then
        Value.NativeQuery(PostgreSQL.Database(PostgresServer, PostgresDatabase), "SELECT 'Accepted' AS outcome, accepted AS records FROM mart.bi_build_info UNION ALL SELECT 'Rejected', rejected FROM mart.bi_build_info UNION ALL SELECT 'Duplicates removed', duplicates FROM mart.bi_build_info", null, [EnableFolding=true])
    else Table.PromoteHeaders(Csv.Document(File.Contents(DataFolder & "\\quality_outcomes.csv"), [Delimiter=",", Encoding=65001, QuoteStyle=QuoteStyle.Csv]), [PromoteAllScalars=true])
in Source''')
    tables=[]
    def table(name,columns,m,description,measures=None,category=None):
        cols=[]
        mapping={'string':'type text','int64':'Int64.Type','double':'type number','dateTime':'type date'}
        types=[]
        for friendly,src,typ,*extra in columns:
            col=dict(name=friendly,dataType=typ,sourceColumn=src,summarizeBy='none',lineageTag=uid())
            if typ=='dateTime': col['formatString']='dd MMM yyyy'
            elif typ=='int64': col['formatString']='#,0'
            elif typ=='double': col['formatString']='0.00'
            if extra: col.update(extra[0])
            cols.append(col)
            types.append('{'+json.dumps(src)+', '+mapping[typ]+'}')
        expr=f'let\n    Source = {m},\n    Typed = Table.TransformColumnTypes(Source, {{'+', '.join(types)+'}, "en-US")\nin Typed'
        t=dict(name=name,description=description,lineageTag=uid(),columns=cols,
            partitions=[dict(name=name,mode='import',source=dict(type='m',expression=expr.splitlines()))],
            annotations=[dict(name='PBI_ResultType',value='Table')])
        if category: t['dataCategory']=category
        if measures: t['measures']=measures
        tables.append(t)
    measures=[]
    def measure(n,expr,fmt='#,0',folder='01 | Review overview',desc=None):
        measures.append(dict(name=n,expression=expr,formatString=fmt,displayFolder=folder,
            description=desc or n,lineageTag=uid()))
    measure('Reviews','COALESCE(COUNTROWS(Reviews), 0)',desc='Accepted unique reviews within the current filter context. Local preview uses the documented product/user/text-hash key.')
    measure('Review Volume','COUNTROWS(Reviews)',desc='Chart and table count; blank when no review records exist, so incomplete calendar months are not shown as observed zero volume.')
    measure('Average Rating','AVERAGE(Reviews[Rating])','0.00')
    measure('Reviewed Products','DISTINCTCOUNT(Reviews[Product ID])')
    measure('Verified Reviews','CALCULATE([Reviews], KEEPFILTERS(Reviews[Purchase] = "Verified"))')
    measure('Verified Share','DIVIDE([Verified Reviews], [Reviews])','0.0%')
    measure('Favorable Reviews','CALCULATE([Reviews], KEEPFILTERS(Reviews[Rating] >= 4))')
    measure('Favorable Share','DIVIDE([Favorable Reviews], [Reviews])','0.0%',desc='Share of reviews rated 4 or 5 stars. This is a rating metric, not model sentiment.')
    measure('Unfavorable Reviews','CALCULATE([Reviews], KEEPFILTERS(Reviews[Rating] <= 2))')
    measure('Unfavorable Share','DIVIDE([Unfavorable Reviews], [Reviews])','0.0%')
    measure('Helpful Votes','SUM(Reviews[Helpful Vote Count])')
    measure('Top Product Reviews','VAR RankValue = RANKX(ALLSELECTED(Products[Magazine]), [Reviews], , DESC, DENSE) RETURN IF([Reviews] > 0 && RankValue <= 10, [Reviews])',folder='02 | Products and publishers')
    measure('Top Publisher Reviews','VAR RankValue = RANKX(ALLSELECTED(Products[Publisher]), [Reviews], , DESC, DENSE) RETURN IF([Reviews] > 0 && RankValue <= 10, [Reviews])',folder='02 | Products and publishers')
    measure('Top 5 Publisher Reviews','VAR RankValue = RANKX(ALLSELECTED(Products[Publisher]), [Reviews], , DESC, DENSE) RETURN IF([Reviews] > 0 && RankValue <= 5, [Reviews])',folder='02 | Products and publishers')
    measure('Scored Reviews','CALCULATE([Reviews], KEEPFILTERS(Reviews[Status] = "ok"), KEEPFILTERS(Reviews[Sentiment] IN {"positive", "neutral", "negative"}))',folder='03 | Model sentiment')
    measure('Pending Reviews','CALCULATE([Reviews], KEEPFILTERS(Reviews[Status] = "pending"))',folder='03 | Model sentiment')
    measure('Failed Reviews','CALCULATE([Reviews], KEEPFILTERS(Reviews[Status] = "failed"))',folder='03 | Model sentiment')
    measure('Model Coverage','DIVIDE([Scored Reviews], [Reviews])','0.0%','03 | Model sentiment','Successfully scored reviews divided by accepted reviews in the selected context.')
    measure('Positive Share','DIVIDE(CALCULATE([Scored Reviews], KEEPFILTERS(Reviews[Sentiment] = "positive")), [Scored Reviews])','0.0%','03 | Model sentiment')
    measure('Negative Share','DIVIDE(CALCULATE([Scored Reviews], KEEPFILTERS(Reviews[Sentiment] = "negative")), [Scored Reviews])','0.0%','03 | Model sentiment')
    measure('Average Confidence','CALCULATE(AVERAGE(Reviews[Confidence]), KEEPFILTERS(Reviews[Status] = "ok"))','0.0%','03 | Model sentiment','Model confidence, not a measured accuracy score.')
    measure('Scored Chart Reviews','IF([Scored Reviews] > 0, [Scored Reviews])','#,0','03 | Model sentiment')
    measure('Positive Share Label','IF(ISBLANK([Positive Share]), "Pending", FORMAT([Positive Share], "0.0%"))','@','03 | Model sentiment')
    measure('Negative Share Label','IF(ISBLANK([Negative Share]), "Pending", FORMAT([Negative Share], "0.0%"))','@','03 | Model sentiment')
    measure('Confidence Label','IF(ISBLANK([Average Confidence]), "Pending", FORMAT([Average Confidence], "0.0%"))','@','03 | Model sentiment')
    measure('Model Status','IF([Scored Reviews] = 0, "Awaiting model output", "Model results available")','@','03 | Model sentiment')
    measure('Model Note','IF([Scored Reviews] = 0, "MODEL OUTPUT PENDING | No predictions exist in the current selection. Sentiment and confidence remain unavailable until the team gold output is connected. Star ratings are not model sentiment.", "MODEL OUTPUT AVAILABLE | Sentiment charts include successful inference only. Pending and failed reviews remain visible in coverage metrics. Confidence is not measured model accuracy.")','@','03 | Model sentiment')
    measure('Raw Records','SUM(Build[Raw Records])',folder='04 | Batch quality')
    measure('Accepted Records','SUM(Build[Accepted Records])',folder='04 | Batch quality')
    measure('Rejected Records','SUM(Build[Rejected Records])',folder='04 | Batch quality')
    measure('Duplicate Records','SUM(Build[Duplicate Records])',folder='04 | Batch quality')
    measure('Acceptance Rate','DIVIDE([Accepted Records], [Raw Records])','0.00%','04 | Batch quality')
    measure('Reconciliation Delta','[Raw Records] - [Accepted Records] - [Rejected Records] - [Duplicate Records]',folder='04 | Batch quality')
    measure('Passed Checks','CALCULATE(COUNTROWS(Quality), Quality[Result] = "Passed")',folder='04 | Batch quality')
    measure('Failed Checks','COALESCE(CALCULATE(COUNTROWS(Quality), Quality[Result] = "Failed"),0)',folder='04 | Batch quality')
    measure('Dataset Mode','SELECTEDVALUE(Build[Mode], "Multiple batches")','@','05 | Report context')
    measure('Review Period','VAR A = MIN(Reviews[Review Date]) VAR B = MAX(Reviews[Review Date]) RETURN IF(ISBLANK(A), "No reviews selected", FORMAT(A, "dd MMM yyyy") & "  to  " & FORMAT(B, "dd MMM yyyy"))','@','05 | Report context')
    table('Reviews',[
        ('Feedback ID','feedback_id','string',{'isHidden':True}),('Source Record ID','source_record_id','string'),
        ('Product ID','product_id','string',{'isHidden':True}),('Review Date','review_date','dateTime'),('Rating','rating','int64'),
        ('Review Title','review_title','string'),('Review Text','text_clean','string'),('Purchase','verified_purchase','string'),
        ('Helpful Vote Count','helpful_vote','int64'),('Rating Band','rating_band','string'),('Sentiment','sentiment','string'),
        ('Confidence','confidence','double',{'formatString':'0.0%'}),('Status','status','string'),('Model','model_name','string'),
        ('Batch','batch_id','string')],
        'Table.ReplaceValue(ReviewSource, "", null, Replacer.ReplaceValue, {"confidence"})',
        'One row per accepted review. Local preview contains real reviews with pending AI fields. Production reads mart.bi_reviews.',measures)
    table('Products',[
        ('Product ID','product_id','string',{'isHidden':True,'isKey':True}),('Product Title','product_title','string'),
        ('Magazine','product_label','string'),('Category','category','string'),('Publisher','store','string'),
        ('Catalog Rating','average_rating','double'),('Catalog Rating Count','rating_number','int64'),('Catalog Price','price','double')],
        'Table.ReplaceValue(ProductSource, "", null, Replacer.ReplaceValue, {"price", "average_rating", "rating_number"})',
        'Product dimension. Magazine includes ASIN to distinguish separate products with the same title. Catalog ratings are not the average of filtered review rows.')
    date_m='''let
    RawDates = List.Transform(ReviewSource[review_date], each Date.From(_, "en-US")),
    StartDate = Date.StartOfYear(List.Min(RawDates)),
    EndDate = Date.EndOfYear(List.Max(RawDates)),
    Calendar = Table.FromList(List.Dates(StartDate, Duration.Days(EndDate-StartDate)+1, #duration(1,0,0,0)), Splitter.SplitByNothing(), {"date"}),
    Year = Table.AddColumn(Calendar,"year", each Date.Year([date])),
    Month = Table.AddColumn(Year,"month",each Date.ToText([date],"yyyy-MM")),
    MonthName = Table.AddColumn(Month,"month_name",each Date.ToText([date],"MMM","en-US")),
    MonthNo = Table.AddColumn(MonthName,"month_number",each Date.Month([date])),
    Quarter = Table.AddColumn(MonthNo,"quarter",each "Q" & Text.From(Date.QuarterOfYear([date])))
in Quarter'''
    expression('CalendarSource',date_m)
    table('Dates',[('Date','date','dateTime',{'isKey':True}),('Year','year','int64'),('Month','month','string'),('Month Name','month_name','string',{'sortByColumn':'Month Number'}),('Month Number','month_number','int64',{'isHidden':True}),('Quarter','quarter','string')],
        'CalendarSource','Continuous calendar covering complete years in the review dataset.','' or None,'Time')
    tables[-1]['columns'].append(dict(type='calculated',name='Month Start',dataType='dateTime',expression='DATE(YEAR(Dates[Date]), MONTH(Dates[Date]), 1)',formatString='MMM yyyy',summarizeBy='none',lineageTag=uid()))
    table('Quality',[('Run','run_id','string'),('Stage','stage','string'),('Check','check_name','string'),('Result','result','string'),('Details','details','string'),('Checked At','checked_at','string')],
        'DQSource','Batch-wide quality checks, independent of review slicers. Local preview checks are not Airflow run results.')
    table('Build',[('Mode','mode','string'),('Raw Records','raw','int64'),('Accepted Records','accepted','int64'),('Rejected Records','rejected','int64'),('Duplicate Records','duplicates','int64'),('First Date','first_date','dateTime'),('Last Date','last_date','dateTime'),('Built At','built_at','string')],
        'BuildSource','Batch-wide reconciliation and source mode. This table intentionally has no relationships to review dimensions.')
    # Local-only diagnostic outcomes. Production uses Quality + Build rather than fabricated rejection distributions.
    table('Outcomes',[('Outcome','outcome','string'),('Records','records','int64')],
        'OutcomeSource',
        'Reconciliation counts across all records. Local rejection reasons are detailed; production uses batch totals.',
        [dict(name='Outcome Records',expression='SUM(Outcomes[Records])',formatString='#,0',lineageTag=uid())])
    model=dict(name='MagazineFeedback',compatibilityLevel=1567,model=dict(culture='en-US',defaultPowerBIDataSourceVersion='powerBI_V3',
        sourceQueryCulture='en-US',tables=tables,expressions=expressions,
        relationships=[dict(name=uid(),fromTable='Reviews',fromColumn='Product ID',toTable='Products',toColumn='Product ID'),
                       dict(name=uid(),fromTable='Reviews',fromColumn='Review Date',toTable='Dates',toColumn='Date')],
        annotations=[dict(name='PBI_QueryOrder',value=json.dumps([t['name'] for t in tables])),dict(name='__PBI_TimeIntelligenceEnabled',value='0')]))
    dump(MODEL/'model.bim',model)
    dump(MODEL/'definition.pbism',{'$schema':SCHEMA+'semanticModel/definitionProperties/1.0.0/schema.json','version':'1.0','settings':{}})
    dump(OUT/'MagazineFeedback.pbip',{'version':'1.0','artifacts':[{'report':{'path':'MagazineFeedback.Report'}}],'settings':{'enableAutoRecovery':True}})
    dump(REPORT/'definition.pbir',{'$schema':SCHEMA+'report/definitionProperties/1.0.0/schema.json','version':'4.0','datasetReference':{'byPath':{'path':'../MagazineFeedback.SemanticModel'}}})

def lit(value):
    if isinstance(value,bool): v='true' if value else 'false'
    elif isinstance(value,(int,float)): v=str(value)+'D'
    else: v="'"+str(value).replace("'","''")+"'"
    return {'expr':{'Literal':{'Value':v}}}

def color(value): return {'solid':{'color':lit(value)}}
def obj(**props): return [{'properties':props}]
def field(table,col,measure=False):
    return {('Measure' if measure else 'Column'):{'Expression':{'SourceRef':{'Entity':table}},'Property':col}}
def projection(table,col,measure=False,label=None):
    p={'field':field(table,col,measure),'queryRef':f'{table}.{col}','nativeQueryRef':col}
    if label: p['displayName']=label
    return p

def build_report():
    definition=REPORT/'definition'
    dump(definition/'version.json',{'$schema':SCHEMA+'report/definition/versionMetadata/1.0.0/schema.json','version':'2.0.0'})
    theme={'name':'Magazine Editorial','dataColors':['#157F86','#E6AA45','#E56B6F','#4D6C9D','#6C65A5','#92B8AD'],
        'background':'#F3F5F9','foreground':'#13243B','tableAccent':'#157F86',
        'textClasses':{'title':{'fontFace':'Segoe UI Semibold','fontSize':14,'color':'#13243B'},'label':{'fontFace':'Segoe UI','fontSize':11,'color':'#52647A'},'callout':{'fontFace':'Segoe UI Semibold','fontSize':30,'color':'#13243B'}}}
    dump(REPORT/'StaticResources'/'RegisteredResources'/'Editorial.json',theme)
    dump(definition/'report.json',{'$schema':SCHEMA+'report/definition/report/2.0.0/schema.json',
        'themeCollection':{'baseTheme':{'name':'CY24SU06','reportVersionAtImport':'5.55','type':'SharedResources'},
            'customTheme':{'name':'Editorial','reportVersionAtImport':'5.55','type':'RegisteredResources'}},
        'resourcePackages':[{'name':'RegisteredResources','type':'RegisteredResources','items':[{'name':'Editorial','path':'Editorial.json','type':'CustomTheme'}]}],
        'settings':{'useStylableVisualContainerHeader':True,'exportDataMode':'AllowSummarized','defaultDrillFilterOtherVisuals':True}})
    pages=[]
    z=0
    def visual(page,name,typ,x,y,w,h,roles=None,title=None,objects=None,bg='#FFFFFF',sort=None):
        nonlocal z
        z+=1
        config={'visualType':typ,'drillFilterOtherVisuals':True,
            'visualContainerObjects':{
                'background':obj(show=lit(True),color=color(bg),transparency=lit(0)),
                'border':obj(show=lit(True),color=color('#E4E9F0'),radius=lit(10)),
                'visualHeader':obj(show=lit(False)),
                'padding':obj(top=lit(12),bottom=lit(10),left=lit(16),right=lit(16))}}
        if title:
            config['visualContainerObjects']['title']=obj(show=lit(True),text=lit(title),fontSize=lit(13),fontColor=color('#13243B'),bold=lit(True),titleWrap=lit(True))
        if roles:
            config['query']={'queryState':{k:{'projections':v} for k,v in roles.items()}}
        if sort:
            config['query']['sortDefinition']={'sort':[{'field':field(*sort[:3]),'direction':sort[3]}],'isDefaultSort':False}
        if objects: config['objects']=objects
        data={'$schema':SCHEMA+'report/definition/visualContainer/2.1.0/schema.json','name':name,
            'position':{'x':x,'y':y,'width':w,'height':h,'z':z,'tabOrder':z},'visual':config}
        dump(definition/'pages'/page/'visuals'/name/'visual.json',data)
        return name
    def text(page,name,text,x,y,w,h,size=12,fg='#52647A',bg='#F3F5F9',bold=False):
        objects={'general':obj(paragraphs=[{'textRuns':[{'value':text,'textStyle':{'fontFamily':'Segoe UI','fontSize':f'{size}pt','color':fg,'fontWeight':'bold' if bold else 'normal'}}]}])}
        visual(page,name,'textbox',x,y,w,h,objects=objects,bg=bg)
        p=definition/'pages'/page/'visuals'/name/'visual.json'
        d=json.loads(p.read_text(encoding='utf-8'));d['visual']['visualContainerObjects']['border']=obj(show=lit(False));d['visual']['visualContainerObjects']['padding']=obj(top=lit(4),bottom=lit(4),left=lit(12),right=lit(12));dump(p,d)
    def card(page,name,measure,title,x,y,w=265,h=108,accent='#13243B',table='Reviews'):
        visual(page,name,'card',x,y,w,h,roles={'Values':[projection(table,measure,True,title)]},
            objects={'labels':obj(color=color(accent),fontSize=lit(29),labelDisplayUnits=lit(1)),
                     'categoryLabels':obj(show=lit(True),color=color('#52647A'),fontSize=lit(11)),
                     'wordWrap':obj(show=lit(True))})
    def slicer(page,name,table,col,title,x,y,w=260):
        visual(page,name,'slicer',x,y,w,78,roles={'Values':[projection(table,col)]},title=title,
            objects={'data':obj(mode=lit('Dropdown')),'header':obj(show=lit(False)),
                'selection':obj(selectAllCheckboxEnabled=lit(True),singleSelect=lit(False))})
    def base(page,title,subtitle,num,filters=True):
        pages.append(page)
        dump(definition/'pages'/page/'page.json',{'$schema':SCHEMA+'report/definition/page/1.4.0/schema.json','name':page,'displayName':f'{num:02d}  {title}',
            'displayOption':'FitToPage','width':1440,'height':900,'objects':{'background':obj(color=color('#F3F5F9'),transparency=lit(0))}})
        text(page,'header',title,24,18,1392,100,29,'#FFFFFF','#13243B',True)
        text(page,'subtitle',subtitle,44,76,1345,33,10,'#BCD0DF','#13243B')
        text(page,'footer','CUSTOMER FEEDBACK PIPELINE    /    MAGAZINE SUBSCRIPTIONS    /    Source mode and lineage: see Data quality',24,856,1392,40,9)
        if filters:
            slicer(page,'year','Dates','Year','Review year',24,136,205)
            slicer(page,'publisher','Products','Publisher','Publisher',245,136,345)
            slicer(page,'magazine','Products','Magazine','Magazine / product',606,136,525)
            slicer(page,'purchase','Reviews','Purchase','Purchase verification',1147,136,269)
    def chart(page,name,typ,x,y,w,h,title,category,metrics,sort=None,series=None):
        roles={'Category':[projection(*category)],'Y':[projection('Reviews',m,True) for m in metrics]}
        if series: roles['Series']=[projection(*series)]
        objects={'legend':obj(show=lit(bool(series)),position=lit('Top')),
            'categoryAxis':obj(show=lit(True),fontSize=lit(10),showAxisTitle=lit(False),labelColor=color('#52647A')),
            'valueAxis':obj(show=lit(True),fontSize=lit(10),showAxisTitle=lit(False),labelColor=color('#52647A'),gridlineColor=color('#E8EDF3')),
            'labels':obj(show=lit(typ!='lineChart'),fontSize=lit(10),color=color('#13243B'))}
        if typ=='lineChart':
            objects['categoryAxis'][0]['properties'].update(axisType=lit('Scalar'),labelColor=color('#52647A'))
        if typ=='barChart':
            objects['categoryAxis'][0]['properties']['minimumCategoryWidth']=lit(14)
        visual(page,name,typ,x,y,w,h,roles,title,objects,sort=sort)
    def tablevis(page,name,x,y,w,h,title,cols):
        roles={'Values':[projection(*c) for c in cols]}
        formatting={
            'grid':obj(gridVertical=lit(False),gridHorizontal=lit(True),rowPadding=lit(0 if name=='checks' else 5)),
            'columnHeaders':obj(fontColor=color('#FFFFFF'),backColor=color('#157F86'),fontSize=lit(11),wordWrap=lit(False)),
            'values':obj(fontColorPrimary=color('#13243B'),backColorPrimary=color('#FFFFFF'),backColorSecondary=color('#F4F7FA'),fontSize=lit(10),wordWrap=lit(False)),
            'total':obj(totals=lit(False))}
        widths={'checks':[90,310,100,800],'comparison':[570,280,110,120,130,140],
            'reviews':[140,140,300,70,115,260,700,120,100]}[name]
        formatting['columnWidth']=[{'properties':{'value':lit(width)},'selector':{'metadata':f'{c[0]}.{c[1]}'}} for c,width in zip(cols,widths)]
        visual(page,name,'tableEx',x,y,w,h,roles,title,objects=formatting,sort=('Reviews','Review Volume',True,'Descending') if name=='comparison' else (('Reviews','Review Date',False,'Descending') if name=='reviews' else None))

    p='overview'
    base(p,'Customer voice, at a glance','Review volume, ratings and purchase verification | Rating favorability is separate from AI sentiment',1)
    for n,m,t,x in [('reviews','Reviews','Accepted reviews',24),('rating','Average Rating','Average rating / 5',307),('products','Reviewed Products','Reviewed magazines',590),('verified','Verified Share','Verified purchases',873),('favorable','Favorable Share','4-5 star share',1156)]:
        card(p,n,m,t,x,234,260)
    chart(p,'trend','lineChart',24,364,885,284,'Monthly review volume',('Dates','Month Start'),['Review Volume'],('Dates','Month Start',False,'Ascending'))
    chart(p,'ratings','clusteredColumnChart',929,364,487,284,'Rating distribution | 1 to 5 stars',('Reviews','Rating'),['Reviews'],('Reviews','Rating',False,'Ascending'))
    chart(p,'publishers','barChart',24,668,885,184,'Leading publishers | top 5 by review volume',('Products','Publisher'),['Top 5 Publisher Reviews'],('Reviews','Top 5 Publisher Reviews',True,'Descending'))
    text(p,'guide','READ THIS REPORT\nSelect a year, publisher or magazine to explore the same review population.\n\nThese are customer reviews. Review counts and ratings do not measure subscription sales, revenue or churn.',929,668,487,184,12)

    p='products'
    base(p,'Magazines & publishers','Compare review volume and customer ratings | Click a bar to filter the detailed comparison',2)
    card(p,'count','Reviews','Accepted reviews',24,234,332)
    card(p,'avg','Average Rating','Average rating / 5',376,234,332)
    card(p,'low','Unfavorable Share','1-2 star share',728,234,332,accent='#C75361')
    card(p,'votes','Helpful Votes','Helpful votes',1080,234,336)
    chart(p,'topmagazines','barChart',24,364,686,310,'Top magazines by review volume',('Products','Magazine'),['Top Product Reviews'],('Reviews','Top Product Reviews',True,'Descending'))
    chart(p,'toppublishers','barChart',730,364,686,310,'Top publishers by review volume',('Products','Publisher'),['Top Publisher Reviews'],('Reviews','Top Publisher Reviews',True,'Descending'))
    tablevis(p,'comparison',24,694,1392,158,'Product comparison | scroll for more magazines',[
        ('Products','Magazine'),('Products','Publisher'),('Reviews','Review Volume',True),('Reviews','Average Rating',True),('Reviews','Favorable Share',True),('Reviews','Unfavorable Share',True)])

    p='sentiment'
    base(p,'AI sentiment & coverage','Only successful model outputs count as sentiment | Confidence is a model score, not measured accuracy',3)
    card(p,'scored','Scored Reviews','Successfully scored',24,234,332)
    card(p,'coverage','Model Coverage','Model coverage',376,234,332)
    card(p,'pending','Pending Reviews','Awaiting model',728,234,332,accent='#B57C23')
    card(p,'failed','Failed Reviews','Inference failures',1080,234,336,accent='#C75361')
    visual(p,'pendingnotice','card',24,364,1392,118,{'Values':[projection('Reviews','Model Note',True)]},objects={'labels':obj(fontSize=lit(14),color=color('#75541D')),'categoryLabels':obj(show=lit(False)),'wordWrap':obj(show=lit(True))},bg='#FFF5DE')
    chart(p,'sentimentmix','clusteredColumnChart',24,502,686,228,'Model sentiment | successful results only',('Reviews','Sentiment'),['Scored Chart Reviews'])
    chart(p,'sentimenttrend','lineChart',730,502,686,228,'Scored reviews over time',('Dates','Month Start'),['Scored Chart Reviews'],('Dates','Month Start',False,'Ascending'),('Reviews','Sentiment'))
    card(p,'positive','Positive Share Label','Positive / scored reviews',24,750,446,102,accent='#157F86')
    card(p,'negative','Negative Share Label','Negative / scored reviews',497,750,446,102,accent='#C75361')
    card(p,'confidence','Confidence Label','Average model confidence',970,750,446,102)

    p='quality'
    base(p,'Data quality & lineage','Batch-wide diagnostics | Local preparation checks are separate from the team Airflow / Spark quality results',4,False)
    for n,m,t,x in [('raw','Raw Records','Raw source records',24),('accepted','Accepted Records','Accepted reviews',307),('duplicates','Duplicate Records','Duplicates removed',590),('rejected','Rejected Records','Rejected records',873),('delta','Reconciliation Delta','Reconciliation delta',1156)]:
        card(p,n,m,t,x,136,260)
    text(p,'reconciliation','RECONCILIATION   Raw records = Accepted reviews + Duplicates removed + Rejected records\nLocal preview key: product + user + SHA-256(normalized lowercase review text). Original JSONL files are preserved.',24,262,1392,80,12,'#264E56','#E2F1F0')
    visual(p,'outcomes','clusteredColumnChart',24,362,560,264,{'Category':[projection('Outcomes','Outcome')],'Y':[projection('Outcomes','Outcome Records',True)]},'Record disposition | all source rows',{'labels':obj(show=lit(True),labelDisplayUnits=lit(1))})
    card(p,'acceptance','Acceptance Rate','Accepted / raw records',604,362,392,122)
    card(p,'passed','Passed Checks','Checks passed',1016,362,400,122)
    text(p,'lineage','LOCAL MODE: source files → preview preparation → Power BI\nUTC timestamps • HTML / URL cleanup • text deduplication\nPRODUCTION MODE: team silver + gold tables → BI views → Power BI\nLocal checks do not execute or certify the team pipeline.',604,504,812,122,11)
    visual(p,'sourcemode','card',604,596,812,38,{'Values':[projection('Reviews','Dataset Mode',True)]},objects={'labels':obj(fontSize=lit(10),color=color('#157F86')),'categoryLabels':obj(show=lit(False))})
    tablevis(p,'checks',24,646,1392,206,'Quality checks | entire local preparation batch',[
        ('Quality','Stage'),('Quality','Check'),('Quality','Result'),('Quality','Details')])

    p='explorer'
    base(p,'Review explorer','Read the customer evidence behind the metrics | Filter first, then scroll the review table',5)
    slicer(p,'stars','Reviews','Rating','Star rating',24,234,220)
    slicer(p,'band','Reviews','Rating Band','Rating favorability',264,234,340)
    slicer(p,'modelstatus','Reviews','Status','Model processing status',624,234,340)
    card(p,'selected','Reviews','Selected reviews',984,234,432,102)
    tablevis(p,'reviews',24,356,1392,496,'Customer review detail | scroll right for full text and model fields',[
        ('Reviews','Source Record ID'),('Reviews','Review Date'),('Products','Product Title'),('Reviews','Rating'),('Reviews','Purchase'),('Reviews','Review Title'),('Reviews','Review Text'),('Reviews','Sentiment'),('Reviews','Status')])
    dump(definition/'pages'/'pages.json',{'$schema':SCHEMA+'report/definition/pagesMetadata/1.0.0/schema.json','pageOrder':pages,'activePageName':'overview'})
    from simplify_copy import simplify
    simplify()
    print(f'Built model with {len(json.loads((MODEL/"model.bim").read_text(encoding="utf-8"))["model"]["tables"])} tables and report with {len(pages)} pages')

if __name__=='__main__':
    prepare()
    build_model()
    build_report()
