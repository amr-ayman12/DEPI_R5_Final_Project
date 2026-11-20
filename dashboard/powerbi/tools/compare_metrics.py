"""Compare the running model with independent CSV aggregations, including combined filters."""
import csv, json, math
from pathlib import Path
from collections import defaultdict
ROOT=Path(__file__).resolve().parents[1]
V=ROOT/'validation'
expected=json.loads((V/'expected_metrics.json').read_text(encoding='utf-8'))
live=json.loads((V/'live_metrics.json').read_text(encoding='utf-8-sig'))
if isinstance(live,list): live=live[0]
mapping={'Reviews':expected['counts']['clean'],'AverageRating':expected['average_rating'],
    'Products':expected['reviewed_products'],'VerifiedShare':expected['verified_share'],
    'FavorableShare':expected['favorable_share'],'Scored':0,'Pending':expected['counts']['clean'],
    'Failed':0,'Coverage':0,'PositiveShare':None,'Confidence':None,
    'Raw':expected['counts']['raw'],'Accepted':expected['counts']['clean'],
    'Rejected':expected['counts']['rejected'],'Duplicates':expected['counts']['duplicates'],
    'Delta':0,'PassedChecks':6,'FailedChecks':0}
for name,value in mapping.items():
    actual=live[f'[{name}]']
    assert actual is None if value is None else math.isclose(actual,value,rel_tol=1e-12,abs_tol=1e-12),(name,value,actual)
products={r['product_id']:r for r in csv.DictReader((ROOT/'data/products.csv').open(encoding='utf-8-sig'))}
groups=[defaultdict(lambda:[0,0]),defaultdict(lambda:[0,0]),defaultdict(lambda:[0,0])]
for r in csv.DictReader((ROOT/'data/reviews.csv').open(encoding='utf-8-sig')):
    # Power BI's en-US semantic model collation groups strings case-insensitively.
    y=int(r['review_date'][:4]);p=products[r['product_id']]['store'].casefold();rating=int(r['rating'])
    for g,k in zip(groups,[y,p,(y,p)]):g[k][0]+=1;g[k][1]+=rating
checks=[]
for file,g in zip(['live_years.json','live_publishers.json','live_year_publishers.json'],groups):
    rows=json.loads((V/file).read_text(encoding='utf-8-sig'))
    nonzero=0
    for r in rows:
        key=(r['Dates[Year]'],r['Products[Publisher]'].casefold()) if file=='live_year_publishers.json' else (r['Dates[Year]'] if file=='live_years.json' else r['Products[Publisher]'].casefold())
        n,s=g.get(key,(0,0))
        assert r['[Reviews]']==n,(file,key,n,r)
        if n:
            assert math.isclose(r['[AverageRating]'],s/n,rel_tol=1e-12,abs_tol=1e-12),(file,key)
            nonzero+=1
    assert nonzero==len(g),(file,nonzero,len(g))
    checks.append({'query':file,'rows_checked':len(rows),'nonempty_groups':nonzero})
result={'overall_metrics_matched':len(mapping),'grouped_filter_checks':checks,'result':'PASS'}
(V/'reconciliation_checks.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
print(json.dumps(result,indent=2))
