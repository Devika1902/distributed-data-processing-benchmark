"""Derive business-facing reports from any verified engine output."""
import argparse
import csv
from datetime import date, timedelta
from pathlib import Path
from .regions import REGIONS

def export(source, target):
    target=Path(target); target.mkdir(parents=True,exist_ok=True)
    groups={tag:[] for tag in 'PCDRG'}
    for path in sorted(Path(source).glob('part-*')):
        with path.open(encoding='ascii') as f:
            for line in f:
                key,n,cents=line.rstrip('\r\n').split('\t'); tag,*parts=key.split('|')
                groups[tag].append([*map(int,parts),int(n),int(cents)])
    def write(name, header, rows):
        with (target/name).open('w',newline='',encoding='utf-8') as f:
            w=csv.writer(f); w.writerow(header); w.writerows(rows)
    write('revenue_by_product_region.csv',['product','region','transactions','revenue_cents'],sorted(groups['G']))
    write('transactions_by_customer.csv',['customer','transactions'],([k,n] for k,n,c in sorted(groups['C'])))
    write('daily_sales.csv',['utc_epoch_day','transactions','revenue_cents','utc_date'],
          ([d,n,c,str(date(1970,1,1)+timedelta(days=d))] for d,n,c in sorted(groups['D'])))
    write('top_products.csv',['product','transactions','revenue_cents'],sorted(groups['P'],key=lambda x:(-x[2],x[0]))[:10])
    write('region_aov.csv',['region','transactions','revenue_cents','average_order_value_cents','market'],
          ([k,n,c,round(c/n,2),REGIONS[k]] for k,n,c in sorted(groups['R'])))

if __name__=='__main__':
    p=argparse.ArgumentParser(); p.add_argument('source'); p.add_argument('target'); a=p.parse_args(); export(a.source,a.target)
