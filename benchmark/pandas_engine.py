"""Bounded-memory pandas aggregation using chunk-level partial sums."""
import argparse
from pathlib import Path
import pandas as pd
from .generate import COLS

def run(source, output, chunk=250000):
    partial = {}
    for path in sorted(Path(source).glob('part-*.csv')):
        for df in pd.read_csv(path, names=COLS, dtype='int64', chunksize=chunk):
            df['cents'] = df.quantity * df.price_cents
            df['day'] = df.timestamp // 86400
            df['n'] = 1
            for tag, cols in [('P',['product']),('C',['customer']),('D',['day']),('R',['region']),('G',['product','region'])]:
                g = df.groupby(cols, sort=False, observed=True)[['n','cents']].sum()
                if tag in partial:
                    partial[tag] = partial[tag].add(g, fill_value=0).astype('int64')
                else:
                    partial[tag] = g
    out = Path(output); out.mkdir(parents=True, exist_ok=True)
    with (out / 'part-00000').open('w', encoding='ascii', newline='') as f:
        for tag, g in partial.items():
            for key, n, cents in g.itertuples(name=None):
                parts = key if isinstance(key, tuple) else (key,)
                f.write(f"{tag}|{'|'.join(map(str,parts))}\t{n}\t{cents}\n")

if __name__ == '__main__':
    p=argparse.ArgumentParser(); p.add_argument('source'); p.add_argument('output'); a=p.parse_args(); run(a.source,a.output)
