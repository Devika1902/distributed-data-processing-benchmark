"""Generate deterministic, headerless integer CSV shards."""
import argparse
from pathlib import Path
import json
import numpy as np
import pandas as pd

COLS = ['order_id', 'product', 'customer', 'quantity', 'price_cents', 'timestamp', 'region']

def generate(root, rows, shards=16, seed=20261220):
    dest = Path(root) / str(rows)
    manifest = dest / 'manifest.json'
    spec = dict(rows=rows, shards=shards, seed=seed, schema=COLS, version=1)
    if manifest.exists() and json.loads(manifest.read_text()) == spec and all(
        (dest / f'part-{i:03}.csv').exists() for i in range(shards)
    ):
        return dest
    dest.mkdir(parents=True, exist_ok=True)
    for i in range(shards):
        start, end = rows*i//shards, rows*(i+1)//shards
        rng = np.random.default_rng(np.random.SeedSequence([seed, i]))
        with (dest / f'part-{i:03}.csv').open('w', newline='', encoding='ascii') as f:
            for offset in range(start, end, 100_000):
                n = min(100_000, end-offset)
                # A hot product and region deliberately introduce mild skew.
                product = rng.integers(1, 20001, n)
                product[rng.random(n) < .12] = 1
                region = rng.choice(12, n, p=[.30,.15,.12,.09,.08,.07,.05,.04,.03,.03,.02,.02])
                frame = pd.DataFrame(dict(order_id=np.arange(offset,offset+n,dtype=np.int64),
                    product=product, customer=rng.integers(1,100001,n),
                    quantity=rng.integers(1,9,n), price_cents=rng.integers(100,50001,n),
                    timestamp=1735689600 + rng.integers(0,365*86400,n), region=region))
                frame.to_csv(f, index=False, header=False)
    manifest.write_text(json.dumps(spec, indent=2))
    return dest

if __name__ == '__main__':
    p=argparse.ArgumentParser(); p.add_argument('--root',default='data'); p.add_argument('--rows',type=int,nargs='+',default=[100000,1000000,10000000]); p.add_argument('--shards',type=int,default=16)
    a=p.parse_args()
    for n in a.rows: print(generate(a.root,n,a.shards), flush=True)
