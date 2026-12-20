"""Inspect reducer output partitions without rereading input records."""
import argparse
import json
from pathlib import Path
from statistics import mean, pstdev

def inspect(source):
    parts=[]
    for path in sorted(Path(source).glob('part-*')):
        groups=contributions=0
        with path.open(encoding='ascii') as f:
            for line in f:
                _,n,_=line.rstrip('\r\n').split('\t'); groups+=1; contributions+=int(n)
        parts.append(dict(file=path.name,groups=groups,contributions=contributions))
    def ratio(key):
        values=[p[key] for p in parts]
        return max(values)/mean(values) if values and sum(values) else None
    return dict(partitions=parts,max_to_mean_groups=ratio('groups'),max_to_mean_contributions=ratio('contributions'))

if __name__=='__main__':
    p=argparse.ArgumentParser(); p.add_argument('source'); a=p.parse_args(); print(json.dumps(inspect(a.source),indent=2))
