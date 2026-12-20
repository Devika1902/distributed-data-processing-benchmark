"""Check that saved trials agree on outputs and input counts."""
import argparse
import json
from pathlib import Path

def verify(paths):
    fingerprints={}; count=0
    for path in paths:
        for trial in json.loads(Path(path).read_text(encoding='utf-8'))['trials']:
            n=trial['rows']; fingerprint=trial['fingerprint']; count+=1
            if n in fingerprints and fingerprints[n]!=fingerprint:
                raise ValueError(f'Fingerprint mismatch at {path}, {n} rows')
            fingerprints[n]=fingerprint
            if trial['engine']=='mapreduce' and trial['engine_metrics'].get('map_input_records')!=n:
                raise ValueError(f'Map input count mismatch at {path}, {n} rows')
    return count,sorted(fingerprints)

if __name__=='__main__':
    p=argparse.ArgumentParser(); p.add_argument('inputs',nargs='+'); a=p.parse_args()
    count,sizes=verify(a.inputs); print(f'Verified {count} trials across sizes {sizes}')
