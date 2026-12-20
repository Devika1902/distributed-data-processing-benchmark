"""Summarize measured trials as Markdown. No benchmark execution occurs here."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
from statistics import median

def load(paths):
    return [t for p in paths for t in json.loads(Path(p).read_text())['trials']]

def make_report(trials):
    groups=defaultdict(list)
    for t in trials:
        groups[t['rows'],t['engine'],t['workers'],t.get('shuffle_mode','standard')].append(t)
    lines=['# Measured results','',
           'Values are medians across fresh-process trials. RSS is the sampled peak of the process tree. CPU cores is CPU seconds divided by elapsed seconds.','',
           '| Rows | Engine | Workers | Trials | Seconds | Rows/s | Peak MiB | CPU cores | Speedup vs 1 worker | Efficiency |',
           '|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|']
    for (n,e,w,mode),ts in sorted(groups.items()):
        if mode!='standard': continue
        sec=median(t['seconds'] for t in ts)
        base=groups.get((n,e,1,mode)); speed=median(t['seconds'] for t in base)/sec if base else None
        lines.append(f"| {n:,} | {e} | {w} | {len(ts)} | {sec:.2f} | {n/sec:,.0f} | {median(t['peak_tree_rss_bytes'] for t in ts)/2**20:.0f} | {median(t['mean_cpu_cores'] for t in ts):.2f} | {speed:.2f} | {speed/w:.2f} |" if speed else
                     f"| {n:,} | {e} | {w} | {len(ts)} | {sec:.2f} | {n/sec:,.0f} | {median(t['peak_tree_rss_bytes'] for t in ts)/2**20:.0f} | {median(t['mean_cpu_cores'] for t in ts):.2f} | — | — |")
    lines+=['','## Shuffle metrics','','| Rows | Engine | Workers | Mode | Shuffle read MiB | Shuffle write / map output MiB |','|---:|---|---:|---|---:|---:|']
    for (n,e,w,mode),ts in sorted(groups.items()):
        if e=='pandas': continue
        metrics=[t['engine_metrics'] for t in ts]
        read=median(m.get('shuffle_read_bytes',m.get('reduce_shuffle_bytes',0)) for m in metrics)/2**20
        write=median(m.get('shuffle_write_bytes',m.get('map_output_bytes',0)) for m in metrics)/2**20
        lines.append(f'| {n:,} | {e} | {w} | {mode} | {read:.2f} | {write:.2f} |')
    lines+=['','Hadoop map output bytes are pre-combiner logical bytes. Spark shuffle write bytes are physical shuffle bytes. These columns have different definitions. Local shuffle does not measure network traffic.','']
    return '\n'.join(lines)

if __name__=='__main__':
    p=argparse.ArgumentParser(); p.add_argument('inputs',nargs='+'); p.add_argument('--output',required=True); a=p.parse_args()
    output=Path(a.output); output.parent.mkdir(parents=True,exist_ok=True)
    output.write_text(make_report(load(a.inputs)),encoding='utf-8')
