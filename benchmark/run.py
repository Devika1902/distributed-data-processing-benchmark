"""Compile, execute, monitor and verify benchmark trials."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import time
import psutil
from .generate import generate

ROOT = Path(__file__).resolve().parents[1]
OPENS = ['java.base/java.lang','java.base/java.lang.invoke','java.base/java.lang.reflect',
         'java.base/java.io','java.base/java.net','java.base/java.nio','java.base/java.util',
         'java.base/java.util.concurrent','java.base/java.util.concurrent.atomic',
         'java.base/sun.nio.ch','java.base/sun.nio.cs','java.base/sun.security.action',
         'java.base/sun.util.calendar','java.security.jgss/sun.security.krb5']

def spark_jars():
    if os.environ.get('BENCHMARK_SPARK_JARS'):
        return Path(os.environ['BENCHMARK_SPARK_JARS'])
    import pyspark
    return Path(pyspark.__file__).resolve().parent / 'jars'

def compile_java():
    build=ROOT/'build'/'classes'; build.mkdir(parents=True,exist_ok=True)
    cp=str(spark_jars()/'*')
    subprocess.run(['javac','--release','17','-proc:none','-cp',cp,'-d',str(build),*map(str,sorted((ROOT/'java').glob('*.java')))],check=True)
    manifest=ROOT/'build'/'manifest.mf'
    manifest.write_text('Premain-Class: WindowsCompatibilityAgent\n\n',encoding='ascii')
    subprocess.run(['jar','cfm',str(ROOT/'build'/'benchmark.jar'),str(manifest),'-C',str(build),'.'],check=True)

def monitor(cmd, log, env):
    start=time.perf_counter(); peaks={}; cpu={}; read={}; written={}; peak_rss=0
    with log.open('wb') as f:
        proc=subprocess.Popen(cmd,cwd=ROOT,stdout=f,stderr=subprocess.STDOUT,env=env)
        root=psutil.Process(proc.pid)
        while True:
            try: processes=[root]+root.children(recursive=True)
            except psutil.Error: processes=[]
            rss=0
            for p in processes:
                try:
                    ident=(p.pid,p.create_time()); rss+=p.memory_info().rss
                    t=p.cpu_times(); cpu[ident]=max(cpu.get(ident,0),t.user+t.system)
                    io=p.io_counters(); read[ident]=max(read.get(ident,0),io.read_bytes); written[ident]=max(written.get(ident,0),io.write_bytes)
                except (psutil.Error,AttributeError): pass
            peak_rss=max(peak_rss,rss)
            if proc.poll() is not None: break
            time.sleep(.1)
    elapsed=time.perf_counter()-start
    if proc.returncode: raise RuntimeError(f'Exit {proc.returncode}; see {log}')
    return dict(seconds=elapsed,peak_tree_rss_bytes=peak_rss,cpu_seconds=sum(cpu.values()),
                mean_cpu_cores=sum(cpu.values())/elapsed,process_read_bytes=sum(read.values()),process_write_bytes=sum(written.values()))

def fingerprint(folder):
    # Order-independent multiset digest, outside the timed interval.
    total=0; xor=0; count=0; modulus=1<<256
    for path in sorted(folder.glob('part-*')):
        with path.open('rb') as f:
            for line in f:
                h=int.from_bytes(hashlib.sha256(line.rstrip(b'\r\n')).digest(),'big')
                total=(total+h)%modulus; xor^=h; count+=1
    return dict(rows=count,sum_sha256=f'{total:064x}',xor_sha256=f'{xor:064x}')

def java_command(engine, source, output, workers, partitions, metrics, heap, shuffle_mode):
    temp=ROOT/'build'/'tmp'; temp.mkdir(parents=True,exist_ok=True)
    cp=os.pathsep.join([str(ROOT/'build'/'benchmark.jar'),str(spark_jars()/'*')])
    cmd=['java',f'-Xmx{heap}',*[f'--add-opens={s}=ALL-UNNAMED' for s in OPENS],
         f'-Djava.io.tmpdir={temp}',
         f'-Dlog4j.configurationFile={ROOT / "java" / "log4j2.xml"}',
         f'-Dbenchmark.metrics={metrics}', '-cp',cp]
    if os.name=='nt': cmd.insert(1, f'-javaagent:{ROOT / "build" / "benchmark.jar"}')
    return cmd+(['MapReduceBenchmark'] if engine=='mapreduce' else ['SparkBenchmark'])+[source.resolve().as_uri(),output.resolve().as_uri(),str(workers),str(partitions),shuffle_mode]

def main():
    p=argparse.ArgumentParser(); p.add_argument('--rows',type=int,nargs='+',default=[100000,1000000,10000000]); p.add_argument('--workers',type=int,nargs='+',default=[1,2,4]); p.add_argument('--engines',nargs='+',choices=['pandas','mapreduce','spark'],default=['pandas','mapreduce','spark']); p.add_argument('--repeats',type=int,default=1); p.add_argument('--heap',default='640m'); p.add_argument('--run-id',default='study'); p.add_argument('--no-generate',action='store_true')
    p.add_argument('--shuffle-mode',choices=['standard','raw'],default='standard',help='raw disables Hadoop combiner and repartitions Spark before aggregation')
    a=p.parse_args()
    if any(n<1 for n in a.rows+a.workers) or a.repeats<1: p.error('rows, workers and repeats must be positive')
    if set(a.engines)-{'pandas'}: compile_java()
    raw=ROOT/'results'/'raw'/a.run_id; raw.mkdir(parents=True,exist_ok=True)
    summary=ROOT/'results'/f'{a.run_id}.json'; records=[]
    env=os.environ.copy(); env.pop('HADOOP_HOME',None); env.pop('hadoop_home',None)
    env['SPARK_LOCAL_IP']='127.0.0.1'
    temp=ROOT/'build'/'tmp'; temp.mkdir(parents=True,exist_ok=True)
    env['SPARK_LOCAL_DIRS']=str(temp)
    meta=dict(platform=platform.platform(),python=sys.version,logical_cpus=psutil.cpu_count(),physical_cpus=psutil.cpu_count(logical=False),
              total_memory_bytes=psutil.virtual_memory().total,available_memory_at_start=psutil.virtual_memory().available,
              java=subprocess.run(['java','-version'],capture_output=True,text=True).stderr.strip(),heap=a.heap,
              mode='single host; Hadoop LocalJobRunner and Spark local threads',timing='fresh process including startup, read, aggregation and output; validation excluded')
    for n in a.rows:
        source=ROOT/'data'/str(n) if a.no_generate else generate(ROOT/'data',n)
        expected=None
        for rep in range(a.repeats):
            for engine in a.engines:
                for workers in ([1] if engine=='pandas' else a.workers):
                    name=f'{n}-{engine}-w{workers}-r{rep}'
                    out=raw/name; log=raw/(name+'.log'); metric=raw/(name+'.json')
                    if out.exists(): raise FileExistsError(f'{out} exists; choose a fresh --run-id')
                    print(f'Running {name}',flush=True)
                    if engine=='pandas': cmd=[sys.executable,'-m','benchmark.pandas_engine',str(source),str(out)]
                    else: cmd=java_command(engine,source,out,workers,max(2,workers*2),metric,a.heap,a.shuffle_mode)
                    stats=monitor(cmd,log,env)
                    digest=fingerprint(out)
                    if expected is None: expected=digest
                    if digest!=expected: raise AssertionError(f'Output mismatch for {name}: {digest} != {expected}')
                    record=dict(rows=n,engine=engine,workers=workers,repeat=rep,shuffle_mode=a.shuffle_mode,**stats,records_per_second=n/stats['seconds'],
                                engine_metrics=json.loads(metric.read_text()) if metric.exists() else {},fingerprint=digest)
                    records.append(record)
                    summary.write_text(json.dumps(dict(metadata=meta,trials=records),indent=2))
                    print(f"  {stats['seconds']:.2f}s, {stats['peak_tree_rss_bytes']/2**20:.0f} MiB, verified",flush=True)

if __name__=='__main__': main()
