# Distributed processing benchmark study

## Finding

No crossover was observed on this host. Pandas was fastest at every tested volume, including 30 million orders. Spark and Hadoop both benefited from additional local concurrency at 10 million rows, but neither beat the bounded-memory pandas implementation. The experiment does not establish a crossover for a multi-host cluster.

At 10 million rows, pandas took 14.06 seconds, Spark with eight local workers took 20.27 seconds and Hadoop with eight took 22.27 seconds. At 30 million rows, the respective times were 33.09, 43.63 and 68.85 seconds. The 30-million and eight-worker configurations each have one trial, so their differences should be treated as preliminary.

## Method

The host reported 16 logical CPUs, 12 physical cores and 16.8 GB of RAM. The recorded runs used Windows, Python 3.11, pandas 2.3.3, NumPy 1.26.2, Java 21 and Spark 3.5.1 with Hadoop 3.3.4 client libraries. The Java heap was capped at 640 MiB. Other host activity and available memory varied.

The input comprised 16 approximately equal CSV shards. The 100,000, 1 million, 10 million and 30 million datasets occupied approximately 3.68, 37.80, 387.50 and 1,183.70 MiB. Each row represents one order. The generator uses a hot product, uneven market probabilities and a fixed seed. Product and customer cardinalities are bounded at 20,000 and 100,000 respectively.

Every engine computed product revenue, customer transaction counts, UTC daily sales, regional totals and product-region totals. Top products and regional average order values are derived from those aggregates. Monetary sums use integer cents. All output rows were verified through order-independent SHA-256 sum and XOR fingerprints. Both standard repetitions and the raw-shuffle trials matched by dataset size.

Each timed trial starts a fresh process and includes startup, input reading, aggregation and output writing. Generation, compilation and verification are excluded. The main 100,000 through 10-million study has two trials per configuration. Eight-worker and 30-million extensions have one. Runs used a fixed order, with no cache flush or control over background load. The second Spark implementation refactored the same SQL expansion into a temporary view. Its output matched the first.

Hadoop ran with LocalJobRunner. Spark ran with `local[n]`. Worker counts therefore describe local task concurrency. Hadoop allowed up to that many concurrent map and reduce tasks. Both engines used two shuffle partitions per worker. Spark adaptive execution was disabled. The Windows compatibility adapter is described in the README. The larger extension and shuffle runs placed temporary files on the workspace drive after the system drive ran low on space.

## Results

The full timing, throughput, sampled peak RSS, CPU utilization, speedup and efficiency tables are in [measured results](measured.md). The source observations are in `results/study.json`, `results/repeat.json`, `results/concurrency8.json`, `results/extended.json` and `results/shuffle-final.json`.

At 100,000 rows, startup dominated. Hadoop took about five seconds and Spark about 9–11 seconds, while pandas took 1.58 seconds. Increasing local concurrency provided no benefit at that size. At one million rows, Hadoop improved from 11.51 seconds with one worker to 7.98 seconds with four. Spark showed little improvement over one worker.

At 10 million rows, Hadoop improved from 72.16 seconds with one worker to 29.52 seconds with four and 22.27 seconds with eight. Spark improved from 38.86 to 21.63 and 20.27 seconds. The eight-worker results suggest diminishing returns, especially for Spark. Relative to one worker, eight-worker speedup was 3.24 for Hadoop and 1.92 for Spark. Corresponding efficiencies were 0.40 and 0.24. Efficiency is speedup divided by worker count. These values include startup and output time.

At 10 million rows, pandas used a sampled median peak of 152 MiB RSS and 0.95 CPU cores. Four-worker Hadoop used 346 MiB and 4.67 cores, while four-worker Spark used 734 MiB and 3.97 cores. CPU includes JVM startup, garbage collection and background threads. It can exceed the configured task concurrency. Summed process-tree RSS can double-count shared pages.

## Shuffle and storage

The raw-shuffle experiment used two workers. Hadoop disabled its combiner and bounded reducer shuffle buffers to fit the heap. Spark repartitioned expanded rows before aggregation. Each result still matched the standard output. The changed Hadoop buffer settings also affect elapsed time, so the comparison measures the combined effect of this raw-shuffle configuration.

| 10 million rows | Standard | Raw | Elapsed change |
|---|---:|---:|---:|
| Hadoop shuffle read | 122.89 MiB | 1,201.93 MiB | 43.15 s to 66.04 s |
| Spark shuffle write | 28.37 MiB | 803.69 MiB | 26.01 s to 32.63 s |

Standard times are medians of two runs. Raw times are single observations. Hadoop’s combiner reduced reducer input from 50 million emitted records to about 4.80 million in the standard run. Spark’s partial aggregation reduced shuffle bytes by roughly 28 times. At one million rows, the raw configuration was slightly faster in the single observation for each engine despite higher shuffle volume. Startup and run variation make that timing difference inconclusive.

For 10 million rows with two Hadoop workers, OS-accounted process reads and writes were about 1.09 and 0.68 GiB in the standard runs, versus 4.45 and 4.04 GiB in the raw run. Spark’s corresponding values were about 0.47 and 0.06 GiB, versus 1.22 and 1.58 GiB. These are process I/O counters and can include cached operations. They do not measure physical disk throughput. Shuffle was local, so no inter-host network cost was observed.

## Partition balance

The generator evenly divides input rows across 16 shards. Output partition inspection at 10 million rows and four workers found a maximum-to-mean group count of 1.0003 for Hadoop and 1.0074 for Spark. The corresponding ratios weighted by original row contributions were 1.287 and 1.271. A partition can have similar group counts while representing more original transactions. These weights describe the output groups, and do not directly measure task duration or post-combiner bytes.

## Engineering decision

For this fused aggregation, the single-node implementation is the measured choice through 30 million rows. Chunked partial aggregation keeps memory bounded and avoids JVM startup and shuffle. The experiment does not show a volume threshold at which distribution wins.

MapReduce is useful when a batch workload needs distributed execution, durable intermediate processing or integration with an existing Hadoop estate. Its map-side combining is especially valuable for repeated keys. Spark SQL offers a concise analytical execution model and supports parallel stages. Its advantage depends on available parallel resources, partitioning and how much data survives partial aggregation. These architectural considerations extend beyond the measured local results.

For a production decision, repeat the same workload on the intended multi-host cluster with matched resource budgets. Vary key cardinality, skew, input format, partition count and network bandwidth. Collect executor or YARN task metrics, network bytes and storage throughput. Evaluate both cold start and repeated queries on a long-lived session. Local worker scaling cannot substitute for that horizontal scalability test.

## Reproduction

Follow the [README](../README.md) to install dependencies and run the benchmark. The exported 10-million-row business results are in [business-10m](business-10m/). Raw engine output and logs remain under `results/raw/` on the machine that ran the study and are ignored by version control.
