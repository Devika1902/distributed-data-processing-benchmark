# E-commerce Data Processing Benchmark

## 1. The business problem

An online retailer receives millions of orders. Its analytics team needs to turn those orders into reports that help answer everyday business questions.

- Which products generate the most revenue?
- How much revenue does each region generate for each product?
- How often does each customer place an order?
- How do sales change from day to day?
- What is the average order value in each region?

The existing single-machine approach may become slower as order volume grows. The engineering team wants to know whether using more computing resources will make these reports faster, and whether the extra processing and data movement are worth the cost.

This project tests three approaches on the same data and answers that question with measured results.

## 2. Turning business questions into technical work

Each input row represents one order. It contains an order ID, product ID, customer ID, quantity, unit price, timestamp and region ID.

Revenue for one order is quantity multiplied by unit price. Prices and revenue are stored as integer cents to keep the totals exact.

| Business question | Technical calculation |
|---|---|
| Revenue by product and region | Group by product and region, then sum revenue |
| Transactions per customer | Group by customer, then count orders |
| Daily sales trends | Group by UTC date, then sum revenue and count orders |
| Top-performing products | Sum revenue by product and rank products by revenue |
| Average order value by region | Divide each region's total revenue by its order count |

For example, an order for 3 items priced at 500 cents each contributes 1,500 cents to its product, region, product-region and daily totals. It also adds one to the customer's order count.

## 3. The three approaches

| Approach | How it works in this project |
|---|---|
| Python and pandas | Reads the CSV files in chunks, calculates partial totals and combines them on one machine |
| Hadoop MapReduce | Maps each order to grouping keys, combines repeated keys where possible and reduces the values into final totals |
| Apache Spark SQL | Expands each order into grouping keys and uses SQL to count and sum them in parallel |

Hadoop and Spark can run on clusters. The recorded experiments used their local execution modes on one machine. Increasing workers increased local task concurrency. It did not add physical machines.

## 4. Implementation journey

### Step 1 — Generate repeatable order data

The generator creates 16 CSV files per dataset. It uses a fixed random seed, 20,000 possible products, 100,000 customers and 12 regions. One product is deliberately more popular, and some regions receive more orders than others.

The study used 100,000, 1 million, 10 million and 30 million orders. The largest dataset was about 1,184 MiB.

The generator is in [benchmark/generate.py](benchmark/generate.py).

### Step 2 — Build the single-machine baseline

Pandas reads one chunk at a time and calculates counts and revenue for each grouping. It combines the partial totals as it goes. This keeps memory use manageable without loading the entire dataset into memory.

The implementation is in [benchmark/pandas_engine.py](benchmark/pandas_engine.py).

### Step 3 — Implement Hadoop MapReduce

The mapper reads each order and emits five keys for product, customer, day, region and product-region. The combiner sums repeated keys within map output. Reducers collect values for each key and produce the final totals.

Moving intermediate records between the map and reduce stages is called a shuffle. The benchmark also runs without the combiner to show how much data the shuffle can require.

The implementation is in [java/MapReduceBenchmark.java](java/MapReduceBenchmark.java).

### Step 4 — Implement Spark SQL

Spark reads the same CSV files, expands each order into the same five grouping keys and uses SQL to calculate counts and revenue. Its normal partial aggregation reduces repeated keys before the shuffle.

The raw-shuffle test explicitly repartitions expanded rows before grouping them. This shows the cost of moving more intermediate data.

The implementation is in [java/SparkBenchmark.java](java/SparkBenchmark.java).

### Step 5 — Run and verify the benchmark

The runner compiles the Java programs and starts each trial in a fresh process. It records elapsed time, orders per second, CPU time, peak memory and process I/O. It also collects Hadoop and Spark shuffle metrics.

Timing includes startup, reading, aggregation and writing results. Data generation, compilation and verification are outside the timed interval.

The runner compares output fingerprints across engines. A mismatch stops the run. The saved study contains 51 verified trials.

The runner is in [benchmark/run.py](benchmark/run.py).

## 5. Challenges we faced

| Challenge | What we did |
|---|---|
| Large input files | Read pandas data in chunks and process CSV files as separate shards |
| Different output formats and ordering | Used the same keys, counts and integer-cent totals in all engines, then compared order-independent fingerprints |
| Windows Hadoop dependencies | Added a local filesystem adapter for the benchmark when Hadoop could not find `winutils.exe` |
| Temporary disk space | Moved temporary files to the workspace drive after a Spark shuffle ran out of space on the system drive |
| Hadoop ran out of heap during the raw shuffle test | Reduced reducer shuffle buffers for the raw test and reran it |
| Uneven data distribution | Generated a popular product and uneven regional traffic, then inspected output partitions |

At 10 million orders with four workers, the busiest output partition represented about 1.29 times the average number of original row contributions in Hadoop and 1.27 times in Spark. Group counts were much more evenly distributed. These figures describe output groups and do not measure task duration.

## 6. What the experiments found

### Processing time

The table shows elapsed time in seconds. The first three sizes use medians of two trials. The 30-million-row test used one trial.

| Orders | Pandas | Hadoop | Spark | Local workers for Hadoop and Spark |
|---:|---:|---:|---:|---:|
| 100,000 | 1.58 | 5.03 | 11.23 | 4 |
| 1 million | 3.42 | 7.98 | 12.35 | 4 |
| 10 million | 14.06 | 29.52 | 21.63 | 4 |
| 30 million | 33.09 | 68.85 | 43.63 | 8 |

At 100,000 orders, startup overhead made Hadoop and Spark much slower than pandas. At 10 million orders, parallel execution helped both engines, but pandas still finished first.

### What happened as workers increased

At 10 million orders, increasing local workers reduced elapsed time.

| Workers | Hadoop | Spark |
|---:|---:|---:|
| 1 | 72.16 s | 38.86 s |
| 2 | 43.15 s | 26.01 s |
| 4 | 29.52 s | 21.63 s |
| 8 | 22.27 s | 20.27 s |

The eight-worker runs used one trial each. Compared with one worker, Hadoop was about 3.24 times as fast and Spark about 1.92 times as fast. Spark gained only about 1.36 seconds between four and eight workers in these observations.

### Resource use

At 10 million orders, the sampled peak memory and average CPU use were as follows.

| Approach | Peak memory | Average CPU cores used |
|---|---:|---:|
| Pandas | 152 MiB | 0.95 |
| Hadoop, 4 workers | 346 MiB | 4.67 |
| Spark, 4 workers | 734 MiB | 3.97 |

CPU use includes background JVM work, so it can exceed the configured number of task workers. Memory is the sampled peak for the process tree.

### The cost of moving data

At 10 million orders and two workers, we compared normal aggregation with a raw-shuffle test.

| Engine | Normal shuffle | Raw shuffle | Normal time | Raw time |
|---|---:|---:|---:|---:|
| Hadoop | 122.89 MiB | 1,201.93 MiB | 43.15 s | 66.04 s |
| Spark | 28.37 MiB | 803.69 MiB | 26.01 s | 32.63 s |

Hadoop reports shuffle reads and Spark reports shuffle writes. Raw runs used one trial each. Hadoop's raw test also used smaller reducer buffers, which can affect its timing.

Both engines moved much more data when repeated keys were not aggregated early. The experiment measured local shuffle and process I/O. It did not measure traffic between machines.

Full results, including throughput and scaling efficiency, are in [reports/measured.md](reports/measured.md). The detailed explanation is in [reports/study.md](reports/study.md).

## 7. Engineering conclusion

**No crossover was observed through 30 million orders on this machine.** For this workload, chunked pandas was the fastest approach and used the least memory.

Hadoop and Spark became faster as local concurrency increased at 10 million orders. Early aggregation also reduced shuffle volume substantially. The result shows why data size alone is insufficient to choose an architecture.

For a larger deployment, test on the intended cluster before choosing an engine. Consider available memory, key distribution, network bandwidth, storage, repeated queries and the cost of moving intermediate data. This study did not establish multi-machine scaling or a network crossover threshold.

## 8. Run it yourself

Install Python 3.11 and a JDK 17 or newer. Make sure `java`, `javac` and `jar` are on PATH. Spark needs local loopback connections. Allow several GB of free disk space.

On Windows, run these commands from the project folder.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m unittest discover -s tests
.\.venv\Scripts\python.exe -m benchmark.run --run-id my-study
```

The default run tests 100,000, 1 million and 10 million rows with 1, 2 and 4 local workers. Use a fresh run ID for each run. Add `--repeats 2` for two trials per configuration.

To test 30 million rows with eight workers, run

```powershell
.\.venv\Scripts\python.exe -m benchmark.run --rows 30000000 --workers 8 --run-id my-large
```

On Linux, use the virtual environment's `bin/python` in place of the Windows executable.

## 9. Where to find the outputs

- [reports/business-10m](reports/business-10m/) contains the five business reports for 10 million orders.
- [reports/measured.md](reports/measured.md) contains timing, throughput, memory, CPU and scaling tables.
- [reports/study.md](reports/study.md) explains the experiment and its limitations.
- [results](results/) contains the saved trial measurements.
- `results/raw/` contains engine outputs and logs on the machine that ran the study.

To check the saved trials and regenerate the business reports, run

```powershell
.\.venv\Scripts\python.exe -m benchmark.verify results/study.json results/repeat.json results/concurrency8.json results/extended.json results/shuffle-final.json
.\.venv\Scripts\python.exe -m benchmark.export results/raw/study/10000000-pandas-w1-r0 reports/business-10m
```

The Java entry points can also be submitted to an existing Hadoop or Spark cluster. Multi-host execution was not tested in this study. Cluster setup and example commands are available in [reports/cluster-run.md](reports/cluster-run.md).
