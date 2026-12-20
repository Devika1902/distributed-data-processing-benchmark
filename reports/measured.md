# Measured results

Values are medians across fresh-process trials. RSS is the sampled peak of the process tree. CPU cores is CPU seconds divided by elapsed seconds.

| Rows | Engine | Workers | Trials | Seconds | Rows/s | Peak MiB | CPU cores | Speedup vs 1 worker | Efficiency |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 100,000 | mapreduce | 1 | 2 | 5.04 | 19,855 | 384 | 3.33 | 1.00 | 1.00 |
| 100,000 | mapreduce | 2 | 2 | 5.03 | 19,869 | 455 | 3.46 | 1.00 | 0.50 |
| 100,000 | mapreduce | 4 | 2 | 5.03 | 19,889 | 461 | 4.72 | 1.00 | 0.25 |
| 100,000 | pandas | 1 | 2 | 1.58 | 63,472 | 87 | 0.80 | 1.00 | 1.00 |
| 100,000 | spark | 1 | 2 | 9.30 | 10,751 | 414 | 3.00 | 1.00 | 1.00 |
| 100,000 | spark | 2 | 2 | 10.26 | 9,742 | 420 | 3.28 | 0.91 | 0.45 |
| 100,000 | spark | 4 | 2 | 11.23 | 8,902 | 478 | 3.44 | 0.83 | 0.21 |
| 1,000,000 | mapreduce | 1 | 2 | 11.51 | 86,909 | 364 | 1.96 | 1.00 | 1.00 |
| 1,000,000 | mapreduce | 2 | 2 | 9.08 | 110,176 | 365 | 3.24 | 1.27 | 0.63 |
| 1,000,000 | mapreduce | 4 | 2 | 7.98 | 125,250 | 417 | 4.66 | 1.44 | 0.36 |
| 1,000,000 | pandas | 1 | 2 | 3.42 | 292,555 | 110 | 0.86 | 1.00 | 1.00 |
| 1,000,000 | spark | 1 | 2 | 12.71 | 78,679 | 430 | 2.58 | 1.00 | 1.00 |
| 1,000,000 | spark | 2 | 2 | 11.69 | 85,536 | 505 | 3.10 | 1.09 | 0.54 |
| 1,000,000 | spark | 4 | 2 | 12.35 | 80,956 | 629 | 3.74 | 1.03 | 0.26 |
| 10,000,000 | mapreduce | 1 | 2 | 72.16 | 138,572 | 280 | 1.28 | 1.00 | 1.00 |
| 10,000,000 | mapreduce | 2 | 2 | 43.15 | 231,737 | 311 | 2.48 | 1.67 | 0.84 |
| 10,000,000 | mapreduce | 4 | 2 | 29.52 | 338,731 | 346 | 4.67 | 2.44 | 0.61 |
| 10,000,000 | mapreduce | 8 | 1 | 22.27 | 448,947 | 471 | 7.96 | 3.24 | 0.40 |
| 10,000,000 | pandas | 1 | 2 | 14.06 | 711,093 | 152 | 0.95 | 1.00 | 1.00 |
| 10,000,000 | spark | 1 | 2 | 38.86 | 257,301 | 475 | 1.73 | 1.00 | 1.00 |
| 10,000,000 | spark | 2 | 2 | 26.01 | 384,490 | 576 | 2.68 | 1.49 | 0.75 |
| 10,000,000 | spark | 4 | 2 | 21.63 | 462,293 | 734 | 3.97 | 1.80 | 0.45 |
| 10,000,000 | spark | 8 | 1 | 20.27 | 493,239 | 933 | 6.10 | 1.92 | 0.24 |
| 30,000,000 | mapreduce | 8 | 1 | 68.85 | 435,736 | 505 | 8.33 | — | — |
| 30,000,000 | pandas | 1 | 1 | 33.09 | 906,707 | 163 | 0.95 | 1.00 | 1.00 |
| 30,000,000 | spark | 8 | 1 | 43.63 | 687,623 | 982 | 7.08 | — | — |

## Shuffle metrics

| Rows | Engine | Workers | Mode | Shuffle read MiB | Shuffle write / map output MiB |
|---:|---|---:|---|---:|---:|
| 100,000 | mapreduce | 1 | standard | 6.68 | 11.07 |
| 100,000 | mapreduce | 2 | standard | 6.68 | 11.07 |
| 100,000 | mapreduce | 4 | standard | 6.68 | 11.07 |
| 100,000 | spark | 1 | standard | 2.71 | 2.71 |
| 100,000 | spark | 2 | standard | 3.34 | 3.34 |
| 100,000 | spark | 4 | standard | 3.82 | 3.82 |
| 1,000,000 | mapreduce | 1 | standard | 44.83 | 110.66 |
| 1,000,000 | mapreduce | 2 | raw | 120.20 | 110.66 |
| 1,000,000 | mapreduce | 2 | standard | 44.83 | 110.66 |
| 1,000,000 | mapreduce | 4 | standard | 44.83 | 110.66 |
| 1,000,000 | spark | 1 | standard | 6.49 | 6.49 |
| 1,000,000 | spark | 2 | raw | 80.37 | 80.37 |
| 1,000,000 | spark | 2 | standard | 11.27 | 11.27 |
| 1,000,000 | spark | 4 | standard | 17.72 | 17.72 |
| 10,000,000 | mapreduce | 1 | standard | 122.89 | 1106.56 |
| 10,000,000 | mapreduce | 2 | raw | 1201.93 | 1106.56 |
| 10,000,000 | mapreduce | 2 | standard | 122.89 | 1106.56 |
| 10,000,000 | mapreduce | 4 | standard | 122.89 | 1106.56 |
| 10,000,000 | mapreduce | 8 | standard | 122.89 | 1106.56 |
| 10,000,000 | spark | 1 | standard | 28.38 | 28.38 |
| 10,000,000 | spark | 2 | raw | 803.69 | 803.69 |
| 10,000,000 | spark | 2 | standard | 28.37 | 28.37 |
| 10,000,000 | spark | 4 | standard | 28.37 | 28.37 |
| 10,000,000 | spark | 8 | standard | 42.75 | 42.75 |
| 30,000,000 | mapreduce | 8 | standard | 353.04 | 3319.67 |
| 30,000,000 | spark | 8 | standard | 89.52 | 89.52 |

Hadoop map output bytes are pre-combiner logical bytes. Spark shuffle write bytes are physical shuffle bytes. These columns have different definitions. Local shuffle does not measure network traffic.
