# Running on an existing cluster

The study used local execution. These commands show how to submit the same Java jobs to an existing cluster. Multi-host execution was not tested.

Build the jar from the project folder after installing the Python dependencies and JDK.

```bash
python -c "from benchmark.run import compile_java; compile_java()"
```

Upload the generated CSV directory to HDFS and submit the jobs. Replace `MASTER` with the Spark master address.

```bash
hdfs dfs -mkdir -p /bench/input
hdfs dfs -put data/1000000 /bench/input/
HADOOP_OPTS="${HADOOP_OPTS:-} -Dbenchmark.cluster=true" hadoop jar build/benchmark.jar MapReduceBenchmark hdfs:///bench/input/1000000 hdfs:///bench/mr-out 2 4 standard
spark-submit --master spark://MASTER:7077 --conf spark.driver.extraJavaOptions=-Dbenchmark.cluster=true --class SparkBenchmark build/benchmark.jar hdfs:///bench/input/1000000 hdfs:///bench/spark-out 2 4 standard
```

Use Spark 3.5.1 and compatible Hadoop libraries. The scheduler determines actual concurrency. The final numeric argument sets the number of reduce or shuffle partitions. Output paths must be new.

For multi-host measurements, collect CPU, memory, network and storage metrics from the cluster scheduler and workers. The local process sampler cannot observe remote processes.
