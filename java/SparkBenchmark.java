import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import static org.apache.spark.sql.functions.*;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.spark.executor.TaskMetrics;

public class SparkBenchmark {
    public static void main(String[] args) {
        boolean windowsLocal = !Boolean.getBoolean("benchmark.cluster") && WindowsLocalFileSystem.useOnWindows();
        if (args.length < 4 || args.length > 5) throw new IllegalArgumentException("input output workers partitions [standard|raw]");
        SparkSession.Builder builder = SparkSession.builder().appName("transaction-aggregations")
            .config("spark.sql.shuffle.partitions", args[3])
            .config("spark.sql.adaptive.enabled", "false")
            .config("spark.ui.enabled", "false");
        if (!Boolean.getBoolean("benchmark.cluster")) builder.master("local["+args[2]+"]")
            .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1");
        if (windowsLocal)
            builder.config("spark.hadoop.fs.file.impl", "WindowsLocalFileSystem");
        SparkSession spark = builder.getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
        final long[] m = new long[8];
        spark.sparkContext().addSparkListener(new SparkListener() {
            public synchronized void onTaskEnd(SparkListenerTaskEnd e) {
                TaskMetrics t=e.taskMetrics();
                if (t == null) return;
                m[0]+=t.shuffleReadMetrics().totalBytesRead(); m[1]+=t.shuffleWriteMetrics().bytesWritten();
                m[2]+=t.diskBytesSpilled(); m[3]+=t.memoryBytesSpilled(); m[4]+=t.executorCpuTime();
                m[5]=Math.max(m[5],t.peakExecutionMemory()); m[6]+=t.inputMetrics().bytesRead(); m[7]++;
            }
        });
        String schema = "order_id LONG, product LONG, customer LONG, quantity LONG, price_cents LONG, timestamp LONG, region LONG";
        Dataset<Row> input = spark.read().schema(schema).option("mode","FAILFAST").csv(args[0]+"/part-*.csv");
        input.createOrReplaceTempView("transactions");
        Dataset<Row> expanded = spark.sql("SELECT quantity, price_cents, stack(5, concat('P|',product), concat('C|',customer), " +
            "concat('D|',cast(floor(timestamp / 86400) as bigint)), concat('R|',region), " +
            "concat('G|',product,'|',region)) AS k FROM transactions");
        if (args.length == 5 && args[4].equals("raw"))
            expanded=expanded.repartition(Integer.parseInt(args[3]),col("k"));
        expanded.createOrReplaceTempView("expanded");
        Dataset<Row> result = spark.sql("SELECT k, count(*) AS n, sum(quantity * price_cents) AS cents FROM expanded GROUP BY k");
        result.select(concat_ws("\t",col("k"),col("n"),col("cents")).alias("value"))
            .write().mode("errorifexists").text(args[1]);
        spark.stop();
        String metrics=System.getProperty("benchmark.metrics");
        if (metrics != null) {
            String json="{\"shuffle_read_bytes\":"+m[0]+",\"shuffle_write_bytes\":"+m[1]+",\"disk_spill_bytes\":"+m[2]
                +",\"memory_spill_bytes\":"+m[3]+",\"executor_cpu_ns\":"+m[4]+",\"peak_task_execution_memory_bytes\":"+m[5]
                +",\"input_bytes\":"+m[6]+",\"tasks\":"+m[7]+"}";
            try { java.nio.file.Files.writeString(java.nio.file.Path.of(metrics),json); }
            catch (java.io.IOException e) { throw new RuntimeException(e); }
        }
    }
}
