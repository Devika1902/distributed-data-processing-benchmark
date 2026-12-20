import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class MapReduceBenchmark {
    public static class Totals implements Writable {
        long count, cents;
        public Totals() {}
        Totals(long n, long c) { count=n; cents=c; }
        public void write(DataOutput out) throws IOException { out.writeLong(count); out.writeLong(cents); }
        public void readFields(DataInput in) throws IOException { count=in.readLong(); cents=in.readLong(); }
        public String toString() { return count + "\t" + cents; }
    }
    public static class MapRows extends Mapper<Object,Text,Text,Totals> {
        private final Text key = new Text();
        protected void map(Object ignored, Text line, Context ctx) throws IOException, InterruptedException {
            String[] v = line.toString().split(",");
            long cents = Long.parseLong(v[3]) * Long.parseLong(v[4]);
            String[] keys = {"P|"+v[1], "C|"+v[2], "D|"+(Long.parseLong(v[5])/86400), "R|"+v[6], "G|"+v[1]+"|"+v[6]};
            for (String k: keys) { key.set(k); ctx.write(key, new Totals(1,cents)); }
        }
    }
    public static class Sum extends Reducer<Text,Totals,Text,Totals> {
        protected void reduce(Text key, Iterable<Totals> values, Context ctx) throws IOException, InterruptedException {
            long n=0,c=0;
            for (Totals t: values) { n+=t.count; c+=t.cents; }
            ctx.write(key,new Totals(n,c));
        }
    }
    public static void main(String[] args) throws Exception {
        boolean windowsLocal = !Boolean.getBoolean("benchmark.cluster") && WindowsLocalFileSystem.useOnWindows();
        if (args.length < 4 || args.length > 5) throw new IllegalArgumentException("input output workers reducers [standard|raw]");
        Configuration conf = new Configuration();
        if (System.getProperty("benchmark.cluster", "false").equals("false")) {
            conf.set("mapreduce.framework.name", "local");
            String tmp=java.nio.file.Path.of(java.net.URI.create(args[1])).toAbsolutePath().getParent().resolve("hadoop-tmp").toUri().toString();
            conf.set("hadoop.tmp.dir", tmp);
            conf.set("mapreduce.jobtracker.staging.root.dir", tmp+"/staging");
            if (windowsLocal) conf.setClass("fs.file.impl", WindowsLocalFileSystem.class, org.apache.hadoop.fs.FileSystem.class);
            conf.setInt("mapreduce.local.map.tasks.maximum", Integer.parseInt(args[2]));
            conf.setInt("mapreduce.local.reduce.tasks.maximum", Integer.parseInt(args[2]));
            conf.setInt("mapreduce.task.io.sort.mb", 16);
            if (args.length == 5 && args[4].equals("raw")) {
                // Bound concurrent reducer buffers when the combiner is disabled.
                conf.setFloat("mapreduce.reduce.shuffle.input.buffer.percent", 0.10f);
                conf.setFloat("mapreduce.reduce.shuffle.memory.limit.percent", 0.10f);
            }
        }
        Job job = Job.getInstance(conf,"transaction-aggregations");
        job.setJarByClass(MapReduceBenchmark.class);
        job.setMapperClass(MapRows.class);
        if (args.length == 4 || args[4].equals("standard")) job.setCombinerClass(Sum.class);
        job.setReducerClass(Sum.class);
        job.setMapOutputKeyClass(Text.class); job.setMapOutputValueClass(Totals.class);
        job.setOutputKeyClass(Text.class); job.setOutputValueClass(Totals.class);
        job.setNumReduceTasks(Integer.parseInt(args[3]));
        FileInputFormat.addInputPath(job,new Path(args[0]+"/part-*.csv"));
        FileOutputFormat.setOutputPath(job,new Path(args[1]));
        boolean ok = job.waitForCompletion(true);
        String metrics = System.getProperty("benchmark.metrics");
        if (metrics != null) {
            org.apache.hadoop.mapreduce.Counters c = job.getCounters();
            String json = "{\"map_output_bytes\":"+c.findCounter(TaskCounter.MAP_OUTPUT_BYTES).getValue()
                +",\"reduce_shuffle_bytes\":"+c.findCounter(TaskCounter.REDUCE_SHUFFLE_BYTES).getValue()
                +",\"spilled_records\":"+c.findCounter(TaskCounter.SPILLED_RECORDS).getValue()
                +",\"map_input_records\":"+c.findCounter(TaskCounter.MAP_INPUT_RECORDS).getValue()
                +",\"reduce_input_records\":"+c.findCounter(TaskCounter.REDUCE_INPUT_RECORDS).getValue()
                +",\"cpu_ms\":"+c.findCounter(TaskCounter.CPU_MILLISECONDS).getValue()+"}";
            java.nio.file.Files.writeString(java.nio.file.Path.of(metrics),json);
        }
        System.exit(ok ? 0 : 1);
    }
}
