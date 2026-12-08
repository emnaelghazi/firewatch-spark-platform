import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/** Input line: district_id,burned_centiha   Output: district_id <tab> events <tab> centiha */
public class DistrictFireStats {

    public static class M extends Mapper<LongWritable, Text, Text, Text> {
        private final Text key = new Text();
        private final Text val = new Text();

        @Override
        protected void map(LongWritable off, Text line, Context ctx) throws IOException, InterruptedException {
            String[] p = line.toString().split(",");
            if (p.length != 2) {
                ctx.getCounter("firewatch", "malformed").increment(1);
                return;
            }
            key.set(p[0]);
            val.set("1," + p[1]);
            ctx.write(key, val);
        }
    }

    /** Sums "count,area" pairs. Addition is associative, so the same logic is safe as a combiner. */
    public static class Combine extends Reducer<Text, Text, Text, Text> {
        protected String separator = ",";

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context ctx)
                throws IOException, InterruptedException {
            long n = 0, area = 0;
            for (Text v : values) {
                String[] p = v.toString().split(",");
                n += Long.parseLong(p[0]);
                area += Long.parseLong(p[1]);
            }
            ctx.write(key, new Text(n + separator + area));
        }
    }

    /** Same sum; only the final output is tab separated. */
    public static class Reduce extends Combine {
        @Override
        protected void setup(Context ctx) {
            separator = "\t";
        }
    }

    public static void main(String[] args) throws Exception {
        Job job = Job.getInstance(new Configuration(), "firewatch-district-stats");
        job.setJarByClass(DistrictFireStats.class);
        job.setMapperClass(M.class);
        job.setCombinerClass(Combine.class);
        job.setReducerClass(Reduce.class);
        job.setNumReduceTasks(1);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
