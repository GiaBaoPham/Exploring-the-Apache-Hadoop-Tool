import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class RatingDistribution {
    public static class MapperClass extends Mapper<LongWritable, Text, Text, LongWritable> {
        private static final LongWritable one = new LongWritable(1);
        public void map(LongWritable key, Text value, Context context) throws java.io.IOException, InterruptedException {
            String[] c = value.toString().split("\t");
            if (c.length == 3) context.write(new Text(c[1]), one);
        }
    }
    public static class ReducerClass extends Reducer<Text, LongWritable, Text, LongWritable> {
        public void reduce(Text key, Iterable<LongWritable> values, Context context) throws java.io.IOException, InterruptedException {
            long sum = 0; for (LongWritable v : values) sum += v.get();
            context.write(key, new LongWritable(sum));
        }
    }
    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Rating Distribution");
        job.setJarByClass(RatingDistribution.class);
        job.setMapperClass(MapperClass.class);
        job.setCombinerClass(ReducerClass.class);
        job.setReducerClass(ReducerClass.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);
        FileInputFormat.addInputPath(job, new Path("/data/movielens/processed/ratings_clean"));
        FileOutputFormat.setOutputPath(job, new Path("/data/movielens/analytics/distribution"));
        System.exit(job.waitForCompletion(true)?0:1);
    }
}
