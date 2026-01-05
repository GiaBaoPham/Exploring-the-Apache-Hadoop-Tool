import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
// gia bao
public class Top10ByCount {
    public static class Map1 extends Mapper<LongWritable, Text, IntWritable, IntWritable> {
        public void map(LongWritable key, Text value, Context context) throws java.io.IOException, InterruptedException {
            String[] cols = value.toString().split("\t");
            if (cols.length == 3) context.write(new IntWritable(Integer.parseInt(cols[0])), new IntWritable(1));
        }
    }
    public static class Reduce1 extends Reducer<IntWritable, IntWritable, IntWritable, IntWritable> {
        public void reduce(IntWritable key, Iterable<IntWritable> values, Context context) throws java.io.IOException, InterruptedException {
            int sum = 0; for (IntWritable v : values) sum += v.get();
            context.write(key, new IntWritable(sum));
        }
    }
    public static class SortMapper extends Mapper<LongWritable, Text, LongWritable, IntWritable> {
        public void map(LongWritable key, Text value, Context context) throws java.io.IOException, InterruptedException {
            String[] p = value.toString().split("\t");
            if (p.length == 2) context.write(new LongWritable(-Long.parseLong(p[1])), new IntWritable(Integer.parseInt(p[0])));
        }
    }
    public static class SortReducer extends Reducer<LongWritable, IntWritable, Text, LongWritable> {
        private int rank = 0;
        public void reduce(LongWritable key, Iterable<IntWritable> values, Context context) throws java.io.IOException, InterruptedException {
            for (IntWritable m : values) if (++rank <= 10) context.write(new Text("Top "+rank+" (count "+(-key.get())+") = MovieId"), new LongWritable(m.get()));
        }
    }
    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job j1 = Job.getInstance(conf); j1.setJarByClass(Top10ByCount.class);
        j1.setMapperClass(Map1.class); j1.setCombinerClass(Reduce1.class); j1.setReducerClass(Reduce1.class);
        j1.setOutputKeyClass(IntWritable.class); j1.setOutputValueClass(IntWritable.class);
        FileInputFormat.addInputPath(j1, new Path("/data/movielens/processed/ratings_clean"));
        FileOutputFormat.setOutputPath(j1, new Path("/data/movielens/analytics/count_temp")); j1.waitForCompletion(true);

        Job j2 = Job.getInstance(conf); j2.setJarByClass(Top10ByCount.class);
        j2.setMapperClass(SortMapper.class); j2.setReducerClass(SortReducer.class);
        j2.setOutputKeyClass(LongWritable.class); j2.setOutputValueClass(IntWritable.class);
        FileInputFormat.addInputPath(j2, new Path("/data/movielens/analytics/count_temp"));
        FileOutputFormat.setOutputPath(j2, new Path("/data/movielens/analytics/top10_count"));
        System.exit(j2.waitForCompletion(true)?0:1);
    }
}
