import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class Top10HighestRated {
    public static class Map1 extends Mapper<LongWritable, Text, IntWritable, DoubleWritable> {
        public void map(LongWritable key, Text value, Context context) throws java.io.IOException, InterruptedException {
            String[] c = value.toString().split("\t");
            if (c.length == 3) context.write(new IntWritable(Integer.parseInt(c[0])), new DoubleWritable(Double.parseDouble(c[1])));
        }
    }
    public static class Reduce1 extends Reducer<IntWritable, DoubleWritable, IntWritable, Text> {
        public void reduce(IntWritable key, Iterable<DoubleWritable> values, Context context) throws java.io.IOException, InterruptedException {
            double sum = 0; int cnt = 0;
            for (DoubleWritable v : values) { sum += v.get(); cnt++; }
            if (cnt >= 1000) context.write(key, new Text(sum/cnt + "\t" + cnt));
        }
    }
    public static class SortMapper extends Mapper<LongWritable, Text, DoubleWritable, Text> {
        public void map(LongWritable key, Text value, Context context) throws java.io.IOException, InterruptedException {
            String[] p = value.toString().split("\t");
            if (p.length == 3) {  // p[0]=movieId, p[1]=avg, p[2]=count
                double avg = Double.parseDouble(p[1]);
                context.write(new DoubleWritable(-avg), new Text(p[0] + " (avg=" + p[1] + ", count=" + p[2] + ")"));
            }
        }
    }
    public static class SortReducer extends Reducer<DoubleWritable, Text, Text, DoubleWritable> {
        private int rank = 0;
        public void reduce(DoubleWritable key, Iterable<Text> values, Context context) throws java.io.IOException, InterruptedException {
            for (Text t : values) if (++rank <= 10) context.write(new Text("Top "+rank+" (highest avg) = MovieId "+t), new DoubleWritable(-key.get()));
        }
    }
    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job j1 = Job.getInstance(conf); j1.setJarByClass(Top10HighestRated.class);
        j1.setMapperClass(Map1.class); 
        // KHONG set combiner nua de tranh type mismatch  reducer se tinh day du
        j1.setReducerClass(Reduce1.class);
        j1.setMapOutputKeyClass(IntWritable.class); j1.setMapOutputValueClass(DoubleWritable.class);
        j1.setOutputKeyClass(IntWritable.class); j1.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(j1, new Path("/data/movielens/processed/ratings_clean"));
        FileOutputFormat.setOutputPath(j1, new Path("/data/movielens/analytics/avg_temp")); j1.waitForCompletion(true);

        Job j2 = Job.getInstance(conf); j2.setJarByClass(Top10HighestRated.class);
        j2.setMapperClass(SortMapper.class); j2.setReducerClass(SortReducer.class);
        j2.setOutputKeyClass(DoubleWritable.class); j2.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(j2, new Path("/data/movielens/analytics/avg_temp"));
        FileOutputFormat.setOutputPath(j2, new Path("/data/movielens/analytics/top10_avg"));
        System.exit(j2.waitForCompletion(true)?0:1);
    }
}
