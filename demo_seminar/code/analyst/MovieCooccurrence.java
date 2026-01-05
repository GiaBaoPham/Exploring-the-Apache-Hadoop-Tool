import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import java.util.*;

public class MovieCooccurrence {
    // Job 1: Tao cap phim tu cung 1 user
    public static class Map1 extends Mapper<LongWritable, Text, IntWritable, IntWritable> {
        public void map(LongWritable key, Text value, Context context) 
                throws java.io.IOException, InterruptedException {
            String[] c = value.toString().split("\t");
            if (c.length == 3) {
                int userId  = Integer.parseInt(c[2]);
                int movieId = Integer.parseInt(c[0]);
                context.write(new IntWritable(userId), new IntWritable(movieId));
            }
        }
    }

    public static class Reduce1 extends Reducer<IntWritable, IntWritable, Text, LongWritable> {
        public void reduce(IntWritable userId, Iterable<IntWritable> movies, Context context) 
                throws java.io.IOException, InterruptedException {
            List<Integer> list = new ArrayList<>();
            for (IntWritable m : movies) list.add(m.get());

            for (int i = 0; i < list.size(); i++) {
                for (int j = i + 1; j < list.size(); j++) {
                    int m1 = Math.min(list.get(i), list.get(j));
                    int m2 = Math.max(list.get(i), list.get(j));
                    context.write(new Text(m1 + "," + m2), new LongWritable(1));
                }
            }
        }
    }

    // Job 2: Sap xep top 20 cap co-occurrence
    public static class SortMapper extends Mapper<LongWritable, Text, LongWritable, Text> {
        public void map(LongWritable key, Text value, Context context) 
                throws java.io.IOException, InterruptedException {
            String[] parts = value.toString().split("\t");
            if (parts.length == 2) {
                long count = Long.parseLong(parts[1]);
                context.write(new LongWritable(-count), new Text(parts[0])); // dau am de sort giam dan
            }
        }
    }

    public static class SortReducer extends Reducer<LongWritable, Text, Text, LongWritable> {
        private int rank = 0;
        public void reduce(LongWritable key, Iterable<Text> values, Context context) 
                throws java.io.IOException, InterruptedException {
            for (Text pair : values) {
                if (++rank <= 20) {
                    context.write(new Text("Top " + rank + " co-occur - " + pair.toString() + " (cung rated " + (-key.get()) + " lan)"), 
                                  new LongWritable(-key.get()));
                }
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();

        // === JOB 1: Tao cap phim ===
        Job job1 = Job.getInstance(conf, "Movie Co-occurrence Phase 1");
        job1.setJarByClass(MovieCooccurrence.class);
        job1.setMapperClass(Map1.class);
        job1.setReducerClass(Reduce1.class);

        // RAT QUAN TRONG: KHAI BAO DUNG OUTPUT TYPE CUA MAPPER
        job1.setMapOutputKeyClass(IntWritable.class);
        job1.setMapOutputValueClass(IntWritable.class);

        // Output cua Reducer (va cung la output cua Job 1)
        job1.setOutputKeyClass(Text.class);
        job1.setOutputValueClass(LongWritable.class);

        FileInputFormat.addInputPath(job1, new Path("/data/movielens/processed/ratings_clean"));
        FileOutputFormat.setOutputPath(job1, new Path("/data/movielens/analytics/co_temp"));
        job1.waitForCompletion(true);

        // === JOB 2: Sap xep Top 20 ===
        Job job2 = Job.getInstance(conf, "Movie Co-occurrence Top 20");
        job2.setJarByClass(MovieCooccurrence.class);
        job2.setMapperClass(SortMapper.class);
        job2.setReducerClass(SortReducer.class);
        job2.setOutputKeyClass(LongWritable.class);
        job2.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job2, new Path("/data/movielens/analytics/co_temp"));
        FileOutputFormat.setOutputPath(job2, new Path("/data/movielens/analytics/cooccurrence"));

        System.exit(job2.waitForCompletion(true) ? 0 : 1);
    }
}
