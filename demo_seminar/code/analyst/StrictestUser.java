import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class StrictestUser {
    public static class Map extends Mapper<LongWritable, Text, IntWritable, DoubleWritable> {
        public void map(LongWritable key, Text value, Context context) throws java.io.IOException, InterruptedException {
            String line = value.toString().trim();  // trim nghiem ngat
            if (line.isEmpty()) return;
            String[] c = line.split("\t");
            if (c.length == 3) {
                try {
                    String ratingStr = c[1].trim().replaceAll("\\.0+$", ".0");  // xu ly 5.0 hoac 5
                    double rating = Double.parseDouble(ratingStr);
                    int userId = Integer.parseInt(c[2].trim());
                    if (rating >= 0.5 && rating <= 5.0) {  // kiem tra rating hop le MovieLens
                        context.write(new IntWritable(userId), new DoubleWritable(rating));
                    }
                } catch (Exception e) {
                    // Bo qua dong loi (neu co)
                }
            }
        }
    }

    public static class Reduce extends Reducer<IntWritable, DoubleWritable, IntWritable, DoubleWritable> {
        public void reduce(IntWritable key, Iterable<DoubleWritable> values, Context context) throws java.io.IOException, InterruptedException {
            double sum = 0.0;
            int cnt = 0;
            for (DoubleWritable v : values) {
                sum += v.get();
                cnt++;
            }
            // Nguong chuan MovieLens 25M: tat ca user deu >=20
            if (cnt >= 20) {
                context.write(key, new DoubleWritable(sum / cnt));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Strictest User");
        job.setJarByClass(StrictestUser.class);
        job.setMapperClass(Map.class);
        job.setCombinerClass(Reduce.class);
        job.setReducerClass(Reduce.class);
        job.setOutputKeyClass(IntWritable.class);
        job.setOutputValueClass(DoubleWritable.class);

        FileInputFormat.addInputPath(job, new Path("/data/movielens/processed/ratings_clean"));
        FileOutputFormat.setOutputPath(job, new Path("/data/movielens/analytics/strictest_user"));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
