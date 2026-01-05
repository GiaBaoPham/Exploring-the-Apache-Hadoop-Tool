import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import java.io.IOException;

public class CleanRatings {

    public static class CleanMapper extends Mapper<LongWritable, Text, NullWritable, Text> {
        private boolean isHeader = true;

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (isHeader) {
                isHeader = false;
                return;
            }

            // Tach CSV an toan (xu ly ca truong hop co dau phay trong quote)
            String[] cols = line.split(",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)", -1);
            if (cols.length >= 4) {
                String movieId = cols[1].trim();
                String rating  = cols[2].trim();
                String userId  = cols[0].trim();

                String cleanedLine = movieId + "\t" + rating + "\t" + userId;
                context.write(NullWritable.get(), new Text(cleanedLine));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Clean MovieLens Ratings");
        job.setJarByClass(CleanRatings.class);
        job.setMapperClass(CleanMapper.class);
        job.setNumReduceTasks(0);                    // map-only job nhanh hon
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path("/data/movielens/raw/ratings.csv"));
        FileOutputFormat.setOutputPath(job, new Path("/data/movielens/processed/ratings_clean"));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
