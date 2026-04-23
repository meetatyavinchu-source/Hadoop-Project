import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import com.mongodb.hadoop.MongoInputFormat;
import org.bson.BSONObject;

public class MongoHadoopJob {

  // 🔹 Mapper
  public static class MyMapper extends Mapper<Object, BSONObject, Text, IntWritable> {
    public void map(Object key, BSONObject value, Context context)
        throws IOException, InterruptedException {

      if (value.get("product") != null && value.get("price") != null) {
        String product = value.get("product").toString();
        int price = Integer.parseInt(value.get("price").toString());

        context.write(new Text(product), new IntWritable(price));
      }
    }
  }

  // 🔹 Reducer
  public static class MyReducer extends Reducer<Text, IntWritable, Text, IntWritable> {
    public void reduce(Text key, Iterable<IntWritable> values, Context context)
        throws IOException, InterruptedException {

      int sum = 0;
      for (IntWritable val : values) {
        sum += val.get();
      }

      context.write(key, new IntWritable(sum));
    }
  }


public static void main(String[] args) throws Exception {

  Configuration conf = new Configuration();

  // 🔗 MongoDB INPUT (already there)
  conf.set("mongo.input.uri", "mongodb://127.0.0.1:27017/amazonDB.orders");

  // 🔥 ADD THIS (MongoDB OUTPUT)
  conf.set("mongo.output.uri", "mongodb://127.0.0.1:27017/amazonDB.results");

  Job job = Job.getInstance(conf, "Mongo Hadoop Job");

  job.setJarByClass(MongoHadoopJob.class);

  job.setMapperClass(MyMapper.class);
  job.setReducerClass(MyReducer.class);

  job.setOutputKeyClass(Text.class);
  job.setOutputValueClass(IntWritable.class);

  // INPUT from MongoDB
  job.setInputFormatClass(com.mongodb.hadoop.MongoInputFormat.class);

  // 🔥 ADD THIS LINE (VERY IMPORTANT)
  job.setOutputFormatClass(com.mongodb.hadoop.MongoOutputFormat.class);

  System.exit(job.waitForCompletion(true) ? 0 : 1);
}
}
