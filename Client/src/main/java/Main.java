import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import org.apache.hc.client5.http.impl.DefaultHttpRequestRetryStrategy;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.core5.util.TimeValue;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;


public class Main {
  static volatile boolean stopSignal = false;

  public static void main(String[] args) throws InterruptedException {

    if (args.length != 4) {
      System.out.println(
          "Usage: java HW4aServer <threadGroupSize> <numThreadGroups> <delay> <IPAddr>");
      System.exit(1);
    }
    int groupSize = Integer.parseInt(args[0]);
    int numGroups = Integer.parseInt(args[1]);
    int delay = Integer.parseInt(args[2]);
    String IPAddr = args[3];
    System.out.println("IP Address: " + IPAddr);
    List<String> albumIDs = Collections.synchronizedList(new ArrayList<>());

    PoolingHttpClientConnectionManager connectionManager = new PoolingHttpClientConnectionManager();
    connectionManager.setMaxTotal(100);
    connectionManager.setDefaultMaxPerRoute(100);
    // Create an instance of HttpClient.

    CloseableHttpClient client = HttpClients.custom().setConnectionManager(connectionManager)
        .setRetryStrategy(new DefaultHttpRequestRetryStrategy(5, TimeValue.ofSeconds(2))).build();

    try {
      SparkSession spark =
          SparkSession.builder().appName("data").config("spark.master", "local").getOrCreate();
      spark.sparkContext().setLogLevel("ERROR");
      StructType schema =
          new StructType().add("start", "long").add("requestType", "string").add("latency", "long")
              .add("code", "integer");
      List<Row> list = Collections.synchronizedList(new ArrayList<>());
      File file = new File("/Users/boyuansun/Desktop/25Spring/CS6650/python.jpg");
      ClientGet clientGet = new ClientGet(IPAddr, client, list);
      ClientPost clientPost = new ClientPost(IPAddr, client, list, file, albumIDs);
      ClientGetLikes clientGetLikes = new ClientGetLikes(IPAddr, client, albumIDs, list);

      int totalThreads = groupSize * numGroups;
      System.out.println("Total threads: " + totalThreads);
      CountDownLatch completed2 = new CountDownLatch(totalThreads);
      long start = System.currentTimeMillis();
      for (int j = 0; j < numGroups; j++) {
        for (int i = 0; i < groupSize; i++) {
          Runnable thread = () -> {
            for (int k = 0; k < 100; k++) {
              clientGet.run();
              clientPost.run();
            }
            completed2.countDown();
            //System.out.println("Thread completed");
          };
          new Thread(thread).start();
          //System.out.println("Thread started");
        }
        if (j != numGroups - 1) {
          Thread.sleep(delay * 1000);
        }
        if (j == 0) {
          for (int i = 0; i < 3; i++) {
            Runnable thread = () -> {
              clientGetLikes.run();
            };
            new Thread(thread).start();
          }
        }
      }

      completed2.await();
      stopSignal = true;
      Thread.sleep(3000);
      System.out.println("All threads completed");
      System.out.println("GETLikes Count: " + clientGetLikes.count.get());
      long end = System.currentTimeMillis();
      Dataset<Row> data = spark.createDataFrame(list, schema);
      Dataset<Row> postMean = data.filter("requestType == 'POSTImage'").groupBy().avg("latency");
      Dataset<Row> postMin = data.filter("requestType == 'POSTImage'").groupBy().min("latency");
      Dataset<Row> postMax = data.filter("requestType == 'POSTImage'").groupBy().max("latency");
      double[] post5099 = data.filter("requestType == 'POSTImage'").stat()
          .approxQuantile("latency", new double[] {0.5, 0.99}, 0);

      Dataset<Row> postLikeMean = data.filter("requestType == 'POSTLike'").groupBy().avg("latency");
      Dataset<Row> postLikeMin = data.filter("requestType == 'POSTLike'").groupBy().min("latency");
      Dataset<Row> postLikeMax = data.filter("requestType == 'POSTLike'").groupBy().max("latency");
      double[] postLike5099 = data.filter("requestType == 'POSTLike'").stat()
          .approxQuantile("latency", new double[] {0.5, 0.99}, 0);

      Dataset<Row> postDisLikeMean =
          data.filter("requestType == 'POSTDisLike'").groupBy().avg("latency");
      Dataset<Row> postDisLikeMin =
          data.filter("requestType == 'POSTDisLike'").groupBy().min("latency");
      Dataset<Row> postDisLikeMax =
          data.filter("requestType == 'POSTDisLike'").groupBy().max("latency");
      double[] postDisLike5099 = data.filter("requestType == 'POSTDisLike'").stat()
          .approxQuantile("latency", new double[] {0.5, 0.99}, 0);

      Dataset<Row> getLikesMean = data.filter("requestType == 'GETLikes'").groupBy().avg("latency");
      Dataset<Row> getLikesMin = data.filter("requestType == 'GETLikes'").groupBy().min("latency");
      Dataset<Row> getLikesMax = data.filter("requestType == 'GETLikes'").groupBy().max("latency");
      double[] getLikes5099 = data.filter("requestType == 'GETLikes'").stat()
          .approxQuantile("latency", new double[] {0.5, 0.99}, 0);

      System.out.println("GETLikes Mean Latency: " + getLikesMean.first().getDouble(0));
      System.out.println("GETLikes Min Latency: " + getLikesMin.first().getLong(0));
      System.out.println("GETLikes Max Latency: " + getLikesMax.first().getLong(0));
      System.out.println("GETLikes 50th Percentile: " + getLikes5099[0]);
      System.out.println("GETLikes 99th Percentile: " + getLikes5099[1]);
      System.out.println("");
      System.out.println("POST Mean Latency: " + postMean.first().getDouble(0));
      System.out.println("POST Min Latency: " + postMin.first().getLong(0));
      System.out.println("POST Max Latency: " + postMax.first().getLong(0));
      System.out.println("POST 50th Percentile: " + post5099[0]);
      System.out.println("POST 99th Percentile: " + post5099[1]);
      System.out.println("");
      System.out.println("POSTLike Mean Latency: " + postLikeMean.first().getDouble(0));
      System.out.println("POSTLike Min Latency: " + postLikeMin.first().getLong(0));
      System.out.println("POSTLike Max Latency: " + postLikeMax.first().getLong(0));
      System.out.println("POSTLike 50th Percentile: " + postLike5099[0]);
      System.out.println("POSTLike 99th Percentile: " + postLike5099[1]);
      System.out.println("");
      System.out.println("POSTDisLike Mean Latency: " + postDisLikeMean.first().getDouble(0));
      System.out.println("POSTDisLike Min Latency: " + postDisLikeMin.first().getLong(0));
      System.out.println("POSTDisLike Max Latency: " + postDisLikeMax.first().getLong(0));
      System.out.println("POSTDisLike 50th Percentile: " + postDisLike5099[0]);
      System.out.println("POSTDisLike 99th Percentile: " + postDisLike5099[1]);
      System.out.println("");
      System.out.println(
          "Throughput: " + ((totalThreads * 300)) / ((end - start) / 1000) +
              " requests/s");
      data.write().format("csv").save("data.csv");
      spark.stop();
      System.out.println("Time taken: " + (end - start) / 1000 + "s");

    } catch (Exception e) {
      e.printStackTrace();
    }
  }
}
