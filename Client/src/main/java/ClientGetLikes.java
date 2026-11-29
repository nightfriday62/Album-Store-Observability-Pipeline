import java.io.IOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.CloseableHttpResponse;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;

public class ClientGetLikes implements Runnable {
  private String getUrl;
  private CloseableHttpClient client;
  private List<String> albumIDs;
  private List<Row> data;
  public AtomicInteger count = new AtomicInteger(0);

  public ClientGetLikes(String IPAddr, CloseableHttpClient client, List<String> albumIDs,
                        List<Row> data) {
    this.getUrl = "http://" + IPAddr + "/review/";
    this.client = client;
    this.albumIDs = albumIDs;
    this.data = data;
  }

  // stolen from https://hc.apache.org/httpclient-legacy/tutorial.html
  public void run() {

    while (!Main.stopSignal) {



      String albumID = albumIDs.get((int) (Math.random() * albumIDs.size()));
      String getLikesUrl = getUrl + albumID;
      //System.out.println(getLikesUrl);
      // Create a method instance.
      HttpGet getMethod = new HttpGet(getLikesUrl);

      // Create a post method instance.

      // Provide custom retry handler is necessary
    /*
    getMethod.getParams().setParameter(HttpMethodParams.RETRY_HANDLER,
        new DefaultHttpMethodRetryHandler(5, false));
     */
      try {
        long start = System.currentTimeMillis();
        // Execute the method.
        CloseableHttpResponse response = client.execute(getMethod);

        int statusCode = response.getCode();
        if (statusCode != HttpStatus.SC_OK) {
          System.err.println("Method failed: " + statusCode);
        }

        // Read the response body.
        byte[] responseBody = response.getEntity().getContent().readAllBytes();
        System.out.println(new String(responseBody));
        long end = System.currentTimeMillis();
        long latency = end - start;
        data.add(RowFactory.create(start, "GETLikes", latency, statusCode));
        count.incrementAndGet();
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    }
  }

}
