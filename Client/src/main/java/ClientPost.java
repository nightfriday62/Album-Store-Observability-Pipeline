import java.io.File;
import java.io.IOException;
import java.util.List;
import org.apache.hadoop.shaded.com.google.gson.Gson;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.entity.mime.HttpMultipartMode;
import org.apache.hc.client5.http.entity.mime.MultipartEntityBuilder;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.CloseableHttpResponse;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.hc.core5.http.ParseException;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;

public class ClientPost implements Runnable {
  private String postUrl;
  private String IPAddr;
  private CloseableHttpClient client;
  private List<Row> data;
  private File file;
  private List<String> albumIDs;


  public ClientPost(String IPAddr, CloseableHttpClient client, List<Row> data, File file, List<String> albumIDs) {
    this.postUrl = "http://" + IPAddr + "/IGORTON/AlbumStore/1.0.0/albums";
    this.IPAddr = IPAddr;
    this.client = client;
    this.data = data;
    this.file = file;
    this.albumIDs = albumIDs;
  }

  // stolen from https://hc.apache.org/httpclient-legacy/tutorial.html
  public void run() {
    MultipartEntityBuilder builder = MultipartEntityBuilder.create();
    builder.setMode(HttpMultipartMode.STRICT);

    builder.addBinaryBody("image",
        file, ContentType.IMAGE_JPEG,
        "Example.jpg");
    builder.addTextBody("profile[artist]", "1234", ContentType.TEXT_PLAIN);
    builder.addTextBody("profile[title]", "2345", ContentType.TEXT_PLAIN);
    builder.addTextBody("profile[year]", "3456", ContentType.TEXT_PLAIN);
    HttpEntity entity = builder.build();

    // Create a post method instance.
    HttpPost postMethod = new HttpPost(postUrl);


    // Provide custom retry handler is necessary
    /*postMethod.getParams().setParameter(HttpMethodParams.RETRY_HANDLER,
        new DefaultHttpMethodRetryHandler(5, true));
    */
    try {
      postMethod.setEntity(entity);
      long start = System.currentTimeMillis();
      CloseableHttpResponse response = client.execute(postMethod);

      Gson gson = new Gson();
      AlbumInfo albumInfo =
          gson.fromJson(EntityUtils.toString(response.getEntity()), AlbumInfo.class);

      String id = albumInfo.getId();
      //System.out.println(id);

      int statusCode = response.getCode();
      long end = System.currentTimeMillis();
      long latency = end - start;
      data.add(RowFactory.create(start, "POSTImage", latency, statusCode));

      String postLike =
          "http://" + IPAddr + "/review/like/" + id;
      String postDislike =
          "http://" + IPAddr + "/review/dislike/" + id;

      start = System.currentTimeMillis();
      HttpPost postLikeMethod = new HttpPost(postLike);
      CloseableHttpResponse responseLike = client.execute(postLikeMethod);
      int statusCodeLike = responseLike.getCode();
      end = System.currentTimeMillis();
      latency = end - start;
      data.add(RowFactory.create(start, "POSTLike", latency, statusCodeLike));

      start = System.currentTimeMillis();
      responseLike = client.execute(postLikeMethod);
      statusCodeLike = responseLike.getCode();
      //System.out.println(statusCodeLike);
      end = System.currentTimeMillis();
      latency = end - start;
      data.add(RowFactory.create(start, "POSTLike", latency, statusCodeLike));

      start = System.currentTimeMillis();
      HttpPost postDislikeMethod = new HttpPost(postDislike);
      CloseableHttpResponse responseDislike = client.execute(postDislikeMethod);
      int statusCodeDisLike = responseDislike.getCode();
      end = System.currentTimeMillis();
      latency = end - start;
      data.add(RowFactory.create(start, "POSTDisLike", latency, statusCodeDisLike));

      //System.out.println(statusCode);
      if (statusCode != HttpStatus.SC_CREATED) {
        System.err.println("Post Method failed: " + statusCode);
      }

      // Consume response content
      EntityUtils.consume(response.getEntity());
      albumIDs.add(id);

    } catch (IOException e) {
      System.err.println("Fatal transport error: " + e.getMessage());
      e.printStackTrace();
    } catch (ParseException e) {
      throw new RuntimeException(e);
    } catch (NullPointerException e) {
      e.printStackTrace();
    }
  }
}
