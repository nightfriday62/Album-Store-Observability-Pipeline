import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.gson.Gson;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.servlet.*;
import javax.servlet.http.*;
import javax.servlet.annotation.*;
import java.io.IOException;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Channel;
import javax.sql.DataSource;
import java.util.UUID;


@WebServlet(name = "Server", value = "/Server")
@MultipartConfig
public class Server extends HttpServlet {
  private final String QUEUE_NAME = "task_queue";
  private com.rabbitmq.client.Connection rabbitConnection;
  private java.sql.Connection dbConnection;
  private DataSource dataSource;
  private ExpiringHashMap<String, HashMap> cache = new ExpiringHashMap<>(5000);


  @Override
  public void init() {

    ConnectionFactory factory = new ConnectionFactory();
    factory.setHost("172.31.22.15");
    try {
      rabbitConnection = factory.newConnection();
      //connectToDB();
      dataSource = DatabaseConfig.getDataSource();
      dbConnection = dataSource.getConnection();
      createAlbumsTable();
      createLikesTable();
      //dbConnection.close();
      dbConnection.close();
    } catch (Exception e) {
      e.printStackTrace();
    }
  }

  @Override
  protected void doGet(HttpServletRequest request, HttpServletResponse response)
      throws ServletException, IOException {
    response.setContentType("application/json");
    String url = request.getPathInfo();

    if (url == null || url.isEmpty()) {
      response.setStatus(HttpServletResponse.SC_NOT_FOUND);
      response.getWriter().write("missing parameters");
      return;
    }

    String transactionId = UUID.randomUUID().toString();
    Log.logTransaction("GET", "Server", "Received", transactionId, true);

    String regex = "/review/.*";
    Pattern pattern = Pattern.compile(regex);
    Matcher matcher = pattern.matcher(url);
    String[] urlParts = url.split("/");
    String lastPart = urlParts[urlParts.length - 1];
    String newUrl = url.substring(0, url.length() - lastPart.length() - 1);
    //System.out.println(newUrl);
    //System.out.println(lastPart);
    if (newUrl.equals("/IGORTON/AlbumStore/1.0.0/albums") && lastPart.equals("1")) {
      response.setStatus(HttpServletResponse.SC_OK);
      response.setContentType("application/json");

      AlbumInfo album = new AlbumInfo();
      String respondAlbum = new Gson().toJson(album);
      response.getWriter().write(respondAlbum);
      Log.logTransaction("GETAlbum", "Server", "Replied", transactionId, true);
    } else if (matcher.matches()) {
      handleReviewGet(request, response, url, transactionId);
    } else {
      response.setStatus(HttpServletResponse.SC_NOT_FOUND);
      response.getWriter().write("invalid parameters");
    }
  }

  @Override
  protected void doPost(HttpServletRequest request, HttpServletResponse response)
      throws ServletException, IOException {
    String transactionId = UUID.randomUUID().toString();
    Log.logTransaction("POST", "Server", "Received", transactionId, true);
    response.setContentType("text/plain");
    String regex = "/review/.*";
    Pattern pattern = Pattern.compile(regex);
    String url = request.getPathInfo();
    Matcher matcher = pattern.matcher(url);
    if (url == null || url.isEmpty()) {
      response.setStatus(HttpServletResponse.SC_NOT_FOUND);
      response.getWriter().write("missing parameters");
      return;
    }
    if (url.equals("/IGORTON/AlbumStore/1.0.0/albums")) {
      //connectToDB();
      handleAlbumPost(request, response, transactionId);
      return;
    }

    if (matcher.matches()) {
      hendleLikePost(request, response, transactionId);
      return;
    }
    response.setStatus(HttpServletResponse.SC_NOT_FOUND);
    response.getWriter().write("invalid parameters");
  }


  private void handleAlbumPost(HttpServletRequest request, HttpServletResponse response,
                               String transactionId) {
    try {
      Log.logTransaction("POSTAlbum", "Server", "Received", transactionId, true);
      String artist = "";
      String title = "";
      String year = "";
      byte[] data = null;
      for (Part p : request.getParts()) {
        if (p.getName().equals("image")) {
          InputStream s = p.getInputStream();
          data = s.readAllBytes();
          s.close();
        }
        if (p.getName().equals("profile[artist]")) {
          artist = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);

        }
        if (p.getName().equals("profile[title]")) {
          title = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);

        }
        if (p.getName().equals("profile[year]")) {
          year = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
          ;
        }
      }
      try (java.sql.Connection dbConnection = dataSource.getConnection()) {
        String query =
            "INSERT INTO albums (artist, title, year, image, imageSize) VALUES (?, ?, ?,?,?)";
        PreparedStatement statement =
            dbConnection.prepareStatement(query, Statement.RETURN_GENERATED_KEYS);
        statement.setString(1, artist);
        statement.setString(2, title);
        statement.setString(3, year);
        statement.setBytes(4, data);
        statement.setInt(5, data.length);
        statement.executeUpdate();

        ResultSet generatedKeys = statement.getGeneratedKeys();
        String id = "";
        if (generatedKeys.next()) {
          id = generatedKeys.getString(1);
          Log.logTransaction("POSTAlbum", "Server", "RetrieveID", transactionId, true);
        } else {
          Log.logTransaction("POSTAlbum", "Server", "RetrieveID", transactionId, false);
        }
        statement.close();

        AlbumInfo newAlbum = new AlbumInfo(id, artist, title, year);
        response.setStatus(HttpServletResponse.SC_CREATED);
        response.getWriter().write(new Gson().toJson(newAlbum));
        Log.logTransaction("POSTAlbum", "Server", "Replied", transactionId, true);
      }
      //closeDB();
    } catch (SQLException e) {
      Log.logTransaction("POSTAlbum", "Server", "OpenDBConnection", transactionId, false);
    } catch (Exception e) {
      e.printStackTrace();
    }
  }

  private void hendleLikePost(HttpServletRequest request, HttpServletResponse response,
                              String transactionId) {
    try {
      Log.logTransaction("POSTLike", "Server", "Received", transactionId, true);
      String url = request.getPathInfo();
      String[] urlParts = url.split("/");
      String albumId = urlParts[urlParts.length - 1];
      String like = urlParts[urlParts.length - 2];

      Like newLike = new Like();
      newLike.albumId = albumId;
      newLike.like = like;
      newLike.transactionID = transactionId;
      response.setStatus(HttpServletResponse.SC_CREATED);
      Channel channel = rabbitConnection.createChannel();
      if (channel == null) {
        Log.logTransaction("POSTLike", "Server", "OpenRabbitConnection", transactionId, false);
      } else {
        Log.logTransaction("POSTLike", "Server", "OpenRabbitConnection", transactionId, true);
      }
      channel.queueDeclare(QUEUE_NAME, false, false, false, null);
      channel.basicPublish("", QUEUE_NAME, null, new Gson().toJson(newLike).getBytes());
      channel.close();
      Log.logTransaction("POSTLike", "Server", "SendToRabbit", transactionId, true);
    } catch (Exception e) {
      e.printStackTrace();
    }
  }

  private void createAlbumsTable() {
    String createTableSQL = "CREATE TABLE IF NOT EXISTS albums ("
        + "id INT AUTO_INCREMENT PRIMARY KEY, "
        + "artist VARCHAR(255) NOT NULL, "
        + "title VARCHAR(255) NOT NULL, "
        + "year VARCHAR(4) NOT NULL, "
        + "image BLOB, "
        + "imageSize INT"
        + ")";
    try (Statement statement = dbConnection.createStatement()) {
      statement.execute(createTableSQL);
    } catch (SQLException e) {
      e.printStackTrace();
    }
  }

  private void createLikesTable() {
    String createTableSQL = "CREATE TABLE IF NOT EXISTS likes ("
        + "id INT AUTO_INCREMENT PRIMARY KEY, "
        + "albumId INT NOT NULL, "
        + "liking ENUM('like', 'dislike') NOT NULL"
        + ")";
    try (Statement statement = dbConnection.createStatement()) {
      statement.execute(createTableSQL);
    } catch (SQLException e) {
      e.printStackTrace();
    }
  }

  private void handleReviewGet(HttpServletRequest request, HttpServletResponse response,
                               String url, String transactionId) {
    try {
      String[] urlParts = url.split("/");
      String albumId = urlParts[urlParts.length - 1];
      Log.logTransaction("GETReview", "Server", "Received", transactionId, true);
      if (cache.containsKey(albumId)) {
        response.setStatus(HttpServletResponse.SC_OK);
        response.setContentType("application/json");
        response.getWriter().write(new Gson().toJson(cache.get(albumId)));
        Log.logTransaction("GETReview", "Server", "SendFromCache", transactionId, true);
        return;
      } else {
        try (java.sql.Connection dbConnection = dataSource.getConnection()) {
          Log.logTransaction("GETReview", "Server", "OpenDBConnection", transactionId, true);
          String query =
              "SELECT liking, COUNT(*) as count FROM likes WHERE albumId = ? GROUP BY liking";
          PreparedStatement statement = dbConnection.prepareStatement(query);
          statement.setString(1, albumId);
          ResultSet resultSet = statement.executeQuery();
          String likes = "";
          String dislikes = "";
          for (int i = 0; resultSet.next() && i < 2; i++) {
            if (resultSet.getString("liking").equals("like")) {
              likes = resultSet.getString("count");
            } else {
              dislikes = resultSet.getString("count");
            }
          }
          Log.logTransaction("GETReview", "Server", "Query", transactionId, true);
          statement.close();
          response.setStatus(HttpServletResponse.SC_OK);
          response.setContentType("applicaiton/json");
          response.getWriter().write("{\"likes\":" + likes + ", \"dislikes\":" + dislikes + "}");
          Log.logTransaction("GETReview", "Server", "SentFromQuery", transactionId, true);
          HashMap<String, String> likesMap = new HashMap<>();
          likesMap.put("likes", likes);
          likesMap.put("dislikes", dislikes);
          cache.put(albumId, likesMap);
        }
      }
    } catch (SQLException e) {
      Log.logTransaction("GETReview", "Server", "OpenDBConnection", transactionId, false);
    } catch (Exception e) {
      e.printStackTrace();
    }
  }

}

