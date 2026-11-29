import com.google.gson.Gson;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import javax.sql.DataSource;

public class DoWork implements Runnable {
  private final static String QUEUE_NAME = "task_queue";
  private static final String URL =
      "jdbc:mysql://database-1.c7umn9nswcwu.us-west-2.rds.amazonaws.com:3306/albumstore";
  private static final String USER = "admin";
  private static final String PASSWORD = "Password";
  private DataSource dbSource;

  public DoWork(DataSource dbSource) {
    this.dbSource = dbSource;
  }

  public void run() {
    try {
      ConnectionFactory factory = new ConnectionFactory();
      factory.setHost("172.31.22.15");
      Connection connection = factory.newConnection();
      Channel channel = connection.createChannel();

      boolean durable = false;
      channel.queueDeclare("task_queue", durable, false, false, null);
      channel.basicQos(1);
      DeliverCallback deliverCallback = (consumerTag, delivery) -> {
        String message = new String(delivery.getBody(), "UTF-8");
        Gson gson = new Gson();
        Like like = gson.fromJson(message, Like.class);
        String transactionId = like.transactionID;
        Log.logTransaction("POSTLikes", "Consumer", "GrabFromQueue", transactionId, true);
        try (java.sql.Connection dbConnection = dbSource.getConnection()) {
          String query = "INSERT INTO likes (albumId, liking) VALUES (?, ?)";
          try {
            PreparedStatement statement = dbConnection.prepareStatement(query);
            statement.setString(1, like.albumId);
            statement.setString(2, like.like);
            statement.executeUpdate();
            statement.close();
          } catch (Exception e) {
            e.printStackTrace();
          }
        } catch (SQLException e) {
          Log.logTransaction("POSTLikes", "Consumer", "OpenDBConnection", transactionId, false);
        } catch (Exception e) {
          e.printStackTrace();
        }
        channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
        Log.logTransaction("POSTLikes", "Consumer", "SendToDB", transactionId, true);
      };

      boolean autoAck = false; // acknowledgment is covered below
      channel.basicConsume(QUEUE_NAME, autoAck, deliverCallback, consumerTag -> {
      });

    } catch (Exception e) {
      e.printStackTrace();
    }

  }
}
