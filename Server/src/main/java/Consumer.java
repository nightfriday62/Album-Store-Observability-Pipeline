import javax.sql.DataSource;

public class Consumer {
  private final static String QUEUE_NAME = "task_queue";
  private DataSource dbSource;

  public static void main(String[] argv) throws Exception {
    DataSource dbSource = DatabaseConfigForConsumer.getDataSource();
    DoWork worker = new DoWork(dbSource);
    System.out.println(" [*] Waiting for messages. To exit press CTRL+C");
    for (int i = 0; i < 20; i++) {
      Thread t = new Thread(worker);
      t.start();
    }
  }
}
