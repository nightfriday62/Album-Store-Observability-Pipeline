import org.apache.commons.dbcp2.BasicDataSource;
import javax.sql.DataSource;

public class DatabaseConfig {
  public static DataSource getDataSource() {
    BasicDataSource ds = new BasicDataSource();
    ds.setDriverClassName("com.mysql.cj.jdbc.Driver");
    ds.setUrl("jdbc:mysql://database-1.c7umn9nswcwu.us-west-2.rds.amazonaws.com:3306/albumstore");
    ds.setUsername("admin");
    ds.setPassword("password");

    // Connection Pool Settings
    ds.setMaxTotal(90);      // Max connections
    ds.setMaxIdle(10);       // Max idle connections
    ds.setMinIdle(5);        // Min idle connections
    ds.setMaxWaitMillis(5000); // Timeout for waiting connections

    ds.setRemoveAbandonedOnBorrow(true);
    ds.setRemoveAbandonedTimeout(60);
    ds.setLogAbandoned(true);

    return ds;
  }
}
