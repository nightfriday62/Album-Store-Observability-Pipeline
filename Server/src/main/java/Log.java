import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.core.util.StatusPrinter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Log {
    private static final Logger logger = LoggerFactory.getLogger(Log.class);

  static void logTransaction(String measurement, String source, String operation, String transacID, boolean success) {
    String logEntry = String.format(
        "{" +
            "\"measurement\":\"%s\", " +
            "\"source\":\"%s\", " +
            "\"Operation\":\"%s\", " +
            "\"transacID\":\"%s\", " +
            "\"success\":%b, " +
            "}",
        measurement,
        source,
        operation,
        transacID,
        success
    );
    logger.info(logEntry);
  }

}
