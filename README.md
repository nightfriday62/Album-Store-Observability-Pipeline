# Album Store & Observability Pipeline

This project combines a Java album-store service and load generator with an asynchronous likes workflow and an application-log observability pipeline. The final-project report describes a deployment on AWS EC2 and evaluates collecting application logs independently from the application’s request path.

## System design

```text
Client load generator
        |
        v
Album Store servlet -----> MySQL (albums and likes)
        |
        +-----------------> RabbitMQ task_queue -----> 20 Consumer workers
        |
        +-----------------> Logback JSON file
                                  |
                                  v
                              Fluent Bit
                                  |
                                  v
                              InfluxDB -----> Grafana
```

The servlet stores album data in MySQL. Like and dislike requests are sent to RabbitMQ and persisted asynchronously by 20 consumer workers. The client generates concurrent HTTP requests and uses Spark to summarize request latency and throughput.

### Observability design

The application records transaction events through Logback to a rolling JSON log file. Entries include the measurement/operation, source, transaction ID, and success status. Fluent Bit tails the file, parses the log records, and forwards them to InfluxDB; Grafana is used to visualize the collected data.

The report considers three logging approaches: writing directly from the application to a database, forwarding logs through a centralized service, and using an intermediate collector. It selects Fluent Bit as the intermediate collector to decouple log transport from application request handling while keeping the pipeline relatively simple. The report's comparison found no significant increase in resource consumption for the selected pipeline in its tested setup.

## Repository layout

| Path | Purpose |
| --- | --- |
| `Server/` | Servlet, database access, RabbitMQ consumer, and Logback configuration |
| `Client/` | Concurrent HTTP load generator and latency analysis |
| `Fluent-Bit/` | Fluent Bit parsers and example pipeline configurations |
| `Final_Project_Report_Boyuan.pdf` | Project design and evaluation report |

## Build and run

This section summarizes the operational details; the repository does not include a one-command deployment.

- **Requirements:** Java 11 or later, Maven, a Servlet 4.0-compatible container, MySQL, RabbitMQ, Fluent Bit, InfluxDB, and Grafana.
- **Build:** From the repository root, run `mvn -f Client/pom.xml package` and `mvn -f Server/pom.xml package`. Both builds succeed. The projects produce ordinary JARs; the server has no WAR/container deployment configuration, and the client JAR is not packaged with its dependencies.
- **Configure and deploy:** Replace the database and RabbitMQ settings currently embedded in Java source with values for your environment; keep real credentials out of source control. Configure the container or proxy to route the client’s paths to the servlet: the servlet is mapped to `/Server`, while the client requests `/IGORTON/AlbumStore/1.0.0/...` and `/review/...`. Update the image path in `Client/src/main/java/Main.java`, which currently points to a local absolute path.
- **Logging pipeline:** Logback writes to `$HOME/CS6650Project/myApp.json`. Point Fluent Bit at that file, set `INFLUXDB_TOKEN`, and configure the endpoint, bucket, organization, and parser for your environment. `Fluent-Bit/fluent-bit.conf` is a classic-format example targeting local InfluxDB; `fluent-bit.yaml` is a YAML example with placeholder values and a hosted endpoint. They are environment-specific alternatives, not ready-to-run interchangeable configs. Grafana dashboard definitions are not included.
- **Requests and load test:** The client uses `GET /IGORTON/AlbumStore/1.0.0/albums/1`, `POST /IGORTON/AlbumStore/1.0.0/albums`, `POST /review/like/{albumId}`, `POST /review/dislike/{albumId}`, and `GET /review/{albumId}`. `Client/src/main/java/Main.java` takes four arguments: thread-group size, number of groups, delay between groups in seconds, and server IP/host. It writes measurements to `data.csv`.
