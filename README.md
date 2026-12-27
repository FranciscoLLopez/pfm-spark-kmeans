# TFM-Master-Kschool Francisco Lopez
Evaluation exercise for Big Data Architech 
K-Means machine Learning over Kafka's stream. Using Apache Spark, with an HTML scatter plot as output.

## Building
Requires Java 11 or 17 and Maven 3.6+.

    mvn package

The application is left in `target/` and the libraries that Spark does not include in `target/jars/`.
Copy them next to `config/` as `jars/` and launch as shown in `scripts/example_scripts.txt`.

## Dependencies

| Component | Version | Use |
|---|---|---|
| [Apache Spark](https://spark.apache.org) | 3.5.10 (LTS) | Batch, streaming and MLlib (K-Means, PCA) |
| [Scala](https://www.scala-lang.org) | 2.12.18 | Language |
| [Apache Kafka](https://kafka.apache.org) | client bundled with Spark's connector | Stream source |
| [Apache Kudu](https://kudu.apache.org) | 1.18.1 | Storage |
| [Apache Flume](https://flume.apache.org) | see `flume/agente.conf` | Kafka to HDFS |
| [Maven](https://maven.apache.org) | 3.6+ | Build |

## Output
* **Plot:** a standalone HTML file, `plot_file` in `config/application.conf`. In streaming it shows the latest micro-batch.
* **CSV on HDFS:** `orderFolder` has every row, the most anomalous first (greatest distance to its centroid). `realFraud` has only the rows labelled as fraud.

The `class` label and the `id` column are never used to train the model.
