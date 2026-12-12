package codeguard

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object IngestJob {

  def main(args: Array[String]): Unit = {

    val topic = args.headOption.getOrElse("code-submissions")

    val spark = SparkSession.builder()
      .appName("CodeGuard - Ingest job")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val tokenizeUdf = udf((code: String) => Preprocessing.tokenize(code))
    val shinglesUdf = udf((tokens: Seq[String]) => Preprocessing.shingles(tokens))

    val raw = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", topic)
      .option("startingOffsets", "earliest")
      .load()

    val submissions = raw
      .selectExpr("CAST(value AS STRING) AS json", "timestamp AS kafka_time")
      .select(from_json(col("json"), KafkaReaderJob.submissionSchema).as("data"), col("kafka_time"))
      .select("data.*", "kafka_time")

    val withTime = submissions
      .withColumn("event_time", coalesce(to_timestamp(col("timestamp")), col("kafka_time")))


    val processed = withTime
      .filter(col("code").isNotNull)
      .withColumn("tokens", tokenizeUdf(col("code")))
      .withColumn("shingles", shinglesUdf(col("tokens")))
      .withColumn("num_tokens", size(col("tokens")))
      .withColumn("num_shingles", size(col("shingles")))
      .select("submission_id", "student_id", "event_time", "code",
        "num_tokens", "num_shingles", "tokens", "shingles")

    // every micro-batch of clean submissions goes into MongoDB (collection: submissions)
    processed.writeStream
      .queryName("submissions")
      .foreachBatch { (batch: DataFrame, batchId: Long) =>
        MongoSink.write(batch, "submissions")
        println(s"Batch $batchId: saved ${batch.count()} submissions to MongoDB")
      }
      .option("checkpointLocation", s"checkpoints/$topic/ingest")
      .start()

    val windowCounts = processed
      .withWatermark("event_time", "10 minutes")
      .groupBy(window(col("event_time"), "5 minutes"))
      .agg(
        count("*").as("submissions"),
        approx_count_distinct("student_id").as("students"),
        round(avg("num_tokens"), 1).as("avg_tokens")
      )
      .select(
        col("window.start").as("window_start"),
        col("window.end").as("window_end"),
        col("submissions"), col("students"), col("avg_tokens")
      )

    // "update" sends a window again every time its count changes,
    // so we upsert by window_start: the newer row replaces the older one
    windowCounts.writeStream
      .queryName("window_counts")
      .outputMode("update")
      .foreachBatch { (batch: DataFrame, _: Long) =>
        MongoSink.upsert(batch, "window_stats", "window_start")
        batch.orderBy("window_start").show(false)
      }
      .option("checkpointLocation", s"checkpoints/$topic/windows")
      .start()


    spark.streams.awaitAnyTermination()
  }
}
