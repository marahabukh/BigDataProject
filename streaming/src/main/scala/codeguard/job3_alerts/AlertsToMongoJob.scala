package codeguard.job3_alerts

import codeguard.common.{KafkaReaderJob, MongoSink}

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, from_json, try_to_timestamp}
import org.apache.spark.sql.types._

object AlertsToMongoJob {
  private val alertSchema = new StructType()
    .add("submission_id", StringType)
    .add("student_id", StringType)
    .add("university_id", StringType)
    .add("course_id", StringType)
    .add("assignment_id", StringType)
    .add("matched_submission_id", StringType)
    .add("matched_student_id", StringType)
    .add("similarity", DoubleType)
    .add("detected_at", StringType)

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("AlertsToMongoJob")
      .master("local[2]")
      .getOrCreate()

    try {
      val alerts = spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", args.headOption.getOrElse("similarity-alerts"))
        .option("startingOffsets", "earliest")
        .load()
        .selectExpr("CAST(value AS STRING) AS json")
        .select(from_json(col("json"), alertSchema).as("alert"))
        .select("alert.*")
        .transform(KafkaReaderJob.fillGroups) // old alerts without a course get "unknown"
        .withColumn("detected_at", try_to_timestamp(col("detected_at")))
        .filter(col("detected_at").isNotNull)

      val query = alerts.writeStream
        .option("checkpointLocation", "checkpoints/alerts")
        .foreachBatch { (batch: DataFrame, _: Long) =>
          MongoSink.write(batch, "alerts")
        }
        .start()

      query.awaitTermination()
    } finally {
      spark.stop()
    }
  }
}