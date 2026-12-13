package codeguard.common

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object KafkaReaderJob {


  val submissionSchema: StructType = new StructType()
    .add("submission_id", StringType)
    .add("student_id", StringType)
    .add("university_id", StringType)
    .add("course_id", StringType)
    .add("assignment_id", StringType)
    .add("timestamp", StringType)
    .add("code", StringType)

  // university / course / assignment of a submission (old messages without them get "unknown")
  val GroupColumns: Seq[String] = Seq("university_id", "course_id", "assignment_id")

  def fillGroups(df: org.apache.spark.sql.DataFrame): org.apache.spark.sql.DataFrame =
    GroupColumns.foldLeft(df)((d, c) => d.withColumn(c, coalesce(col(c), lit("unknown"))))

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("CodeGuard - Kafka reader")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val raw = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "code-submissions")
      .option("startingOffsets", "earliest")
      .load()

    val submissions = raw
      .selectExpr("CAST(value AS STRING) AS json", "partition", "offset")
      .select(from_json(col("json"), submissionSchema).as("data"), col("partition"), col("offset"))
      .select("data.*", "partition", "offset")


    val query = submissions.writeStream
      .format("console")
      .option("truncate", "false")
      .option("checkpointLocation", "checkpoints/kafka-reader")
      .start()

    query.awaitTermination()
  }
}
