package codeguard.job2_similarity

import codeguard.common.{Preprocessing, KafkaReaderJob}

import org.apache.spark.ml.feature.{HashingTF, MinHashLSHModel}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

// Job 2: live similarity detection.
// Every new submission from Kafka is compared with all earlier submissions
// of the same university, course and assignment, using Nabeeha's saved
// MinHash LSH model. Similar pairs are sent as alerts to the Kafka topic similarity-alerts.
object SimilarityJob {

  val Threshold = 0.7                       // similarity above this = alert
  val SeenPath  = "state/seen_submissions"  // every submission already checked

  def main(args: Array[String]): Unit = {

    val inTopic  = args.headOption.getOrElse("code-submissions")
    val outTopic = if (args.length > 1) args(1) else "similarity-alerts"

    val spark = SparkSession.builder()
      .appName("CodeGuard - Job 2 live similarity")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    // Nabeeha's saved model: shingles -> features -> MinHash signature
    val hashingTF = HashingTF.load("models/hashing_tf")
    val model     = MinHashLSHModel.load("models/minhash_lsh")

    val tokenizeUdf = udf((code: String) => Preprocessing.tokenize(code))
    val shinglesUdf = udf((tokens: Seq[String]) => Preprocessing.shingles(tokens))

    // Same reading and cleaning as Job 1
    val raw = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", inTopic)
      .option("startingOffsets", "earliest")
      .load()
      .selectExpr("CAST(value AS STRING) AS json", "timestamp AS kafka_time")
      .select(from_json(col("json"), KafkaReaderJob.submissionSchema).as("data"), col("kafka_time"))
      .select("data.*", "kafka_time")

    val submissions = KafkaReaderJob.fillGroups(raw)
      .withColumn("event_time", coalesce(to_timestamp(col("timestamp")), col("kafka_time")))
      .filter(col("code").isNotNull)
      .withColumn("shingles", shinglesUdf(tokenizeUdf(col("code"))))
      .filter(size(col("shingles")) > 0)
      .select("submission_id", "student_id", "university_id", "course_id", "assignment_id",
        "event_time", "shingles")

    val keep = Seq("submission_id", "student_id", "university_id", "course_id", "assignment_id",
      "event_time", "features")

    // Two submissions are only compared if they belong to the same
    // university, course and assignment (copying is only meaningful there)
    val sameGroup = KafkaReaderJob.GroupColumns
      .map(c => col(s"datasetA.$c") === col(s"datasetB.$c"))
      .reduce(_ && _)

    // For every micro-batch: compare, send alerts, remember the batch
    def checkBatch(batch: DataFrame, batchId: Long): Unit = {
      val fresh = hashingTF.transform(batch)
        .select(keep.map(col): _*)
        .dropDuplicates("submission_id")
        .cache()

      val newCount = fresh.count()
      if (newCount > 0) {
        val maxDistance = 1.0 - Threshold
        val haveHistory = new java.io.File(SeenPath).exists()

        // a) new submissions vs each other (the later one is the "new" one)
        val inBatch: DataFrame = model.approxSimilarityJoin(fresh, fresh, maxDistance, "distance").toDF()
          .filter(col("datasetA.submission_id") =!= col("datasetB.submission_id"))
          .filter(
            col("datasetA.event_time") > col("datasetB.event_time") ||
              (col("datasetA.event_time") === col("datasetB.event_time") &&
                col("datasetA.submission_id") > col("datasetB.submission_id")))

        // b) new submissions vs everything seen in earlier batches
        val pairs: DataFrame =
          if (!haveHistory) inBatch
          else {
            val seenRaw = batch.sparkSession.read.option("mergeSchema", "true").parquet(SeenPath)
            // history saved before we had universities/courses gets "unknown"
            val seen = KafkaReaderJob.GroupColumns
              .foldLeft(seenRaw)((d, c) => if (d.columns.contains(c)) d else d.withColumn(c, lit(null).cast("string")))
              .transform(KafkaReaderJob.fillGroups)
              .select(keep.map(col): _*)
              .join(fresh.select("submission_id"), Seq("submission_id"), "left_anti")
            inBatch.unionByName(model.approxSimilarityJoin(fresh, seen, maxDistance, "distance").toDF())
          }

        val alerts = pairs
          .filter(sameGroup)
          .select(
            col("datasetA.submission_id").as("submission_id"),
            col("datasetA.student_id").as("student_id"),
            col("datasetA.university_id").as("university_id"),
            col("datasetA.course_id").as("course_id"),
            col("datasetA.assignment_id").as("assignment_id"),
            col("datasetB.submission_id").as("matched_submission_id"),
            col("datasetB.student_id").as("matched_student_id"),
            round(lit(1.0) - col("distance"), 4).as("similarity"))
          .filter(col("student_id") =!= col("matched_student_id")) // own resubmission is not plagiarism
          .withColumn("detected_at", date_format(current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"))
          .cache()

        val alertCount = alerts.count()

        // send alerts to Kafka as JSON
        alerts
          .select(col("submission_id").as("key"), to_json(struct(alerts.columns.map(col): _*)).as("value"))
          .write
          .format("kafka")
          .option("kafka.bootstrap.servers", "localhost:9092")
          .option("topic", outTopic)
          .save()

        // remember this batch for the next ones
        fresh.write.mode("append").parquet(SeenPath)

        println(s"Batch $batchId: $newCount new submissions, $alertCount alerts sent to $outTopic")
        if (alertCount > 0) alerts.orderBy(desc("similarity")).show(10, truncate = false)
        alerts.unpersist()
      }
      fresh.unpersist()
    }

    submissions.writeStream
      .queryName("similarity")
      .foreachBatch(checkBatch _)
      .option("checkpointLocation", s"checkpoints/$inTopic/similarity")
      .start()
      .awaitTermination()
  }
}
