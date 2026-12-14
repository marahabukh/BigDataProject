package codeguard.job2_similarity

import codeguard.common.{Preprocessing, KafkaReaderJob}

import org.apache.spark.ml.feature.{HashingTF, MinHashLSHModel}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._


object SimilarityJob {

  val Threshold = 0.7
  val SeenPath  = "state/seen_submissions"

  def main(args: Array[String]): Unit = {

    val inTopic  = args.headOption.getOrElse("code-submissions")
    val outTopic = if (args.length > 1) args(1) else "similarity-alerts"

    val spark = SparkSession.builder()
      .appName("CodeGuard - Job 2 live similarity")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")


    val hashingTF = HashingTF.load("models/hashing_tf")
    val model     = MinHashLSHModel.load("models/minhash_lsh")

    val tokenizeUdf = udf((code: String) => Preprocessing.tokenize(code))
    val shinglesUdf = udf((tokens: Seq[String]) => Preprocessing.shingles(tokens))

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


    def checkBatch(batch: DataFrame, batchId: Long): Unit = {
      val fresh = hashingTF.transform(batch)
        .select(keep.map(col): _*)
        .dropDuplicates("submission_id")
        .cache()

      val newCount = fresh.count()
      if (newCount > 0) {
        val maxDistance = 1.0 - Threshold
        val haveHistory = new java.io.File(SeenPath).exists()

        // the submissions we saw in earlier batches (history)
        val seen: Option[DataFrame] =
          if (!haveHistory) None
          else {
            val seenRaw = batch.sparkSession.read.option("mergeSchema", "true").parquet(SeenPath)
            Some(KafkaReaderJob.GroupColumns
              .foldLeft(seenRaw)((d, c) => if (d.columns.contains(c)) d else d.withColumn(c, lit(null).cast("string")))
              .transform(KafkaReaderJob.fillGroups)
              .select(keep.map(col): _*)
              .join(fresh.select("submission_id"), Seq("submission_id"), "left_anti"))
          }

        // the groups (university + course + assignment) that appear in this batch
        val groups = fresh.select(KafkaReaderJob.GroupColumns.map(col): _*).distinct().collect()

        // compare group by group: only submissions of the same group are ever compared
        val pairs: DataFrame = groups.map { g =>
          val inGroup = KafkaReaderJob.GroupColumns.zipWithIndex
            .map { case (c, i) => col(c) === g.getString(i) }
            .reduce(_ && _)
          val freshG = fresh.filter(inGroup)

          val inBatch: DataFrame = model.approxSimilarityJoin(freshG, freshG, maxDistance, "distance").toDF()
            .filter(col("datasetA.submission_id") =!= col("datasetB.submission_id"))
            .filter(
              col("datasetA.event_time") > col("datasetB.event_time") ||
                (col("datasetA.event_time") === col("datasetB.event_time") &&
                  col("datasetA.submission_id") > col("datasetB.submission_id")))

          seen match {
            case None => inBatch
            case Some(s) =>
              inBatch.unionByName(
                model.approxSimilarityJoin(freshG, s.filter(inGroup), maxDistance, "distance").toDF())
          }
        }.reduce(_ unionByName _)

        val alerts = pairs
          .select(
            col("datasetA.submission_id").as("submission_id"),
            col("datasetA.student_id").as("student_id"),
            col("datasetA.university_id").as("university_id"),
            col("datasetA.course_id").as("course_id"),
            col("datasetA.assignment_id").as("assignment_id"),
            col("datasetB.submission_id").as("matched_submission_id"),
            col("datasetB.student_id").as("matched_student_id"),
            round(lit(1.0) - col("distance"), 4).as("similarity"))
          .filter(col("student_id") =!= col("matched_student_id"))
          .withColumn("detected_at", date_format(current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"))
          .cache()

        val alertCount = alerts.count()


        alerts
          .select(col("submission_id").as("key"), to_json(struct(alerts.columns.map(col): _*)).as("value"))
          .write
          .format("kafka")
          .option("kafka.bootstrap.servers", "localhost:9092")
          .option("topic", outTopic)
          .save()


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
