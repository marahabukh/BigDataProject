package codeguard.minhash

import codeguard.common.{Preprocessing, KafkaReaderJob}

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object ExactJaccard {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("CodeGuard - Exact Jaccard")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.sql.autoBroadcastJoinThreshold", "-1")
      .config("spark.sql.adaptive.enabled", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    // university, course and assignment come with every submission: only submissions of the
    // same group (same university, course and assignment) are compared, like in the streaming job
    val groupKeys = KafkaReaderJob.GroupColumns

    val submissions = KafkaReaderJob.fillGroups(
      spark.read
        .json("../producer/data/submissions.jsonl")
        .select("submission_id", "university_id", "course_id", "assignment_id", "code"))

    val tokenizeUDF = udf((code: String) =>
      Preprocessing.tokenize(code)
    )

    val shinglesUDF = udf((tokens: Seq[String]) =>
      Preprocessing.shingles(tokens)
    )

    val processed = submissions
      .withColumn("tokens", tokenizeUDF(col("code")))
      .withColumn("shingles", shinglesUDF(col("tokens")))
      .filter(size(col("shingles")) > 0)
      .select((Seq("submission_id") ++ groupKeys ++ Seq("shingles")).map(col): _*)
      .repartition(8)
      .cache()

    val total = processed.count()

    println("Partitions: " + processed.rdd.getNumPartitions)

    println("Total valid submissions: " + total)

    // comparisons inside each group: n * (n - 1) / 2 for every group
    val comparisons = processed.groupBy(groupKeys.map(col): _*).count()
      .collect().map(_.getLong(groupKeys.length)).map(n => n * (n - 1) / 2).sum

    println("Total possible comparisons (inside groups): " + comparisons)

    val startTime = System.nanoTime()

    val sameGroup = groupKeys
      .map(c => col(s"a.$c") === col(s"b.$c"))
      .reduce(_ && _)

    val pairs = processed.alias("a")
      .join(
        processed.alias("b"),
        sameGroup && col("a.submission_id") < col("b.submission_id")
      )
      .select(
        col("a.submission_id").alias("submission_1"),
        col("b.submission_id").alias("submission_2"),

        size(
          array_intersect(
            col("a.shingles"),
            col("b.shingles")
          )
        ).alias("intersection"),

        size(
          array_union(
            col("a.shingles"),
            col("b.shingles")
          )
        ).alias("union")
      )
      .withColumn(
        "similarity",
        col("intersection").cast("double") / col("union")
      )
      .filter(col("similarity") > 0.7)
      .select(
        "submission_1",
        "submission_2",
        "similarity"
      )
      .cache()

    val pairCount = pairs.count()

    val endTime = System.nanoTime()

    val executionTime =
      (endTime - startTime) / 1000000000.0

    println("Exact Jaccard pairs found: " + pairCount)

    println(f"Execution time: $executionTime%.3f seconds")

    pairs
      .orderBy(desc("similarity"))
      .show(20, false)

    val resultsDir = new java.io.File("results")
    resultsDir.mkdirs()

    val writer = new java.io.PrintWriter(
      "results/exact_jaccard_pairs.csv"
    )

    try {
      writer.println(
        "submission_1,submission_2,similarity"
      )

      pairs.collect().foreach { row =>
        writer.println(
          s"${row.getString(0)},${row.getString(1)},${row.getDouble(2)}"
        )
      }
    } finally {
      writer.close()
    }

    println("Exact Jaccard results saved successfully")

    pairs.unpersist()
    processed.unpersist()

    spark.stop()
  }
}