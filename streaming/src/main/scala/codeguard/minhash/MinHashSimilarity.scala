package codeguard.minhash

import codeguard.common.{Preprocessing, KafkaReaderJob}

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.ml.feature.{HashingTF, MinHashLSH}

object MinHashSimilarity {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("CodeGuard - MinHash Similarity")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    // only submissions of the same group (university, course, assignment) count as similar
    val groupKeys = KafkaReaderJob.GroupColumns

    val submissions = KafkaReaderJob.fillGroups(
      spark.read
        .json("../producer/data/submissions.jsonl")
        .select("submission_id", "student_id", "university_id", "course_id", "assignment_id", "code"))

    println("Total submissions: " + submissions.count())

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

    val hashingTF = new HashingTF()
      .setInputCol("shingles")
      .setOutputCol("features")
      .setNumFeatures(262144)
      .setBinary(true)

    val featureData = hashingTF.transform(processed)
      .select((Seq("submission_id", "student_id") ++ groupKeys ++ Seq("shingles", "features")).map(col): _*)
      .cache()

    println("Valid submissions: " + featureData.count())

    val minHash = new MinHashLSH()
      .setInputCol("features")
      .setOutputCol("hashes")
      .setNumHashTables(5)
      .setSeed(42L)

    val startTime = System.nanoTime()
    val model = minHash.fit(featureData)

    println("MinHash LSH model trained successfully")

    val similarPairs = model.approxSimilarityJoin(
        featureData,
        featureData,
        0.3,
        "distance"
      )
      .filter(
        col("datasetA.submission_id") <
          col("datasetB.submission_id")
      )
      .filter(
        groupKeys
          .map(c => col(s"datasetA.$c") === col(s"datasetB.$c"))
          .reduce(_ && _)
      )
      .select(
        col("datasetA.submission_id").alias("submission_1"),
        col("datasetB.submission_id").alias("submission_2"),
        col("distance"),
        (lit(1.0) - col("distance")).alias("similarity")
      )
      .cache()

    val pairCount = similarPairs.count()

    val endTime = System.nanoTime()

    val executionTime =
      (endTime - startTime) / 1000000000.0

    println("Similar pairs found: " + pairCount)

    println(f"MinHash execution time: $executionTime%.3f seconds")
    similarPairs
      .orderBy(desc("similarity"))
      .show(20, false)



    val resultsDir = new java.io.File("results")
    resultsDir.mkdirs()

    val writer = new java.io.PrintWriter(
      "results/minhash_pairs.csv"
    )

    try {
      writer.println(
        "submission_1,submission_2,distance,similarity"
      )

      similarPairs.collect().foreach { row =>
        writer.println(
          s"${row.getString(0)},${row.getString(1)},${row.getDouble(2)},${row.getDouble(3)}"
        )
      }
    } finally {
      writer.close()
    }

    println("MinHash results saved successfully")
    similarPairs.unpersist()
    featureData.unpersist()

    spark.stop()
  }
}