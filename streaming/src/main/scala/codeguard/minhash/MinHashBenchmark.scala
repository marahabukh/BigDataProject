package codeguard.minhash

import codeguard.common.{Preprocessing, KafkaReaderJob}

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.ml.feature.{HashingTF, MinHashLSH}

object MinHashBenchmark {

  case class BenchmarkResult(
                              hashTables: Int,
                              pairsFound: Long,
                              truePositives: Long,
                              falsePositives: Long,
                              falseNegatives: Long,
                              precision: Double,
                              recall: Double,
                              f1Score: Double,
                              executionTimeSeconds: Double,
                              heapBeforeMB: Double,
                              heapAfterMB: Double,
                              heapDifferenceMB: Double
                            )

  def usedMemoryMB(): Double = {

    val runtime = Runtime.getRuntime

    (runtime.totalMemory() - runtime.freeMemory()) /
      (1024.0 * 1024.0)
  }

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("CodeGuard - MinHash Benchmark")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    // only submissions of the same group (university, course, assignment) count as similar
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

    val hashingTF = new HashingTF()
      .setInputCol("shingles")
      .setOutputCol("features")
      .setNumFeatures(262144)
      .setBinary(true)

    val featureData = hashingTF.transform(processed)
      .select((Seq("submission_id") ++ groupKeys ++ Seq("features")).map(col): _*)
      .repartition(8)
      .cache()

    println("Total valid submissions: " + featureData.count())

    val exactPairs = spark.read
      .option("header", "true")
      .csv("results/exact_jaccard_pairs.csv")
      .select("submission_1", "submission_2")
      .distinct()
      .cache()

    val exactCount = exactPairs.count()

    println("Exact Jaccard reference pairs: " + exactCount)

    val hashTableValues = Seq(1, 3, 5, 10, 20)

    val results = hashTableValues.map { numTables =>

      println()
      println("========================================")
      println(s"Testing numHashTables = $numTables")
      println("========================================")

      val memoryBefore = usedMemoryMB()

      val startTime = System.nanoTime()

      val minHash = new MinHashLSH()
        .setInputCol("features")
        .setOutputCol("hashes")
        .setNumHashTables(numTables)
        .setSeed(42L)

      val model = minHash.fit(featureData)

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
          col("datasetA.submission_id")
            .alias("submission_1"),

          col("datasetB.submission_id")
            .alias("submission_2")
        )
        .distinct()
        .cache()

      val pairCount = similarPairs.count()

      val endTime = System.nanoTime()

      val memoryAfter = usedMemoryMB()

      val executionTime =
        (endTime - startTime) / 1000000000.0

      val memoryDifference =
        memoryAfter - memoryBefore

      val tp = similarPairs
        .join(
          exactPairs,
          Seq("submission_1", "submission_2"),
          "inner"
        )
        .count()

      val fp = pairCount - tp

      val fn = exactCount - tp

      val precision =
        if (pairCount == 0) 0.0
        else tp.toDouble / pairCount

      val recall =
        if (exactCount == 0) 0.0
        else tp.toDouble / exactCount

      val f1 =
        if (precision + recall == 0) 0.0
        else 2 * precision * recall /
          (precision + recall)

      println("Pairs found: " + pairCount)

      println("True Positives: " + tp)
      println("False Positives: " + fp)
      println("False Negatives: " + fn)

      println(f"Precision: ${precision * 100}%.2f%%")
      println(f"Recall: ${recall * 100}%.2f%%")
      println(f"F1-Score: ${f1 * 100}%.2f%%")

      println(f"Execution time: $executionTime%.3f seconds")

      println(f"Heap before: $memoryBefore%.2f MB")
      println(f"Heap after: $memoryAfter%.2f MB")
      println(f"Heap difference: $memoryDifference%.2f MB")

      similarPairs.unpersist(blocking = true)

      BenchmarkResult(
        numTables,
        pairCount,
        tp,
        fp,
        fn,
        precision,
        recall,
        f1,
        executionTime,
        memoryBefore,
        memoryAfter,
        memoryDifference
      )
    }

    println()
    println("========================================")
    println("FINAL BENCHMARK RESULTS")
    println("========================================")

    val resultsDF = results.toDF()

    resultsDF.show(false)

    val resultsDir = new java.io.File("results")
    resultsDir.mkdirs()

    val writer = new java.io.PrintWriter(
      "results/minhash_benchmark.csv"
    )

    try {

      writer.println(resultsDF.columns.mkString(","))

      resultsDF.collect().foreach { row =>
        writer.println(row.toSeq.mkString(","))
      }

    } finally {

      writer.close()
    }

    println("Benchmark results saved successfully")

    featureData.unpersist()
    exactPairs.unpersist()

    spark.stop()
  }
}