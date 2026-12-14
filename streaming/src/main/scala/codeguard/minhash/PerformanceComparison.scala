package codeguard.minhash

import codeguard.common.{Preprocessing, KafkaReaderJob}

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.ml.feature.{HashingTF, MinHashLSH}

import java.lang.management.ManagementFactory
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}

object PerformanceComparison {

  case class PerformanceResult(
                                algorithm: String,
                                pairsFound: Long,
                                executionTimeSeconds: Double,
                                heapBeforeMB: Double,
                                heapAfterMB: Double,
                                peakHeapMB: Double
                              )

  // only submissions of the same group (university, course, assignment) are compared
  val groupKeys: Seq[String] = KafkaReaderJob.GroupColumns

  def usedMemoryBytes(): Long = {
    ManagementFactory
      .getMemoryMXBean
      .getHeapMemoryUsage
      .getUsed
  }

  def toMB(bytes: Long): Double = {
    bytes / (1024.0 * 1024.0)
  }

  def measure(
               algorithm: String
             )(operation: => Long): PerformanceResult = {

    System.gc()
    Thread.sleep(1000)

    val memoryBefore = usedMemoryBytes()

    val peakMemory = new AtomicLong(memoryBefore)

    val running = new AtomicBoolean(true)

    val monitor = new Thread(new Runnable {

      override def run(): Unit = {

        while (running.get()) {

          val current = usedMemoryBytes()

          peakMemory.updateAndGet(
            previous => math.max(previous, current)
          )

          Thread.sleep(50)
        }
      }
    })

    monitor.setDaemon(true)
    monitor.start()

    val startTime = System.nanoTime()

    val (pairCount, endTime, memoryAfter) = try {

      val count = operation

      val end = System.nanoTime()

      val memory = usedMemoryBytes()

      peakMemory.updateAndGet(
        previous => math.max(previous, memory)
      )

      (count, end, memory)

    } finally {

      running.set(false)
      monitor.join()
    }

    val executionTime =
      (endTime - startTime) / 1000000000.0

    PerformanceResult(
      algorithm,
      pairCount,
      executionTime,
      toMB(memoryBefore),
      toMB(memoryAfter),
      toMB(peakMemory.get())
    )
  }

  def runMinHash(featureData: DataFrame): Long = {

    val minHash = new MinHashLSH()
      .setInputCol("features")
      .setOutputCol("hashes")
      .setNumHashTables(5)
      .setSeed(42L)

    val model = minHash.fit(featureData)

    val pairs = model.approxSimilarityJoin(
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

    pairs.count()
  }

  def runExactJaccard(processed: DataFrame): Long = {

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
        col("intersection").cast("double") /
          col("union")
      )
      .filter(col("similarity") > 0.7)
      .select(
        "submission_1",
        "submission_2"
      )

    pairs.count()
  }

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("CodeGuard - Performance Comparison")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.sql.autoBroadcastJoinThreshold", "-1")
      .config("spark.sql.adaptive.enabled", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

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

    println("Total valid submissions: " + total)

    println("Partitions: " +
      processed.rdd.getNumPartitions)

    val comparisons = processed.groupBy(groupKeys.map(col): _*).count()
      .collect().map(_.getLong(groupKeys.length)).map(n => n * (n - 1) / 2).sum

    println("Total possible comparisons (inside groups): " + comparisons)

    val hashingTF = new HashingTF()
      .setInputCol("shingles")
      .setOutputCol("features")
      .setNumFeatures(262144)
      .setBinary(true)

    val featureData = hashingTF.transform(processed)
      .select((Seq("submission_id") ++ groupKeys ++ Seq("features")).map(col): _*)
      .cache()

    featureData.count()

    processed.unpersist(blocking = true)

    println()
    println("========================================")
    println("Running MinHash LSH")
    println("========================================")

    val minHashResult = measure("MinHash LSH") {

      runMinHash(featureData)
    }

    println("Pairs found: " + minHashResult.pairsFound)

    println(
      f"Execution time: ${minHashResult.executionTimeSeconds}%.3f seconds"
    )

    println(
      f"Peak heap: ${minHashResult.peakHeapMB}%.2f MB"
    )

    featureData.unpersist(blocking = true)

    processed.cache()
    processed.count()

    println()
    println("========================================")
    println("Running Exact Jaccard")
    println("========================================")

    val exactResult = measure("Exact Jaccard") {

      runExactJaccard(processed)
    }

    println("Pairs found: " + exactResult.pairsFound)

    println(
      f"Execution time: ${exactResult.executionTimeSeconds}%.3f seconds"
    )

    println(
      f"Peak heap: ${exactResult.peakHeapMB}%.2f MB"
    )

    val speedup =
      exactResult.executionTimeSeconds /
        minHashResult.executionTimeSeconds

    val timeReduction =
      (1.0 -
        minHashResult.executionTimeSeconds /
          exactResult.executionTimeSeconds) * 100

    println()
    println("========================================")
    println("FINAL PERFORMANCE COMPARISON")
    println("========================================")

    val results = Seq(
      minHashResult,
      exactResult
    ).toDF()

    results.show(false)

    println(f"Speedup: $speedup%.2fx")

    println(f"Time reduction: $timeReduction%.2f%%")

    val resultsDir = new java.io.File("results")
    resultsDir.mkdirs()

    val writer = new java.io.PrintWriter(
      "results/performance_comparison.csv"
    )

    try {

      writer.println(results.columns.mkString(","))

      results.collect().foreach { row =>
        writer.println(row.toSeq.mkString(","))
      }

    } finally {

      writer.close()
    }

    println("Performance comparison saved successfully")

    processed.unpersist()

    spark.stop()
  }
}