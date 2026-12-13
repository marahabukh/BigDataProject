package codeguard.minhash

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object Evaluation {

  def evaluate(
                predictions: DataFrame,
                reference: DataFrame,
                title: String
              ): Unit = {

    val keys = Seq("submission_1", "submission_2")

    val predictedPairs = predictions
      .select("submission_1", "submission_2")
      .distinct()

    val referencePairs = reference
      .select("submission_1", "submission_2")
      .distinct()

    val tp = predictedPairs
      .join(referencePairs, keys, "inner")
      .count()

    val fp = predictedPairs
      .join(referencePairs, keys, "left_anti")
      .count()

    val fn = referencePairs
      .join(predictedPairs, keys, "left_anti")
      .count()

    val precision =
      if (tp + fp == 0) 0.0
      else tp.toDouble / (tp + fp)

    val recall =
      if (tp + fn == 0) 0.0
      else tp.toDouble / (tp + fn)

    val f1 =
      if (precision + recall == 0) 0.0
      else 2 * precision * recall / (precision + recall)

    println()
    println("========================================")
    println(title)
    println("========================================")

    println("True Positives: " + tp)
    println("False Positives: " + fp)
    println("False Negatives: " + fn)

    println(f"Precision: ${precision * 100}%.2f%%")
    println(f"Recall: ${recall * 100}%.2f%%")
    println(f"F1-Score: ${f1 * 100}%.2f%%")
  }

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("CodeGuard - Evaluation")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val minHashPairs = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("results/minhash_pairs.csv")
      .cache()

    val exactPairs = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("results/exact_jaccard_pairs.csv")
      .cache()

    val groundTruth = spark.read
      .option("header", "true")
      .csv("../producer/data/ground_truth.csv")
      .select(
        least(
          col("submission_id"),
          col("original_submission_id")
        ).alias("submission_1"),

        greatest(
          col("submission_id"),
          col("original_submission_id")
        ).alias("submission_2")
      )
      .distinct()
      .cache()

    println("MinHash pairs: " + minHashPairs.count())

    println("Exact Jaccard pairs: " + exactPairs.count())

    println("Ground truth pairs: " + groundTruth.count())

    evaluate(
      minHashPairs,
      exactPairs,
      "MinHash vs Exact Jaccard"
    )

    evaluate(
      minHashPairs,
      groundTruth,
      "MinHash vs Ground Truth"
    )

    evaluate(
      exactPairs,
      groundTruth,
      "Exact Jaccard vs Ground Truth"
    )

    val comparison = minHashPairs.alias("m")
      .join(
        exactPairs.alias("e"),
        Seq("submission_1", "submission_2"),
        "inner"
      )
      .select(
        col("submission_1"),
        col("submission_2"),
        col("m.similarity").alias("minhash_similarity"),
        col("e.similarity").alias("exact_similarity")
      )
      .withColumn(
        "absolute_error",
        abs(
          col("minhash_similarity") -
            col("exact_similarity")
        )
      )

    println()
    println("========================================")
    println("Similarity Error Analysis")
    println("========================================")

    comparison.agg(
      count("*").alias("matched_pairs"),

      avg("absolute_error")
        .alias("mean_absolute_error"),

      max("absolute_error")
        .alias("max_absolute_error"),

      sqrt(
        avg(pow(col("absolute_error"), 2))
      ).alias("rmse")

    ).show(false)

    minHashPairs.unpersist()
    exactPairs.unpersist()
    groundTruth.unpersist()

    spark.stop()
  }
}