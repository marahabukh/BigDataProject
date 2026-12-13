package codeguard.minhash

import codeguard.common.{Preprocessing}

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.ml.feature.{
  HashingTF,
  MinHashLSH,
  MinHashLSHModel
}

object SaveMinHashModel {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("CodeGuard - Save MinHash Model")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val submissions = spark.read
      .json("../producer/data/submissions.jsonl")
      .select("submission_id", "code")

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
      .select("submission_id", "features")
      .cache()

    println("Total valid submissions: " + featureData.count())

    val minHash = new MinHashLSH()
      .setInputCol("features")
      .setOutputCol("hashes")
      .setNumHashTables(5)
      .setSeed(42L)

    val model = minHash.fit(featureData)

    println("MinHash model created successfully")

    val hashingPath = "models/hashing_tf"
    val modelPath = "models/minhash_lsh"

    hashingTF.write
      .overwrite()
      .save(hashingPath)

    println("HashingTF saved successfully")

    model.write
      .overwrite()
      .save(modelPath)

    println("MinHash LSH model saved successfully")

    println()
    println("========================================")
    println("TESTING SAVED MODELS")
    println("========================================")

    val loadedHashingTF = HashingTF.load(hashingPath)

    val loadedModel = MinHashLSHModel.load(modelPath)

    println("HashingTF loaded successfully")
    println("MinHash model loaded successfully")

    println("Number of features: " +
      loadedHashingTF.getNumFeatures)

    println("Binary features: " +
      loadedHashingTF.getBinary)

    println("Number of hash tables: " +
      loadedModel.getNumHashTables)

    val testFeatures = loadedHashingTF
      .transform(processed.limit(5))

    val testResults = loadedModel
      .transform(testFeatures)

    testResults
      .select("submission_id", "hashes")
      .show(false)

    println()
    println("========================================")
    println("MODEL VERIFICATION COMPLETED")
    println("========================================")

    println("HashingTF path: " + hashingPath)
    println("MinHash model path: " + modelPath)

    featureData.unpersist()

    spark.stop()
  }
}