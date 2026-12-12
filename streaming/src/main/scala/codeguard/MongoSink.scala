package codeguard

import org.apache.spark.sql.DataFrame

object MongoSink {

  def write(batch: DataFrame, collection: String): Unit = {
    batch.write
      .format("mongodb")
      .option("connection.uri", "mongodb://127.0.0.1:27017")
      .option("database", "codeguard")
      .option("collection", collection)
      .mode("append")
      .save()
  }
}