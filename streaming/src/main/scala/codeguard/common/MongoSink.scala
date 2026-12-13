package codeguard.common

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

  // Same as write, but a row whose key already exists replaces the old row
  // instead of adding a copy. Used for window stats that get updated again and again.
  // keyFields: one field or several separated by commas, e.g. "window_start,university_id,course_id"
  def upsert(batch: DataFrame, collection: String, keyFields: String): Unit = {
    batch.write
      .format("mongodb")
      .option("connection.uri", "mongodb://127.0.0.1:27017")
      .option("database", "codeguard")
      .option("collection", collection)
      .option("operationType", "replace")
      .option("idFieldList", keyFields)
      .option("upsertDocument", "true")
      .mode("append")
      .save()
  }
}