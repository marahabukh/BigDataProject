package codeguard

import org.apache.spark.sql.{DataFrame, SparkSession}

object AnalyticsJob {
  private val mongoUri = "mongodb://127.0.0.1:27017"
  private val database = "codeguard"

  private def saveDashboard(result: DataFrame, collection: String): Unit = {
    result.write
      .format("mongodb")
      .option("connection.uri", mongoUri)
      .option("database", database)
      .option("collection", collection)
      .mode("overwrite")
      .save()
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("AnalyticsJob")
      .master("local[2]")
      .getOrCreate()

    try {
      val alerts = spark.read
        .format("mongodb")
        .option("connection.uri", mongoUri)
        .option("database", database)
        .option("collection", "alerts")
        .load()

      val submissions = spark.read
        .format("mongodb")
        .option("connection.uri", mongoUri)
        .option("database", database)
        .option("collection", "submissions")
        .schema("submission_id STRING")
        .load()

      val windowStats = spark.read
        .format("mongodb")
        .option("connection.uri", mongoUri)
        .option("database", database)
        .option("collection", "window_stats")
        .schema("window_start TIMESTAMP, window_end TIMESTAMP, submissions BIGINT")
        .load()

      alerts.createOrReplaceTempView("alerts")
      submissions.createOrReplaceTempView("submissions")
      windowStats.createOrReplaceTempView("window_stats")

      val totals = spark.sql("""
        WITH flagged_students AS (
          SELECT student_id FROM alerts
          UNION ALL
          SELECT matched_student_id AS student_id FROM alerts
        )
        SELECT
          (SELECT COUNT(DISTINCT submission_id) FROM submissions) AS total_submissions,
          (SELECT COUNT(*) FROM alerts) AS total_alerts,
          COUNT(DISTINCT student_id) AS distinct_flagged_students
        FROM flagged_students
      """)

      totals.show()
      saveDashboard(totals, "dashboard_totals")

      val topStudents = spark.sql("""
        SELECT student_id, COUNT(*) AS alert_count
        FROM (
          SELECT student_id FROM alerts
          UNION ALL
          SELECT matched_student_id AS student_id FROM alerts
        ) AS alert_students
        WHERE student_id IS NOT NULL
        GROUP BY student_id
        ORDER BY alert_count DESC, student_id ASC
        LIMIT 10
      """)

      topStudents.show()
      saveDashboard(topStudents, "dashboard_top_students")

      val topPairs = spark.sql("""
        SELECT submission_id, student_id,
               matched_submission_id, matched_student_id,
               similarity
        FROM alerts
        WHERE similarity IS NOT NULL
        ORDER BY similarity DESC, submission_id ASC, matched_submission_id ASC
        LIMIT 20
      """)

      topPairs.show()
      saveDashboard(topPairs, "dashboard_top_pairs")

      val similarityDistribution = spark.sql("""
        SELECT
          COUNT_IF(similarity >= 0.7 AND similarity < 0.8) AS bucket_07_08,
          COUNT_IF(similarity >= 0.8 AND similarity < 0.9) AS bucket_08_09,
          COUNT_IF(similarity >= 0.9 AND similarity <= 1.0) AS bucket_09_10
        FROM alerts
      """)

      similarityDistribution.show()
      saveDashboard(similarityDistribution, "dashboard_similarity_distribution")

      val submissionsOverTime = spark.sql("""
        SELECT window_start, window_end, submissions
        FROM window_stats
        ORDER BY window_start ASC, window_end ASC
      """)

      submissionsOverTime.show()
      saveDashboard(submissionsOverTime, "dashboard_submissions_over_time")
    } finally {
      spark.stop()
    }
  }
}