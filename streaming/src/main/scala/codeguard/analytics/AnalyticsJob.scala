package codeguard.analytics

import codeguard.common.{KafkaReaderJob}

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
        .schema("submission_id STRING, student_id STRING, university_id STRING, course_id STRING, " +
          "assignment_id STRING, matched_submission_id STRING, matched_student_id STRING, " +
          "similarity DOUBLE, detected_at TIMESTAMP")
        .load()
        .transform(KafkaReaderJob.fillGroups)

      val submissions = spark.read
        .format("mongodb")
        .option("connection.uri", mongoUri)
        .option("database", database)
        .option("collection", "submissions")
        .schema("submission_id STRING, student_id STRING, university_id STRING, course_id STRING, " +
          "assignment_id STRING, event_time TIMESTAMP, code STRING, num_tokens INT")
        .load()
        .transform(KafkaReaderJob.fillGroups)

      val windowStats = spark.read
        .format("mongodb")
        .option("connection.uri", mongoUri)
        .option("database", database)
        .option("collection", "window_stats")
        .schema("window_start TIMESTAMP, window_end TIMESTAMP, university_id STRING, course_id STRING, " +
          "submissions BIGINT")
        .load()
        .withColumn("university_id", org.apache.spark.sql.functions.coalesce(
          org.apache.spark.sql.functions.col("university_id"), org.apache.spark.sql.functions.lit("unknown")))
        .withColumn("course_id", org.apache.spark.sql.functions.coalesce(
          org.apache.spark.sql.functions.col("course_id"), org.apache.spark.sql.functions.lit("unknown")))

      alerts.createOrReplaceTempView("alerts")
      submissions.createOrReplaceTempView("submissions")
      windowStats.createOrReplaceTempView("window_stats")

      // one row per submission (a message can reach Kafka twice if the producer is re-run)
      spark.sql("""
        SELECT * FROM (
          SELECT *, ROW_NUMBER() OVER (PARTITION BY submission_id ORDER BY event_time) AS rn
          FROM submissions
        ) WHERE rn = 1
      """).drop("rn").createOrReplaceTempView("unique_submissions")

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

      // window_stats has one row per (window, university, course), so we add them up per window
      val submissionsOverTime = spark.sql("""
        SELECT window_start, window_end, SUM(submissions) AS submissions
        FROM window_stats
        GROUP BY window_start, window_end
        ORDER BY window_start ASC, window_end ASC
      """)

      submissionsOverTime.show()
      saveDashboard(submissionsOverTime, "dashboard_submissions_over_time")

      // ---- per university / course / assignment (used by the dashboard filters) ----

      // 6. For every university + course + assignment: submissions, alerts, flagged students,
      //    and alerts per 100 submissions (which course/assignment has the most copying?)
      val groupSummary = spark.sql("""
        WITH subs AS (
          SELECT university_id, course_id, assignment_id, COUNT(*) AS submissions
          FROM unique_submissions
          GROUP BY university_id, course_id, assignment_id
        ),
        alert_counts AS (
          SELECT university_id, course_id, assignment_id,
                 COUNT(*) AS alerts, ROUND(AVG(similarity), 3) AS avg_similarity
          FROM alerts
          GROUP BY university_id, course_id, assignment_id
        ),
        flagged AS (
          SELECT university_id, course_id, assignment_id, COUNT(DISTINCT student) AS flagged_students
          FROM (
            SELECT university_id, course_id, assignment_id, student_id AS student FROM alerts
            UNION ALL
            SELECT university_id, course_id, assignment_id, matched_student_id AS student FROM alerts
          ) AS s
          GROUP BY university_id, course_id, assignment_id
        )
        SELECT s.university_id, s.course_id, s.assignment_id, s.submissions,
               COALESCE(a.alerts, 0) AS alerts,
               COALESCE(f.flagged_students, 0) AS flagged_students,
               a.avg_similarity,
               ROUND(COALESCE(a.alerts, 0) * 100.0 / s.submissions, 2) AS alerts_per_100
        FROM subs s
        LEFT JOIN alert_counts a USING (university_id, course_id, assignment_id)
        LEFT JOIN flagged f USING (university_id, course_id, assignment_id)
        ORDER BY alerts_per_100 DESC, university_id, course_id, assignment_id
      """)

      groupSummary.show(30, truncate = false)
      saveDashboard(groupSummary, "dashboard_group_summary")

      // 7. Every alert joined with BOTH submissions, so the teacher can see the two codes
      //    side by side, when each one was submitted, and how long each one is
      val alertDetails = spark.sql("""
        SELECT a.university_id, a.course_id, a.assignment_id,
               a.submission_id, a.student_id, s1.event_time AS submitted_at, s1.num_tokens AS tokens,
               a.matched_submission_id, a.matched_student_id,
               s2.event_time AS matched_submitted_at, s2.num_tokens AS matched_tokens,
               a.similarity, s1.code AS code, s2.code AS matched_code
        FROM alerts a
        LEFT JOIN unique_submissions s1 ON a.submission_id = s1.submission_id
        LEFT JOIN unique_submissions s2 ON a.matched_submission_id = s2.submission_id
        ORDER BY a.similarity DESC, a.submission_id
      """)

      alertDetails.drop("code", "matched_code").show(10, truncate = false)
      saveDashboard(alertDetails, "dashboard_alert_details")

      // 8. Submissions per 5-minute window for each university + course
      val windowsByCourse = spark.sql("""
        SELECT window_start, window_end, university_id, course_id, submissions
        FROM window_stats
        ORDER BY window_start, university_id, course_id
      """)

      saveDashboard(windowsByCourse, "dashboard_windows_by_course")
    } finally {
      spark.stop()
    }
  }
}