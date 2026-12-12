package codeguard

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.sql.Timestamp
import java.time.{ZoneId, ZonedDateTime}
import java.time.format.DateTimeFormatter

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.col

object DashboardJob {
  private val zone = ZoneId.of("Asia/Jerusalem")
  private val dateFormat = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm")

  private def readCollection(
                              spark: SparkSession,
                              collection: String,
                              schema: String
                            ): DataFrame = {
    spark.read
      .format("mongodb")
      .option("connection.uri", "mongodb://127.0.0.1:27017")
      .option("database", "codeguard")
      .option("collection", collection)
      .schema(schema)
      .load()
  }

  private def escapeHtml(value: String): String =
    value.replace("&", "&amp;")
      .replace("<", "&lt;")
      .replace(">", "&gt;")
      .replace("\"", "&quot;")
      .replace("'", "&#39;")

  private def jsString(value: String): String = {
    val escaped = value.flatMap {
      case '"'  => "\\\""
      case '\\' => "\\\\"
      case c if c < ' ' || c == '<' || c == '>' ||
        c == '&' || c == 0x2028.toChar || c == 0x2029.toChar =>
        "\\" + f"u${c.toInt}%04x"
      case c => c.toString
    }
    "\"" + escaped + "\""
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("DashboardJob")
      .master("local[2]")
      .getOrCreate()

    try {
      val totals = readCollection(
        spark,
        "dashboard_totals",
        "total_submissions BIGINT, total_alerts BIGINT, distinct_flagged_students BIGINT"
      ).collect().headOption.getOrElse {
        throw new IllegalStateException("Run AnalyticsJob before DashboardJob.")
      }

      val students = readCollection(
        spark,
        "dashboard_top_students",
        "student_id STRING, alert_count BIGINT"
      ).orderBy(col("alert_count").desc, col("student_id").asc)
        .limit(10)
        .collect()

      val pairs = readCollection(
        spark,
        "dashboard_top_pairs",
        "submission_id STRING, student_id STRING, matched_submission_id STRING, " +
          "matched_student_id STRING, similarity DOUBLE"
      ).orderBy(col("similarity").desc, col("submission_id"), col("matched_submission_id"))
        .limit(20)
        .collect()

      val distribution = readCollection(
        spark,
        "dashboard_similarity_distribution",
        "bucket_07_08 BIGINT, bucket_08_09 BIGINT, bucket_09_10 BIGINT"
      ).collect().headOption.getOrElse {
        throw new IllegalStateException("Similarity totals are missing. Run AnalyticsJob first.")
      }

      val windows = readCollection(
        spark,
        "dashboard_submissions_over_time",
        "window_start TIMESTAMP, window_end TIMESTAMP, submissions BIGINT"
      ).filter(col("window_start").isNotNull)
        .orderBy(col("window_start").asc)
        .collect()

      val totalSubmissions = totals.getAs[Long]("total_submissions")
      val totalAlerts = totals.getAs[Long]("total_alerts")
      val flaggedStudents = totals.getAs[Long]("distinct_flagged_students")
      val generatedAt = ZonedDateTime.now(zone).format(dateFormat)
      val windowLabels = windows.map { row =>
        jsString(row.getAs[Timestamp]("window_start").toInstant.atZone(zone).format(dateFormat))
      }.mkString("[", ",", "]")
      val windowCounts = windows.map(_.getAs[Long]("submissions")).mkString("[", ",", "]")
      val studentLabels = students.map(row => jsString(row.getAs[String]("student_id")))
        .mkString("[", ",", "]")
      val studentCounts = students.map(_.getAs[Long]("alert_count")).mkString("[", ",", "]")
      val bucketCounts = Seq("bucket_07_08", "bucket_08_09", "bucket_09_10")
        .map(name => distribution.getAs[Long](name))
        .mkString("[", ",", "]")

      val pairRows = if (pairs.isEmpty) {
        """<tr><td colspan="5">No similarity pairs available yet.</td></tr>"""
      } else {
        val columns = Seq("submission_id", "student_id", "matched_submission_id", "matched_student_id")
        pairs.map { row =>
          val cells = columns.map { name =>
            val value = Option(row.getAs[String](name)).getOrElse("")
            s"<td>${escapeHtml(value)}</td>"
          }.mkString
          val scorePercent = row.getAs[Double]("similarity") * 100
          val score = String.format(java.util.Locale.ROOT, "%.2f%%", Double.box(scorePercent))
          s"<tr>$cells<td>$score</td></tr>"
        }.mkString("\n")
      }

      val windowChart = if (windows.isEmpty) {
        "<p>No five-minute windows are available yet.</p>"
      } else {
        """<canvas id="windows" role="img" aria-label="Submissions per five-minute window"></canvas>"""
      }

      val html = s"""<!doctype html>
                    |<html lang="en">
                    |<head>
                    |  <meta charset="utf-8">
                    |  <meta name="viewport" content="width=device-width, initial-scale=1">
                    |  <title>CodeGuard - code similarity dashboard</title>
                    |  <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
                    |  <style>
                    |    * { box-sizing: border-box; }
                    |    body { margin: 0; font: 16px system-ui, sans-serif; background: #f3f6fa; color: #15243b; }
                    |    main { max-width: 1100px; margin: auto; padding: 32px 20px; }
                    |    h1 { margin: 0 0 8px; }
                    |    h2 { margin: 0 0 16px; font-size: 1.2rem; }
                    |    p, figcaption { color: #465970; }
                    |    .cards, .charts { display: grid; gap: 16px; margin: 24px 0; }
                    |    .cards { grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); }
                    |    .charts { grid-template-columns: repeat(auto-fit, minmax(min(100%, 340px), 1fr)); }
                    |    .panel { min-width: 0; background: white; border: 1px solid #dce4ee; border-radius: 12px; padding: 20px; }
                    |    .card strong { display: block; margin-top: 8px; font-size: 2rem; }
                    |    figure { margin: 0; }
                    |    figcaption { margin-top: 12px; }
                    |    .wide { grid-column: 1 / -1; }
                    |    .table-wrap { overflow-x: auto; }
                    |    table { width: 100%; border-collapse: collapse; text-align: left; white-space: nowrap; }
                    |    th, td { padding: 10px; border-bottom: 1px solid #dce4ee; }
                    |    th { background: #edf3fa; }
                    |  </style>
                    |</head>
                    |<body>
                    |  <main>
                    |    <h1>CodeGuard - code similarity dashboard</h1>
                    |    <p>Generated at ${escapeHtml(generatedAt)} (Asia/Jerusalem)</p>
                    |    <section class="cards" aria-label="Summary">
                    |      <div class="panel card">Total submissions<strong>$totalSubmissions</strong></div>
                    |      <div class="panel card">Total alerts<strong>$totalAlerts</strong></div>
                    |      <div class="panel card">Distinct flagged students<strong>$flaggedStudents</strong></div>
                    |    </section>
                    |    <p id="chart-error" hidden>Charts could not load. Check your internet connection and reload the page.</p>
                    |    <section class="charts" aria-label="Charts">
                    |      <figure class="panel wide">
                    |        <h2>Submissions per five-minute window</h2>
                    |        $windowChart
                    |        <figcaption>When were the most submissions recorded?</figcaption>
                    |      </figure>
                    |      <figure class="panel">
                    |        <h2>Top 10 students by alert count</h2>
                    |        <canvas id="students" role="img" aria-label="Top students by alert count"></canvas>
                    |        <figcaption>Which students appear in the most similarity alerts?</figcaption>
                    |      </figure>
                    |      <figure class="panel">
                    |        <h2>Similarity score distribution</h2>
                    |        <canvas id="distribution" role="img" aria-label="Similarity score distribution"></canvas>
                    |        <figcaption>How many alerts fall into each similarity range?</figcaption>
                    |      </figure>
                    |    </section>
                    |    <section class="panel">
                    |      <h2>Top 20 most similar pairs</h2>
                    |      <div class="table-wrap">
                    |        <table>
                    |          <thead>
                    |            <tr><th>Submission</th><th>Student</th><th>Matched submission</th><th>Matched student</th><th>Similarity</th></tr>
                    |          </thead>
                    |          <tbody>$pairRows</tbody>
                    |        </table>
                    |      </div>
                    |    </section>
                    |  </main>
                    |  <script>
                    |    function drawChart(id, type, labels, values, color) {
                    |      const canvas = document.getElementById(id);
                    |      if (!canvas) return;
                    |      new Chart(canvas, {
                    |        type: type,
                    |        data: {
                    |          labels: labels,
                    |          datasets: [{ data: values, backgroundColor: color, borderColor: color, tension: 0 }]
                    |        },
                    |        options: {
                    |          responsive: true,
                    |          plugins: { legend: { display: false } },
                    |          scales: { y: { beginAtZero: true, ticks: { precision: 0 } } }
                    |        }
                    |      });
                    |    }
                    |
                    |    if (typeof Chart === "undefined") {
                    |      document.getElementById("chart-error").hidden = false;
                    |    } else {
                    |      drawChart("windows", "line", $windowLabels, $windowCounts, "#1764a3");
                    |      drawChart("students", "bar", $studentLabels, $studentCounts, "#1764a3");
                    |      drawChart("distribution", "bar", ["0.7–0.8", "0.8–0.9", "0.9–1.0"], $bucketCounts, "#178072");
                    |    }
                    |  </script>
                    |</body>
                    |</html>
                    |""".stripMargin

      val output = Paths.get("dashboard", "index.html").toAbsolutePath.normalize()
      Files.createDirectories(output.getParent)
      Files.writeString(output, html, StandardCharsets.UTF_8)
      println(s"Dashboard written to $output")
    } finally {
      spark.stop()
    }
  }
}