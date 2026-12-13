package codeguard.analytics

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.time.{ZoneId, ZonedDateTime}
import java.time.format.DateTimeFormatter

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, date_format}

// Builds dashboard/index.html from the dashboard_* collections written by AnalyticsJob.
// The page has filters (university -> course -> assignment); every chart, number and table
// is recalculated in the browser for the selected group.
object DashboardJob {
  private val zone = ZoneId.of("Asia/Jerusalem")
  private val dateFormat = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm")

  private def readCollection(spark: SparkSession, collection: String, schema: String): DataFrame =
    spark.read
      .format("mongodb")
      .option("connection.uri", "mongodb://127.0.0.1:27017")
      .option("database", "codeguard")
      .option("collection", collection)
      .schema(schema)
      .load()

  private def escapeHtml(value: String): String =
    value.replace("&", "&amp;")
      .replace("<", "&lt;")
      .replace(">", "&gt;")
      .replace("\"", "&quot;")
      .replace("'", "&#39;")

  // DataFrame -> JavaScript array of objects. "<" is escaped so code text can never close the <script> tag.
  private def jsArray(df: DataFrame): String =
    df.toJSON.collect().mkString("[", ",\n", "]")
      .replace("<", "\\u003c").replace("\u2028", "\\u2028").replace("\u2029", "\\u2029")

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("DashboardJob")
      .master("local[2]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try {
      val groups = readCollection(spark, "dashboard_group_summary",
        "university_id STRING, course_id STRING, assignment_id STRING, submissions BIGINT, " +
          "alerts BIGINT, flagged_students BIGINT, avg_similarity DOUBLE, alerts_per_100 DOUBLE")

      if (groups.isEmpty) throw new IllegalStateException("Run AnalyticsJob before DashboardJob.")

      val alerts = readCollection(spark, "dashboard_alert_details",
        "university_id STRING, course_id STRING, assignment_id STRING, submission_id STRING, " +
          "student_id STRING, submitted_at TIMESTAMP, tokens INT, matched_submission_id STRING, " +
          "matched_student_id STRING, matched_submitted_at TIMESTAMP, matched_tokens INT, " +
          "similarity DOUBLE, code STRING, matched_code STRING")
        .withColumn("submitted_at", date_format(col("submitted_at"), "yyyy-MM-dd HH:mm:ss"))
        .withColumn("matched_submitted_at", date_format(col("matched_submitted_at"), "yyyy-MM-dd HH:mm:ss"))
        .orderBy(col("similarity").desc, col("submission_id"))

      val windows = readCollection(spark, "dashboard_windows_by_course",
        "window_start TIMESTAMP, university_id STRING, course_id STRING, submissions BIGINT")
        .filter(col("window_start").isNotNull)
        .withColumn("window_start", date_format(col("window_start"), "yyyy-MM-dd HH:mm"))
        .orderBy("window_start")

      val generatedAt = ZonedDateTime.now(zone).format(dateFormat)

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
                    |    .filters { display: flex; flex-wrap: wrap; gap: 16px; align-items: end; }
                    |    .filters label { display: flex; flex-direction: column; gap: 6px; font-size: .9rem; color: #465970; }
                    |    select { font: inherit; padding: 8px 10px; border: 1px solid #c8d4e3; border-radius: 8px; background: white; min-width: 170px; }
                    |    .cards, .charts { display: grid; gap: 16px; margin: 24px 0; }
                    |    .cards { grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); }
                    |    .charts { grid-template-columns: repeat(auto-fit, minmax(min(100%, 340px), 1fr)); }
                    |    .panel { min-width: 0; background: white; border: 1px solid #dce4ee; border-radius: 12px; padding: 20px; margin-bottom: 16px; }
                    |    .card strong { display: block; margin-top: 8px; font-size: 2rem; }
                    |    figure { margin: 0; }
                    |    figcaption { margin-top: 12px; }
                    |    .wide { grid-column: 1 / -1; }
                    |    .table-wrap { overflow-x: auto; }
                    |    table { width: 100%; border-collapse: collapse; text-align: left; white-space: nowrap; }
                    |    th, td { padding: 10px; border-bottom: 1px solid #dce4ee; }
                    |    th { background: #edf3fa; }
                    |    tr.pair { cursor: pointer; }
                    |    tr.pair:hover, tr.pair.selected { background: #eaf2fb; }
                    |    .codes { display: grid; grid-template-columns: repeat(auto-fit, minmax(min(100%, 420px), 1fr)); gap: 16px; }
                    |    pre { margin: 0; padding: 14px; background: #0f1b2d; color: #e6edf6; border-radius: 8px; overflow: auto; max-height: 420px; font-size: .85rem; }
                    |    .muted { color: #6b7d93; font-size: .9rem; }
                    |  </style>
                    |</head>
                    |<body>
                    |  <main>
                    |    <h1>CodeGuard - code similarity dashboard</h1>
                    |    <p>Generated at ${escapeHtml(generatedAt)} (Asia/Jerusalem). Pick a university, course and assignment to see only that group.</p>
                    |
                    |    <section class="panel filters" aria-label="Filters">
                    |      <label>University <select id="f-university"></select></label>
                    |      <label>Course <select id="f-course"></select></label>
                    |      <label>Assignment <select id="f-assignment"></select></label>
                    |    </section>
                    |
                    |    <section class="cards" aria-label="Summary">
                    |      <div class="panel card">Submissions<strong id="c-submissions">-</strong></div>
                    |      <div class="panel card">Similarity alerts<strong id="c-alerts">-</strong></div>
                    |      <div class="panel card">Flagged students<strong id="c-students">-</strong></div>
                    |      <div class="panel card">Alerts per 100 submissions<strong id="c-rate">-</strong></div>
                    |    </section>
                    |    <p id="chart-error" hidden>Charts could not load. Check your internet connection and reload the page.</p>
                    |
                    |    <section class="charts" aria-label="Charts">
                    |      <figure class="panel wide">
                    |        <h2>Submissions per five-minute window</h2>
                    |        <canvas id="windows" role="img" aria-label="Submissions per five-minute window"></canvas>
                    |        <figcaption>When were the most submissions recorded? (windows are per university and course)</figcaption>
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
                    |
                    |    <section class="panel">
                    |      <h2>Copying per course and assignment</h2>
                    |      <p class="muted">Which course and assignment has the most copying? Sorted by alerts per 100 submissions.</p>
                    |      <div class="table-wrap">
                    |        <table>
                    |          <thead><tr><th>University</th><th>Course</th><th>Assignment</th><th>Submissions</th><th>Alerts</th><th>Flagged students</th><th>Avg similarity</th><th>Alerts / 100</th></tr></thead>
                    |          <tbody id="t-groups"></tbody>
                    |        </table>
                    |      </div>
                    |    </section>
                    |
                    |    <section class="panel">
                    |      <h2>Top 20 most similar pairs</h2>
                    |      <p class="muted">Click a row to see both codes side by side.</p>
                    |      <div class="table-wrap">
                    |        <table>
                    |          <thead><tr><th>Course</th><th>Assignment</th><th>Submission</th><th>Student</th><th>Matched submission</th><th>Matched student</th><th>Similarity</th></tr></thead>
                    |          <tbody id="t-pairs"></tbody>
                    |        </table>
                    |      </div>
                    |    </section>
                    |
                    |    <section class="panel" id="compare" hidden>
                    |      <h2>Side by side</h2>
                    |      <div class="codes">
                    |        <div><p id="left-title" class="muted"></p><pre id="left-code"></pre></div>
                    |        <div><p id="right-title" class="muted"></p><pre id="right-code"></pre></div>
                    |      </div>
                    |    </section>
                    |  </main>
                    |  <script>
                    |    const GROUPS  = ${jsArray(groups)};
                    |    const ALERTS  = ${jsArray(alerts)};
                    |    const WINDOWS = ${jsArray(windows)};
                    |
                    |    const ALL = "All";
                    |    const fUni = document.getElementById("f-university");
                    |    const fCourse = document.getElementById("f-course");
                    |    const fHw = document.getElementById("f-assignment");
                    |    const charts = {};
                    |
                    |    function uniq(values) { return [...new Set(values)].sort(); }
                    |    function fill(select, values) {
                    |      const old = select.value;
                    |      select.innerHTML = "";
                    |      [ALL, ...values].forEach(v => select.add(new Option(v, v)));
                    |      select.value = values.includes(old) ? old : ALL;
                    |    }
                    |    function match(row, useAssignment) {
                    |      return (fUni.value === ALL || row.university_id === fUni.value) &&
                    |             (fCourse.value === ALL || row.course_id === fCourse.value) &&
                    |             (!useAssignment || fHw.value === ALL || row.assignment_id === fHw.value);
                    |    }
                    |    function refreshFilters() {
                    |      fill(fCourse, uniq(GROUPS.filter(g => fUni.value === ALL || g.university_id === fUni.value).map(g => g.course_id)));
                    |      fill(fHw, uniq(GROUPS.filter(g => match(g, false)).map(g => g.assignment_id)));
                    |    }
                    |    function text(value) {
                    |      const span = document.createElement("span");
                    |      span.textContent = value === undefined || value === null ? "" : String(value);
                    |      return span.innerHTML;
                    |    }
                    |    function drawChart(id, type, labels, values, color) {
                    |      if (typeof Chart === "undefined") return;
                    |      if (charts[id]) charts[id].destroy();
                    |      charts[id] = new Chart(document.getElementById(id), {
                    |        type: type,
                    |        data: { labels: labels, datasets: [{ data: values, backgroundColor: color, borderColor: color, tension: 0 }] },
                    |        options: { responsive: true, plugins: { legend: { display: false } },
                    |                   scales: { y: { beginAtZero: true, ticks: { precision: 0 } } } }
                    |      });
                    |    }
                    |
                    |    function render() {
                    |      const groups = GROUPS.filter(g => match(g, true));
                    |      const alerts = ALERTS.filter(a => match(a, true));
                    |      const windows = WINDOWS.filter(w => match(w, false));
                    |
                    |      const submissions = groups.reduce((s, g) => s + g.submissions, 0);
                    |      const students = new Set(alerts.flatMap(a => [a.student_id, a.matched_student_id]));
                    |      document.getElementById("c-submissions").textContent = submissions;
                    |      document.getElementById("c-alerts").textContent = alerts.length;
                    |      document.getElementById("c-students").textContent = students.size;
                    |      document.getElementById("c-rate").textContent = submissions ? (alerts.length * 100 / submissions).toFixed(1) : "0";
                    |
                    |      const perWindow = {};
                    |      windows.forEach(w => perWindow[w.window_start] = (perWindow[w.window_start] || 0) + w.submissions);
                    |      const windowLabels = Object.keys(perWindow).sort();
                    |      drawChart("windows", "line", windowLabels, windowLabels.map(k => perWindow[k]), "#1764a3");
                    |
                    |      const perStudent = {};
                    |      alerts.forEach(a => [a.student_id, a.matched_student_id].forEach(s => perStudent[s] = (perStudent[s] || 0) + 1));
                    |      const top = Object.entries(perStudent).sort((x, y) => y[1] - x[1] || x[0].localeCompare(y[0])).slice(0, 10);
                    |      drawChart("students", "bar", top.map(t => t[0]), top.map(t => t[1]), "#1764a3");
                    |
                    |      const buckets = [0, 0, 0];
                    |      alerts.forEach(a => { if (a.similarity >= 0.9) buckets[2]++; else if (a.similarity >= 0.8) buckets[1]++; else buckets[0]++; });
                    |      drawChart("distribution", "bar", ["0.7–0.8", "0.8–0.9", "0.9–1.0"], buckets, "#178072");
                    |
                    |      document.getElementById("t-groups").innerHTML = groups.length ? groups.map(g =>
                    |        "<tr><td>" + text(g.university_id) + "</td><td>" + text(g.course_id) + "</td><td>" + text(g.assignment_id) +
                    |        "</td><td>" + g.submissions + "</td><td>" + g.alerts + "</td><td>" + g.flagged_students +
                    |        "</td><td>" + (g.avg_similarity == null ? "-" : g.avg_similarity.toFixed(3)) + "</td><td>" + g.alerts_per_100.toFixed(2) + "</td></tr>"
                    |      ).join("") : '<tr><td colspan="8">No data for this selection.</td></tr>';
                    |
                    |      const pairs = alerts.slice(0, 20);
                    |      document.getElementById("t-pairs").innerHTML = pairs.length ? pairs.map((a, i) =>
                    |        '<tr class="pair" data-i="' + i + '"><td>' + text(a.course_id) + "</td><td>" + text(a.assignment_id) +
                    |        "</td><td>" + text(a.submission_id) + "</td><td>" + text(a.student_id) + "</td><td>" + text(a.matched_submission_id) +
                    |        "</td><td>" + text(a.matched_student_id) + "</td><td>" + (a.similarity * 100).toFixed(2) + "%</td></tr>"
                    |      ).join("") : '<tr><td colspan="7">No similarity pairs for this selection.</td></tr>';
                    |      document.querySelectorAll("tr.pair").forEach(row => row.onclick = () => show(pairs[+row.dataset.i], row));
                    |      document.getElementById("compare").hidden = true;
                    |    }
                    |
                    |    function show(a, row) {
                    |      document.querySelectorAll("tr.pair").forEach(r => r.classList.remove("selected"));
                    |      row.classList.add("selected");
                    |      document.getElementById("left-title").textContent =
                    |        a.submission_id + " - " + a.student_id + " - submitted " + (a.submitted_at || "?");
                    |      document.getElementById("right-title").textContent =
                    |        a.matched_submission_id + " - " + a.matched_student_id + " - submitted " + (a.matched_submitted_at || "?") +
                    |        " (similarity " + (a.similarity * 100).toFixed(2) + "%)";
                    |      document.getElementById("left-code").textContent = a.code || "(code not found)";
                    |      document.getElementById("right-code").textContent = a.matched_code || "(code not found)";
                    |      const panel = document.getElementById("compare");
                    |      panel.hidden = false;
                    |      panel.scrollIntoView({ behavior: "smooth" });
                    |    }
                    |
                    |    if (typeof Chart === "undefined") document.getElementById("chart-error").hidden = false;
                    |    fill(fUni, uniq(GROUPS.map(g => g.university_id)));
                    |    refreshFilters();
                    |    fUni.onchange = () => { refreshFilters(); render(); };
                    |    fCourse.onchange = () => { refreshFilters(); render(); };
                    |    fHw.onchange = render;
                    |    render();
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
