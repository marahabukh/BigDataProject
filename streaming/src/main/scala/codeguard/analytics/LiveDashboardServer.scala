package codeguard.analytics

import com.mongodb.client.{MongoClients, MongoDatabase}
import com.mongodb.client.model.{Filters, Projections}
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.bson.Document
import org.bson.json.{JsonMode, JsonWriterSettings}

import java.net.{InetSocketAddress, URLDecoder}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import scala.jdk.CollectionConverters._

object LiveDashboardServer {
  private val mongoUri = "mongodb://127.0.0.1:27017"

  private val jsonSettings = JsonWriterSettings.builder().outputMode(JsonMode.RELAXED).build()

  private def text(d: Document, field: String): String =
    Option(d.get(field)).map(_.toString).orNull

  private def group(d: Document, field: String): String =
    Option(d.get(field)).map(_.toString).filter(_.nonEmpty).getOrElse("unknown")

  private def time(d: Document, field: String): String =
    Option(d.get(field)).map {
      case date: java.util.Date => date.toInstant.toString
      case other => other.toString
    }.orNull

  private def number(d: Document, field: String): Long =
    Option(d.get(field)).collect { case n: Number => n.longValue }.getOrElse(0L)

  private def similarity(d: Document): Double =
    Option(d.get("similarity")).collect { case n: Number => n.doubleValue }.getOrElse(0.0)

  private def all(db: MongoDatabase, collection: String, fields: String*): Seq[Document] =
    db.getCollection(collection).find()
      .projection(Projections.include(fields: _*))
      .into(new java.util.ArrayList[Document]()).asScala.toSeq

  private def groupDoc(key: (String, String, String)): Document =
    new Document("university_id", key._1).append("course_id", key._2).append("assignment_id", key._3)

  private def keyOf(d: Document): (String, String, String) =
    (group(d, "university_id"), group(d, "course_id"), group(d, "assignment_id"))

  private def summary(db: MongoDatabase, university: String, course: String, assignment: String,
                      minSimilarity: Double, maxSimilarity: Double, top: Int): Document = {
    def chosen(u: String, c: String, a: String): Boolean =
      (university.isEmpty || u == university) &&
        (course.isEmpty || c == course) &&
        (assignment.isEmpty || a == assignment)

    val groupFields = Seq("university_id", "course_id", "assignment_id")

    val submissions = all(db, "submissions", "submission_id" +: "event_time" +: groupFields: _*)
      .filter(d => text(d, "submission_id") != null)
      .groupBy(text(_, "submission_id")).values.map(_.head).toSeq

    val allAlerts = all(db, "alerts",
      Seq("submission_id", "student_id", "matched_submission_id", "matched_student_id", "similarity", "detected_at") ++ groupFields: _*)

    val groupsAll = (submissions.map(keyOf) ++ allAlerts.map(keyOf)).distinct.sorted
    val subs = submissions.filter(d => { val k = keyOf(d); chosen(k._1, k._2, k._3) })
    val alertsInGroup = allAlerts.filter(d => { val k = keyOf(d); chosen(k._1, k._2, k._3) })
    val alerts = alertsInGroup.filter { d =>
      val s = similarity(d)
      s >= minSimilarity && (s < maxSimilarity || maxSimilarity >= 1.0)
    }

    val flagged = alerts.flatMap(d => Seq(text(d, "student_id"), text(d, "matched_student_id")))
      .filter(_ != null)

    val subsPerGroup = subs.groupBy(keyOf).map { case (k, v) => k -> v.size }
    val alertsPerGroup = alerts.groupBy(keyOf)

    val groupRows = (subsPerGroup.keySet ++ alertsPerGroup.keySet).toList.sorted.map { k =>
      val n = subsPerGroup.getOrElse(k, 0)
      val a = alertsPerGroup.getOrElse(k, Seq.empty)
      val students = a.flatMap(d => Seq(text(d, "student_id"), text(d, "matched_student_id"))).filter(_ != null).toSet
      val average: java.lang.Double =
        if (a.isEmpty) null else java.lang.Double.valueOf(math.round(a.map(similarity).sum / a.size * 1000) / 1000.0)
      groupDoc(k)
        .append("submissions", n)
        .append("alerts", a.size)
        .append("flagged_students", students.size)
        .append("avg_similarity", average)
        .append("alerts_per_100", if (n == 0) 0.0 else math.round(a.size * 10000.0 / n) / 100.0)
    }.sortBy(d => -d.getDouble("alerts_per_100").doubleValue)

    val perWindow = all(db, "window_stats", "window_start", "university_id", "course_id", "submissions")
      .filter(d => chosen(group(d, "university_id"), group(d, "course_id"), ""))
      .groupBy(d => time(d, "window_start")).toList.filter(_._1 != null).sortBy(_._1)
      .map { case (start, docs) =>
        new Document("window_start", start).append("submissions", docs.map(number(_, "submissions")).sum)
      }

    def instant(d: Document, field: String): java.time.Instant =
      Option(d.get(field)).collect { case date: java.util.Date => date.toInstant }.orNull
    def minuteOf(i: java.time.Instant): String =
      java.time.Instant.ofEpochSecond(i.getEpochSecond / 300 * 300).toString
    def oneDecimal(x: Double): java.lang.Double = java.lang.Double.valueOf(math.round(x * 10) / 10.0)

    val sentAt = submissions.flatMap(d => Option(instant(d, "event_time")).map(text(d, "submission_id") -> _)).toMap
    val submissionsPerMinute = subs.flatMap(d => Option(instant(d, "event_time")))
      .groupBy(minuteOf).map { case (m, v) => m -> v.size }
    val delaysPerMinute = alerts.flatMap { d =>
      val detected = instant(d, "detected_at")
      sentAt.get(text(d, "submission_id")).filter(_ => detected != null)
        .map(sent => minuteOf(detected) -> (detected.toEpochMilli - sent.toEpochMilli) / 1000.0)
    }.groupBy(_._1).map { case (m, v) => m -> v.map(_._2) }

    val perMinute = (submissionsPerMinute.keySet ++ delaysPerMinute.keySet).toList.sorted.map { m =>
      val delays = delaysPerMinute.getOrElse(m, Seq.empty)
      new Document("window_start", m)
        .append("submissions", submissionsPerMinute.getOrElse(m, 0))
        .append("alerts", delays.size)
        .append("avg_delay_s", if (delays.isEmpty) null else oneDecimal(delays.sum / delays.size))
        .append("max_delay_s", if (delays.isEmpty) null else oneDecimal(delays.max))
    }

    val allDelays = delaysPerMinute.values.flatten.toSeq
    val sentTimes = subs.flatMap(d => Option(instant(d, "event_time"))).map(_.toEpochMilli)
    val spanSeconds = if (sentTimes.size < 2) 0.0 else (sentTimes.max - sentTimes.min) / 1000.0
    val throughput: java.lang.Double =
      if (spanSeconds < 1) null else oneDecimal(sentTimes.size / spanSeconds)
    val averageDelay: java.lang.Double = if (allDelays.isEmpty) null else oneDecimal(allDelays.sum / allDelays.size)

    def studentCounts(docs: Seq[Document]): List[(String, Int)] =
      docs.flatMap(d => Seq(text(d, "student_id"), text(d, "matched_student_id"))).filter(_ != null)
        .groupBy(identity).toList.map { case (s, v) => (s, v.size) }.sortBy { case (s, n) => (-n, s) }

    val topStudents =
      if (top > 0) alerts.groupBy(keyOf).toList.sortBy(_._1).flatMap { case (k, docs) =>
        studentCounts(docs).take(top).map { case (s, n) => groupDoc(k).append("student_id", s).append("alert_count", n) }
      }
      else studentCounts(alerts).map { case (s, n) => new Document("student_id", s).append("alert_count", n) }

    val distribution = List(
      alertsInGroup.count(d => similarity(d) < 0.8),
      alertsInGroup.count(d => similarity(d) >= 0.8 && similarity(d) < 0.9),
      alertsInGroup.count(d => similarity(d) >= 0.9))

    def bySimilarity(docs: Seq[Document]): Seq[Document] = docs.sortBy(d => (-similarity(d), text(d, "submission_id")))
    val shownAlerts =
      if (top > 0) alerts.groupBy(keyOf).toList.sortBy(_._1).flatMap { case (_, docs) => bySimilarity(docs).take(top) }
      else bySimilarity(alerts)

    val pairs = shownAlerts.map { d =>
      groupDoc(keyOf(d))
        .append("submission_id", text(d, "submission_id"))
        .append("student_id", text(d, "student_id"))
        .append("matched_submission_id", text(d, "matched_submission_id"))
        .append("matched_student_id", text(d, "matched_student_id"))
        .append("similarity", similarity(d))
    }

    new Document("groups_all", groupsAll.map(groupDoc).asJava)
      .append("total_submissions", subs.size)
      .append("total_alerts", alerts.size)
      .append("flagged_students", flagged.toSet.size)
      .append("alerts_per_100", if (subs.isEmpty) 0.0 else math.round(alerts.size * 1000.0 / subs.size) / 10.0)
      .append("throughput_per_s", throughput)
      .append("avg_delay_s", averageDelay)
      .append("groups", groupRows.asJava)
      .append("per_window", perWindow.asJava)
      .append("per_window_detail", perMinute.asJava)
      .append("students", topStudents.asJava)
      .append("distribution", distribution.asJava)
      .append("pairs", pairs.asJava)
  }

  private def oneSubmission(db: MongoDatabase, id: String): Document = {
    val found = db.getCollection("submissions").find(Filters.eq("submission_id", id)).first()
    if (found == null) new Document("submission_id", id).append("code", null)
    else new Document("submission_id", id)
      .append("student_id", text(found, "student_id"))
      .append("submitted_at", time(found, "event_time"))
      .append("code", text(found, "code"))
  }

  private def params(ex: HttpExchange): Map[String, String] =
    Option(ex.getRequestURI.getRawQuery).filter(_.nonEmpty).map(_.split("&").toList.map { kv =>
      val parts = kv.split("=", 2)
      URLDecoder.decode(parts(0), "UTF-8") -> (if (parts.length > 1) URLDecoder.decode(parts(1), "UTF-8") else "")
    }.toMap).getOrElse(Map.empty)

  private def respond(ex: HttpExchange, contentType: String)(body: => String): Unit = {
    try {
      val bytes = body.getBytes(StandardCharsets.UTF_8)
      ex.getResponseHeaders.set("Content-Type", contentType + "; charset=utf-8")
      ex.getResponseHeaders.set("Cache-Control", "no-store")
      ex.sendResponseHeaders(200, bytes.length)
      ex.getResponseBody.write(bytes)
    } catch {
      case e: Exception =>
        println("Request failed: " + e.getMessage)
        ex.sendResponseHeaders(500, -1)
    } finally {
      ex.close()
    }
  }

  def main(args: Array[String]): Unit = {
    val database = args.headOption.getOrElse("codeguard")
    val port = if (args.length > 1) args(1).toInt else 8080

    val db = MongoClients.create(mongoUri).getDatabase(database)

    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0)

    server.createContext("/api/summary", (ex: HttpExchange) => {
      val p = params(ex)
      respond(ex, "application/json")(
        summary(db, p.getOrElse("university", ""), p.getOrElse("course", ""), p.getOrElse("assignment", ""),
          p.get("min").flatMap(_.toDoubleOption).getOrElse(0.0),
          p.get("max").flatMap(_.toDoubleOption).getOrElse(1.0),
          p.get("top").flatMap(_.toIntOption).getOrElse(0))
          .toJson(jsonSettings))
    })

    server.createContext("/api/pair", (ex: HttpExchange) => {
      val p = params(ex)
      respond(ex, "application/json")(
        new Document("left", oneSubmission(db, p.getOrElse("id", "")))
          .append("right", oneSubmission(db, p.getOrElse("matched", "")))
          .toJson(jsonSettings))
    })

    server.createContext("/", (ex: HttpExchange) => {
      val path = ex.getRequestURI.getPath
      if (path == "/" || path == "/index.html")
        respond(ex, "text/html")(new String(Files.readAllBytes(Paths.get("dashboard", "live.html")), StandardCharsets.UTF_8))
      else {
        ex.sendResponseHeaders(404, -1)
        ex.close()
      }
    })

    server.start()
    println(s"Live dashboard on http://127.0.0.1:$port  (database: $database)")
  }
}
