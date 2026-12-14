package codeguard.analytics

import com.mongodb.client.{MongoClients, MongoDatabase}
import com.mongodb.client.model.{Projections, Sorts}
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.bson.Document
import org.bson.json.{JsonMode, JsonWriterSettings}

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import scala.jdk.CollectionConverters._

object LiveDashboardServer {
  private val mongoUri = "mongodb://127.0.0.1:27017"

  private val jsonSettings = JsonWriterSettings.builder().outputMode(JsonMode.RELAXED).build()

  private def text(d: Document, field: String): String =
    Option(d.get(field)).map(_.toString).orNull

  private def time(d: Document, field: String): String =
    Option(d.get(field)).map {
      case date: java.util.Date => date.toInstant.toString
      case other => other.toString
    }.orNull

  private def number(d: Document, field: String): Long =
    Option(d.get(field)).collect { case n: Number => n.longValue }.getOrElse(0L)

  private def all(db: MongoDatabase, collection: String, fields: String*): Seq[Document] =
    db.getCollection(collection).find()
      .projection(Projections.include(fields: _*))
      .into(new java.util.ArrayList[Document]()).asScala.toSeq

  private def summary(db: MongoDatabase): Document = {
    val totalSubmissions = db.getCollection("submissions")
      .distinct("submission_id", classOf[String])
      .into(new java.util.ArrayList[String]()).size()

    val alerts = all(db, "alerts", "student_id", "matched_student_id", "university_id")

    val flaggedStudents = alerts
      .flatMap(d => Seq(text(d, "student_id"), text(d, "matched_student_id")))
      .filter(_ != null).toSet.size

    val byUniversity = alerts
      .groupBy(d => Option(text(d, "university_id")).getOrElse("unknown"))
      .toList
      .map { case (university, docs) => new Document("university", university).append("alerts", docs.size) }
      .sortBy(d => -d.getInteger("alerts").intValue)

    val perWindow = all(db, "window_stats", "window_start", "submissions")
      .groupBy(d => time(d, "window_start"))
      .toList.sortBy(_._1)
      .map { case (start, docs) => new Document("window_start", start).append("submissions", docs.map(number(_, "submissions")).sum) }

    val latest = db.getCollection("alerts").find()
      .sort(Sorts.descending("detected_at")).limit(15)
      .into(new java.util.ArrayList[Document]()).asScala
      .map { d =>
        new Document("submission_id", text(d, "submission_id"))
          .append("student_id", text(d, "student_id"))
          .append("matched_student_id", text(d, "matched_student_id"))
          .append("university_id", text(d, "university_id"))
          .append("course_id", text(d, "course_id"))
          .append("assignment_id", text(d, "assignment_id"))
          .append("similarity", d.get("similarity"))
          .append("detected_at", time(d, "detected_at"))
      }

    new Document("total_submissions", totalSubmissions)
      .append("total_alerts", alerts.size)
      .append("flagged_students", flaggedStudents)
      .append("by_university", byUniversity.asJava)
      .append("per_window", perWindow.asJava)
      .append("latest_alerts", latest.asJava)
  }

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

    server.createContext("/api/summary", (ex: HttpExchange) =>
      respond(ex, "application/json")(summary(db).toJson(jsonSettings)))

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
