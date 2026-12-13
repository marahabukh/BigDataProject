import java.io.PrintWriter
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import scala.io.Source
import scala.util.Random

// Step 2 of the data preparation (run after PrepareData).
// The public dataset has no university, course or assignment, so we simulate them:
//   - every student belongs to one university
//   - every original submission gets a random course and assignment at its university
//   - every modified copy gets the SAME university, course and assignment as its original,
//     and a different student from that university (that is how copying happens in real life)
// ground_truth.csv is not changed. The result overwrites data/submissions.jsonl.
object AssignGroups {
  val Universities = Vector("najah", "birzeit", "hebron")
  val Courses      = Vector("CS101", "CS201")
  val Assignments  = Vector("hw1", "hw2", "hw3")
  val StudentsPerUniversity = Vector(1 to 70, 71 to 140, 141 to 200) // student_001..student_200

  def studentId(n: Int): String = "student_%03d".format(n)

  def main(args: Array[String]): Unit = {
    val rnd    = new Random(7)
    val mapper = new ObjectMapper()

    val src = Source.fromFile("data/submissions.jsonl", "UTF-8")
    val events = try src.getLines().filter(_.trim.nonEmpty)
      .map(line => mapper.readTree(line).asInstanceOf[ObjectNode]).toVector
    finally src.close()

    // copy submission_id -> original submission_id
    val gt = Source.fromFile("data/ground_truth.csv", "UTF-8")
    val originalOf = try gt.getLines().drop(1).map(_.split(","))
      .map(cols => cols(0) -> cols(1)).toMap
    finally gt.close()

    def pick[T](v: Vector[T]): T = v(rnd.nextInt(v.size))
    def randomStudent(uni: Int): Int = pick(StudentsPerUniversity(uni).toVector)

    // (university index, course, assignment, student number) for every submission
    case class Group(uni: Int, course: String, assignment: String, student: Int)

    // 1) originals: random university, course and assignment
    val originals: Map[String, Group] = events
      .map(_.get("submission_id").asText())
      .filterNot(originalOf.contains)
      .map { id =>
        val uni = rnd.nextInt(Universities.size)
        id -> Group(uni, pick(Courses), pick(Assignments), randomStudent(uni))
      }.toMap

    // 2) copies: same group as their original, another student from the same university
    val copies: Map[String, Group] = originalOf.map { case (copyId, origId) =>
      val o = originals(origId)
      var s = randomStudent(o.uni)
      while (s == o.student) s = randomStudent(o.uni)
      copyId -> o.copy(student = s)
    }

    val out = new PrintWriter("data/submissions.jsonl", "UTF-8")
    try {
      for (e <- events) {
        val id = e.get("submission_id").asText()
        val g  = originals.getOrElse(id, copies(id))
        val node = mapper.createObjectNode()
        node.put("submission_id", id)
        node.put("student_id", studentId(g.student))
        node.put("university_id", Universities(g.uni))
        node.put("course_id", g.course)
        node.put("assignment_id", g.assignment)
        node.put("code", e.get("code").asText())
        out.println(mapper.writeValueAsString(node))
      }
    } finally out.close()

    println(s"Done: ${events.size} submissions labelled " +
      s"(${originals.size} originals, ${copies.size} copies in the same course/assignment as their original)")
  }
}
