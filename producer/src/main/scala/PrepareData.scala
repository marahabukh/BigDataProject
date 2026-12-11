import java.io.{BufferedReader, FileInputStream, InputStreamReader, PrintWriter}
import java.nio.file.{Files, Paths}
import java.util.zip.GZIPInputStream
import com.fasterxml.jackson.databind.ObjectMapper
import scala.util.Random

object PrepareData {
  val NumOriginals = 3000
  val NumCopies    = 600
  val mapper = new ObjectMapper()
  val rnd    = new Random(42)

  // We split the code into tokens: strings, comments, identifiers, and symbols
  val TokenRegex = ("(?s)([rRbBuUfF]{0,2}(?:\"\"\".*?\"\"\"|'''.*?'''|\"(?:\\\\.|[^\"\\\\\n])*\"|'(?:\\\\.|[^'\\\\\n])*'))" +
    "|(#[^\n]*)|([A-Za-z_]\\w*)|(\n)|([ \t\r]+)|(==|!=|<=|>=|:=|\\+=|-=|\\*=|/=|\\*\\*|->|.)").r

  val Reserved = Set("self", "cls", "False", "None", "True", "and", "as", "assert", "async", "await",
    "break", "class", "continue", "def", "del", "elif", "else", "except", "finally", "for", "from",
    "global", "if", "import", "in", "is", "lambda", "nonlocal", "not", "or", "pass", "raise",
    "return", "try", "while", "with", "yield", "print", "exec")

  def isName(t: String): Boolean = t.matches("[A-Za-z_]\\w*")

  def tokenize(code: String): Vector[String] = TokenRegex.findAllIn(code).toVector

  // Track the bracket depth at each token
  def depths(tokens: Vector[String]): Vector[Int] =
    tokens.scanLeft(0) { (d, t) =>
      if (t == "(" || t == "[" || t == "{") d + 1
      else if (t == ")" || t == "]" || t == "}") d - 1
      else d
    }.tail

  def renameVariables(code: String): String = {
    val tokens = tokenize(code)
    val depth  = depths(tokens)
    def blank(i: Int) = tokens(i).trim.isEmpty && tokens(i) != "\n"
    def prevIdx(i: Int) = (i - 1 to 0 by -1).find(j => !blank(j)).getOrElse(-1)
    def nextIdx(i: Int) = (i + 1 until tokens.length).find(j => !blank(j)).getOrElse(-1)
    def at(i: Int) = if (i < 0) "\n" else tokens(i)

    // Define the parameter boundaries of the first def
    val defAt = tokens.indexOf("def")
    val open  = if (defAt < 0) -1 else tokens.indexOf("(", defAt)
    val close = if (open < 0) -1 else (open + 1 until tokens.length)
      .find(i => tokens(i) == ")" && depth(i) == depth(open) - 1).getOrElse(-1)
    def inSignature(i: Int) = i > open && i < close

    // Do not modify imported names
    val imported = code.split("\n").map(_.trim)
      .filter(l => l.startsWith("import ") || l.startsWith("from "))
      .flatMap(l => tokenize(l).filter(isName)).toSet

    val names = tokens.indices.filter { i =>
      val t = tokens(i)
      val p = at(prevIdx(i))
      isName(t) && !Reserved(t) && !imported(t) && (
        (inSignature(i) && depth(i) == 1 && Set("(", ",", "*", "**", "\n")(p)) || // parameter
          (depth(i) == 0 && p == "\n" && at(nextIdx(i)) == "=") ||                   // x = ...
          (depth(i) == 0 && p == "for")                                              // for x in
        )
    }.map(tokens).distinct

    val mapping = names.zipWithIndex.map { case (n, k) => n -> ("var_" + (k + 1)) }.toMap

    tokens.indices.map { i =>
      val t = tokens(i)
      val p = at(prevIdx(i))
      val keywordArg = !inSignature(i) && depth(i) > 0 &&
        at(nextIdx(i)) == "=" && (p == "(" || p == "," || p == "\n")
      if (mapping.contains(t) && p != "." && !keywordArg) mapping(t)
      else if (t.takeWhile(c => c != '"' && c != '\'').toLowerCase.contains("f"))
        mapping.foldLeft(t) { case (s, (old, nw)) => // Variables inside f-strings
          s.replaceAll("(?<=\\{)" + old + "(?=[}:!.\\[(])", nw)
        }
      else t
    }.mkString
  }

  val Comments = Vector("# process the value", "# helper step", "# check the input",
    "# update the result", "# main logic", "# my solution")

  def addComments(code: String): String = {
    val tokens = tokenize(code)
    val depth  = depths(tokens)
    val out = new StringBuilder(Comments(rnd.nextInt(Comments.size)) + "\n")
    for (i <- tokens.indices) {
      out.append(tokens(i))
      val continued = i > 0 && tokens(i - 1) == "\\"
      if (tokens(i) == "\n" && depth(i) == 0 && !continued && rnd.nextDouble() < 0.25)
        out.append(Comments(rnd.nextInt(Comments.size))).append("\n")
    }
    out.toString
  }

  def readFunctions(path: String): Vector[String] = {
    val raw = new FileInputStream(path)
    val in  = if (path.endsWith(".gz")) new GZIPInputStream(raw) else raw
    val reader = new BufferedReader(new InputStreamReader(in, "UTF-8"))
    try {
      Iterator.continually(reader.readLine()).takeWhile(_ != null)
        .map(line => mapper.readTree(line).get("code").asText())
        .filter { c => val n = c.split("\n").length; n >= 5 && n <= 80 }
        .toVector.distinct
    } finally reader.close()
  }

  def main(args: Array[String]): Unit = {
    if (args.isEmpty) sys.error("Usage: PrepareData <python_xxx.jsonl.gz>")

    val originals = rnd.shuffle(readFunctions(args(0))).take(NumOriginals)
    // (code, original index, modification type)
    val base = originals.zipWithIndex.map { case (c, i) => (c, i, "original") }

    val copies = rnd.shuffle(base).iterator.zipWithIndex.map { case ((code, id, _), k) =>
        k % 3 match {
          case 0 => (renameVariables(code), id, "rename")
          case 1 => (addComments(code), id, "comments")
          case _ => (addComments(renameVariables(code)), id, "rename+comments")
        }
      }.filter { case (c, id, _) => c != originals(id) } // Unchanged versions are ignored
      .take(NumCopies).toVector

    val all = rnd.shuffle(base ++ copies).zipWithIndex
    def sid(i: Int) = "sub_%05d".format(i + 1)
    val originalSid = all.collect { case ((_, id, "original"), i) => id -> sid(i) }.toMap

    Files.createDirectories(Paths.get("data"))
    val subs  = new PrintWriter("data/submissions.jsonl", "UTF-8")
    val truth = new PrintWriter("data/ground_truth.csv", "UTF-8")
    truth.println("submission_id,original_submission_id,modification")

    for (((code, id, kind), i) <- all) {
      val node = mapper.createObjectNode()
      node.put("submission_id", sid(i))
      node.put("student_id", "student_%03d".format(rnd.nextInt(200) + 1))
      node.put("code", code)
      subs.println(mapper.writeValueAsString(node))
      if (kind != "original") truth.println(s"${sid(i)},${originalSid(id)},$kind")
    }
    subs.close()
    truth.close()
    println(s"Done: ${base.size} originals + ${copies.size} modified = ${all.size}")
  }
}