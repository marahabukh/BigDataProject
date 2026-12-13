package codeguard.common


object Preprocessing {

  val ShingleSize = 3

  val PythonKeywords: Set[String] = Set(
    "False", "None", "True", "and", "as", "assert", "async", "await", "break",
    "class", "continue", "def", "del", "elif", "else", "except", "finally", "for",
    "from", "global", "if", "import", "in", "is", "lambda", "nonlocal", "not",
    "or", "pass", "raise", "return", "try", "while", "with", "yield",
    "print", "len", "range", "self"
  )


  private val TokenPattern =
    ("""(?s)(#[^\n]*)""" +                                  // 1: comment
     """|(\"\"\"[\s\S]*?\"\"\"|'''[\s\S]*?''')""" +          // 2: docstring
     """|("(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*')""" +      // 3: string
     """|(\d+(?:\.\d+)?)""" +                                // 4: number
     """|([A-Za-z_]\w*)""" +                                 // 5: name
     """|(==|!=|<=|>=|\*\*|//|->|\+=|-=|[+\-*/%=<>()\[\]{}:,.])""" // 6: operator
    ).r

  def tokenize(code: String): Seq[String] = {
    if (code == null) return Seq.empty
    TokenPattern.findAllMatchIn(code).flatMap { m =>
      if (m.group(1) != null || m.group(2) != null) None   // comment / docstring -> drop
      else if (m.group(3) != null) Some("STR")
      else if (m.group(4) != null) Some("NUM")
      else if (m.group(5) != null) {
        val word = m.group(5)
        Some(if (PythonKeywords.contains(word)) word else "ID")
      }
      else Some(m.group(6))
    }.toSeq
  }

  def shingles(tokens: Seq[String], k: Int = ShingleSize): Seq[String] = {
    if (tokens.isEmpty) Seq.empty
    else if (tokens.size < k) Seq(tokens.mkString(" "))
    else tokens.sliding(k).map(_.mkString(" ")).toSeq.distinct
  }
}
