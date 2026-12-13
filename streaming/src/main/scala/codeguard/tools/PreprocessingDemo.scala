package codeguard.tools

import codeguard.common.{Preprocessing}


object PreprocessingDemo {
  def main(args: Array[String]): Unit = {
    val original = "def add(a, b):\n    return a + b"
    val renamed  = "def plus(x, y):  # my own code!\n    return x + y"

    for ((name, code) <- Seq("original" -> original, "renamed" -> renamed)) {
      val tokens = Preprocessing.tokenize(code)
      println(s"--- $name ---")
      println(code)
      println("tokens:   " + tokens.mkString(" | "))
      println("shingles: " + Preprocessing.shingles(tokens).mkString(" | "))
    }
  }
}
