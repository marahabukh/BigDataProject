name := "codeguard"

version := "0.1"

scalaVersion := "2.13.18"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql"            % "4.2.0",
  "org.apache.spark" %% "spark-sql-kafka-0-10" % "4.2.0",
  "org.apache.spark" %% "spark-mllib"          % "4.2.0",
  "org.mongodb.spark" %% "mongo-spark-connector" % "11.2.0"
)

// Spark runs in its own JVM so these Java 21 options apply
fork := true

javaOptions ++= Seq(
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
)

// Let Ctrl+C stop the streaming job cleanly
Compile / run / connectInput := true