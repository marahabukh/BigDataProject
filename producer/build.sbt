name := "codeguard-producer"
scalaVersion := "2.13.18"

libraryDependencies ++= Seq(
  "com.fasterxml.jackson.core" % "jackson-databind" % "2.17.2",
  "org.apache.kafka" % "kafka-clients" % "4.0.0",
  "org.slf4j" % "slf4j-simple" % "2.0.16"
)