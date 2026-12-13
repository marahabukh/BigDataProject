package producer

import java.time.Instant
import java.util.Properties
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import scala.io.Source

object KafkaProducerApp {

  def main(args: Array[String]): Unit = {
    // runMain producer.KafkaProducerApp [rate] [limit] [topic]
    val rate  = if (args.length > 0) args(0).toDouble else 3.0
    val limit = if (args.length > 1) args(1).toInt else Int.MaxValue
    require(rate > 0, "rate must be positive")

    val filePath = "data/submissions.jsonl"
    val topic    = if (args.length > 2) args(2) else "code-submissions"

    val props = new Properties()
    props.put("bootstrap.servers", "localhost:9092")
    props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    props.put("acks", "all")

    val producer = new KafkaProducer[String, String](props)
    val mapper   = new ObjectMapper()
    val source   = Source.fromFile(filePath, "UTF-8")
    val intervalNanos = (1e9 / rate).toLong
    val start = System.nanoTime()
    var sent = 0

    try {
      for (line <- source.getLines().filter(_.trim.nonEmpty).take(limit)) {
        val waitNanos = start + sent * intervalNanos - System.nanoTime()
        if (waitNanos > 0) Thread.sleep(waitNanos / 1000000, (waitNanos % 1000000).toInt)

        val event = mapper.readTree(line).asInstanceOf[ObjectNode]
        event.put("timestamp", Instant.now().toString)
        val id = event.get("submission_id").asText()

        val meta = producer.send(
          new ProducerRecord[String, String](topic, id, mapper.writeValueAsString(event))
        ).get()

        sent += 1
        println(s"Sent #$sent | $id | partition ${meta.partition()} | offset ${meta.offset()}")
      }
      producer.flush()
      println(s"Finished! Total submissions sent: $sent")
    } finally {
      source.close()
      producer.close()
    }
  }
}