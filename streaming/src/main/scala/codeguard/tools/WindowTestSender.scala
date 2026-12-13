package codeguard.tools

import java.util.Properties
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}

object WindowTestSender {

  private def message(id: String, student: String, time: String, code: String): String =
    s"""{"submission_id":"$id","student_id":"$student","timestamp":"2026-12-10T$time","code":"$code"}"""

  def main(args: Array[String]): Unit = {
    val topic = args.headOption.getOrElse("window-demo") // test topic only, never the real one
    val props = new Properties()
    props.put("bootstrap.servers", "localhost:9092")
    props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    val producer = new KafkaProducer[String, String](props)

    def send(id: String, student: String, time: String, code: String): Unit = {
      producer.send(new ProducerRecord(topic, id, message(id, student, time, code))).get()
      println(s"sent $id at 10-Dec $time")
    }

    println("Round 1: on-time submissions")
    send("t_01", "st_001", "10:01:00", "def add(a, b):\\n    return a + b")
    send("t_02", "st_002", "10:02:00", "def plus(x, y):\\n    return x + y")
    send("t_03", "st_003", "10:03:00", "def mul(a, b):\\n    return a * b")
    send("t_04", "st_001", "10:06:00", "for i in range(10):\\n    print(i)")
    send("t_05", "st_004", "10:08:00", "if x > 0:\\n    print(x)")
    send("t_06", "st_002", "10:13:00", "while n > 0:\\n    n -= 1")

    println("Waiting 40 seconds...")
    Thread.sleep(40000)

    println("Round 2: late submissions")
    send("t_07", "st_005", "10:04:00", "def sub(a, b):\\n    return a - b") // a bit late: window still open, accepted
    send("t_08", "st_006", "09:50:00", "def div(a, b):\\n    return a / b") // too late: window closed, dropped

    producer.close()
    println("Done.")
  }
}
