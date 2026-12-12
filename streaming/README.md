# CodeGuard

Scalable source code similarity detection with Kafka, Spark Structured Streaming, MinHash LSH and MongoDB.
Big Data Engineering (10672333), An-Najah National University, Fall 2026.

## Pipeline

```
Dataset -> Producer -> Kafka [code-submissions] -> Streaming job 1 (ingest + 5-min windows) -> MongoDB
                                                -> Streaming job 2 (live similarity) -> Kafka [similarity-alerts] -> Streaming job 3 -> MongoDB
MinHash LSH batch job <-> MongoDB
Dashboard <- Spark SQL <- MongoDB
```

## Requirements

- Java 17+ (we use 21)
- Kafka 4.1.0 at `C:\kafka` with topics `code-submissions` (3 partitions) and `similarity-alerts` (1 partition)
- Hadoop winutils at `C:\hadoop` (`HADOOP_HOME` set), needed by Spark on Windows
- IntelliJ IDEA with the Scala plugin

## Message format (agreed with the producer)

Every message on `code-submissions` is one JSON object:

```json
{"submission_id":"sub_00001","student_id":"student_153","code":"def add(x, y):\n    return x + y","timestamp":"2026-12-10T20:23:52.123Z"}
```

- `timestamp` is an ISO 8601 string, set by the producer when it sends the message.
- Which submissions are modified copies is NOT in the stream. It is kept apart in the producer's
  `data/ground_truth.csv` (`submission_id, original_submission_id, modification`) and used only for evaluation.

## Run with the real producer

1. Start Kafka (window 1, keep it open):
   ```
   cd C:\kafka
   $env:KAFKA_HEAP_OPTS="-Xmx1G -Xms1G"; .\bin\windows\kafka-server-start.bat config\server.properties
   ```
2. In IntelliJ run `IngestJob` with no program arguments. It reads the real topic `code-submissions`.
3. Start the producer.
4. Every batch of submissions is saved to MongoDB, and the Run window shows the counts per 5-minute window
   (also saved to MongoDB).

Kafka, Spark and the producer must run on the same laptop (`localhost:9092`).

## Code

| File | What it does |
|---|---|
| `KafkaReaderJob` | Reads `code-submissions` and prints the raw submissions. Holds the agreed message schema. |
| `Preprocessing` | Cleans code into tokens (names -> ID, strings -> STR, numbers -> NUM, comments dropped) and 3-token shingles. |
| `IngestJob` | Streaming job 1: read, clean, tokens + shingles, and counts per 5-minute window with a 10-minute watermark. Saves both to MongoDB. |
| `SimilarityJob` | Streaming job 2: live MinHash similarity, alerts to `similarity-alerts`. |
| `MongoSink` | Small helper that writes a DataFrame to a MongoDB collection (append or upsert). |
| `AlertsToMongoJob` | Streaming job 3: reads `similarity-alerts` and saves the alerts to MongoDB. |
| `AnalyticsJob` | Spark SQL over MongoDB, results saved to `dashboard_*` collections. |

## Job 2: live similarity (`SimilarityJob`)

Reads `code-submissions`, cleans each submission like Job 1, turns its shingles into a MinHash signature with
Nabeeha's saved model (`models/hashing_tf`, `models/minhash_lsh`), and compares it with every earlier submission.
Pairs with similarity above 0.7 (from different students) are sent as JSON alerts to `similarity-alerts`:

```json
{"submission_id":"sub_00005","student_id":"student_033","matched_submission_id":"sub_02689","matched_student_id":"student_121","similarity":1.0,"detected_at":"2026-12-12T00:34:33.673+02:00"}
```

Earlier submissions are kept in `state/seen_submissions` (Parquet), so each new one is checked against all history.
Run: start Kafka, run `SimilarityJob` with no arguments, then start the producer.

## MongoDB (database `codeguard`, `mongodb://127.0.0.1:27017`)

| Collection | Written by | Content |
|---|---|---|
| `submissions` | `IngestJob` (Job 1) | every clean submission: tokens, shingles, counts |
| `window_stats` | `IngestJob` (Job 1) | counts per 5-minute window, one row per window (upsert on `window_start`) |
| `alerts` | `AlertsToMongoJob` (Job 3) | every alert from `similarity-alerts` |
| `dashboard_*` | `AnalyticsJob` (Spark SQL) | totals, top students, top pairs, similarity buckets, submissions over time |

`MongoSink.write` appends a batch to a collection; `MongoSink.upsert` replaces the row with the same key.
Order to run: Kafka and MongoDB up -> `IngestJob`, `SimilarityJob`, `AlertsToMongoJob` -> producer -> `AnalyticsJob`.

## Test tools (never touch the real topic)

- `PreprocessingDemo`: shows that renamed code with a comment gives the same tokens and shingles. Needs nothing running.
- `WindowTestSender`: sends 8 submissions with chosen times to the test topic `window-demo`, to show the watermark.
  Run `IngestJob` with program argument `window-demo` first, wait for `Batch: 0`, then run `WindowTestSender`.
  The 10:04 message joins the 10:00-10:05 window; the 09:50 message is dropped because its window is already closed.

## Team

| Member | Part |
|---|---|
| Marah Abukharmah | Spark Structured Streaming, Spark SQL, integration |
| Nabeeha Awadeh | MinHash LSH, exact Jaccard, evaluation |
| Tleen Bsharah | MongoDB, dashboard |
| Noor Mashaqi | Dataset, Kafka producer |

## Notes

- Never delete a Kafka topic on Windows. Kafka cannot rename the folder, marks the log directory as failed and stops serving.
