# CodeGuard

Scalable source code similarity detection with Kafka, Spark Structured Streaming, MinHash LSH and MongoDB.
Big Data Engineering (10672333), An-Najah National University, Fall 2026.

## Pipeline

```
Dataset -> Producer -> Kafka [code-submissions] -> Streaming job 1 (ingest + 5-min windows) -> MongoDB
                                                -> Streaming job 2 (live similarity) -> Kafka [similarity-alerts] -> Streaming job 3 -> MongoDB
MinHash LSH batch job <-> MongoDB
Live dashboard <- LiveDashboardServer <- MongoDB
```

## Requirements

- Java 17+ (we use 21)
- Kafka 4.1.0 at `C:\kafka` with topics `code-submissions` (3 partitions) and `similarity-alerts` (1 partition)
- Hadoop winutils at `C:\hadoop` (`HADOOP_HOME` set), needed by Spark on Windows
- IntelliJ IDEA with the Scala plugin

## Message format (agreed with the producer)

Every message on `code-submissions` is one JSON object:

```json
{"submission_id":"sub_00001","student_id":"student_017","university_id":"najah","course_id":"CS101","assignment_id":"hw2","code":"def add(x, y):\n    return x + y","timestamp":"2026-12-10T20:23:52.123Z"}
```

- `timestamp` is an ISO 8601 string, set by the producer when it sends the message.
- `university_id`, `course_id`, `assignment_id`: the public dataset has none of them, so the producer's
  `AssignGroups` step simulates them (3 universities, 2 courses, 3 assignments). Every copy gets the same
  university, course and assignment as its original. In real use they come from the submission system (e.g. Moodle).
  Messages without them are treated as group `unknown`.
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

## Code (one folder per job, in `src/main/scala/codeguard/`)

| Folder | File | What it does |
|---|---|---|
| `job1_ingest/` | `IngestJob` | Streaming job 1: read, clean, tokens + shingles, and counts per 5-minute window with a 10-minute watermark. Saves both to MongoDB. |
| `job2_similarity/` | `SimilarityJob` | Streaming job 2: live MinHash similarity, alerts to `similarity-alerts`. |
| `job3_alerts/` | `AlertsToMongoJob` | Streaming job 3: reads `similarity-alerts` and saves the alerts to MongoDB. |
| `analytics/` | `AnalyticsJob` | Spark SQL over MongoDB, results saved to `dashboard_*` collections. |
| `analytics/` | `LiveDashboardServer` | Small HTTP server: reads MongoDB and serves `dashboard/live.html` and a JSON API (`/api/summary`, `/api/pair`). The page asks every 2 seconds: filters (university, course, assignment, similarity range), counters, throughput and alert delay, five-minute windows, all students and all similar pairs, both codes side by side. |
| `minhash/` | `MinHashSimilarity`, `ExactJaccard`, `Evaluation`, `MinHashBenchmark`, `PerformanceComparison`, `SaveMinHashModel` | Nabeeha's batch part: MinHash LSH vs exact Jaccard, evaluation, benchmark, and the saved model used by Job 2. |
| `common/` | `Preprocessing` | Cleans code into tokens (names -> ID, strings -> STR, numbers -> NUM, comments dropped) and 3-token shingles. |
| `common/` | `KafkaReaderJob` | Reads `code-submissions` and prints the raw submissions. Holds the agreed message schema. |
| `common/` | `MongoSink` | Small helper that writes a DataFrame to a MongoDB collection (append or upsert). |
| `tools/` | `PreprocessingDemo`, `WindowTestSender` | Small demos for the discussion (see "Test tools"). |

In IntelliJ every `object` with a `main` can still be started with the green Run arrow next to it.
Full names, e.g. `codeguard.job1_ingest.IngestJob`, `codeguard.job2_similarity.SimilarityJob`.

## Job 2: live similarity (`SimilarityJob`)

Reads `code-submissions`, cleans each submission like Job 1, turns its shingles into a MinHash signature with
Nabeeha's saved model (`models/hashing_tf`, `models/minhash_lsh`), and compares it with every earlier submission
of the same university, course and assignment.
Pairs with similarity above 0.7 (from different students) are sent as JSON alerts to `similarity-alerts`:

```json
{"submission_id":"sub_00005","student_id":"student_033","university_id":"najah","course_id":"CS101","assignment_id":"hw1","matched_submission_id":"sub_02689","matched_student_id":"student_041","similarity":1.0,"detected_at":"2026-12-12T00:34:33.673+02:00"}
```

Earlier submissions are kept in `state/seen_submissions` (Parquet), so each new one is checked against all history.
Run: start Kafka, run `SimilarityJob` with no arguments, then start the producer.

## MongoDB (database `codeguard`, `mongodb://127.0.0.1:27017`)

| Collection | Written by | Content |
|---|---|---|
| `submissions` | `IngestJob` (Job 1) | every clean submission: tokens, shingles, counts |
| `window_stats` | `IngestJob` (Job 1) | counts per 5-minute window and university + course (upsert on `window_start,university_id,course_id`) |
| `alerts` | `AlertsToMongoJob` (Job 3) | every alert from `similarity-alerts` |
| `dashboard_*` | `AnalyticsJob` (Spark SQL) | totals, top students, top pairs, similarity buckets, submissions over time |
| `dashboard_group_summary` | `AnalyticsJob` | per university + course + assignment: submissions, alerts, flagged students, alerts per 100 |
| `dashboard_alert_details` | `AnalyticsJob` | every alert JOINed with both submissions (code, time, size) for the side-by-side view |
| `dashboard_windows_by_course` | `AnalyticsJob` | submissions per 5-minute window for each university + course |

`MongoSink.write` appends a batch to a collection; `MongoSink.upsert` replaces the row with the same key.

## Run everything (full demo)

1. Kafka and MongoDB up.
2. Data (only once, in `producer/`): `PrepareData <python_xxx.jsonl.gz>` then `AssignGroups`.
   The repo already contains the prepared `data/submissions.jsonl` and `data/ground_truth.csv`.
3. In `streaming/` run `IngestJob`, `SimilarityJob`, `AlertsToMongoJob` (each in its own Run window).
4. Run the producer `producer.KafkaProducerApp` with program arguments `rate limit [topic]`, e.g. `10 3600` (10 per second, about 6 minutes, good for a live demo).
5. Run `LiveDashboardServer` (in `streaming/`) and open http://127.0.0.1:8080.
   Use the filters (university, course, assignment); click a pair to see both codes side by side.
   The numbers update every 2 seconds while the producer is sending.
   `AnalyticsJob` (Spark SQL) can also be run to write the `dashboard_*` summaries.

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
