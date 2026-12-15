# CodeGuard: real-time source code similarity detection

Big Data Engineering (10672333), An-Najah National University, Fall 2026. Instructor: Dr. Hamed Abdelhaq.

**Question we answer:** which student submissions are near-copies of each other, in which course and
assignment, and who is involved? A teacher gets live alerts and a dashboard that shows the two codes side by side.

## Pipeline

![CodeGuard pipeline](docs/pipeline.svg)

In words: `PrepareData` and `AssignGroups` build 3000 originals + 600 modified copies and give every submission a
university, course and assignment. The producer sends them to Kafka (`code-submissions`). Job 1 cleans them and counts
5-minute windows (10-minute watermark). Job 2 compares each new submission with the earlier ones of the same course and
assignment using the saved MinHash LSH model, and sends alerts to `similarity-alerts`. Job 3 saves the alerts.
Spark SQL (`AnalyticsJob`) answers the questions from MongoDB and `LiveDashboardServer` serves a live dashboard that reads MongoDB.

| Requirement | Where |
|---|---|
| Kafka between source and Spark | `producer/` -> `code-submissions` -> `streaming/` |
| Structured Streaming, stateful, from Kafka | `IngestJob` (5-minute windows, 10-minute watermark), `SimilarityJob`, `AlertsToMongoJob` |
| Spark SQL / DataFrames | `Preprocessing`, `AnalyticsJob` (aggregations, window functions, joins) |
| Probabilistic data structure | MinHash LSH (`MinHashSimilarity`, `SaveMinHashModel`, used live in `SimilarityJob`); HyperLogLog++ (`approx_count_distinct`) for distinct students per window |
| Exact vs approximate comparison | `ExactJaccard`, `Evaluation`, `MinHashBenchmark`, `PerformanceComparison`, results are printed on run and written to `streaming/results/` (not committed) |
| Storage | MongoDB database `codeguard` |
| Visualisation | `LiveDashboardServer` and `streaming/dashboard/live.html` (open http://127.0.0.1:8080) |

## Data

- **Source:** [CodeSearchNet](https://github.com/github/CodeSearchNet), Python split (`python_*.jsonl.gz`).
  Husain, H., Wu, H.-H., Gazit, T., Allamanis, M. and Brockschmidt, M. (2019).
  *CodeSearchNet Challenge: Evaluating the State of Semantic Code Search.* arXiv:1909.09436.
  The functions come from public open-source GitHub repositories; each one keeps the license of its original repository.
- `producer/PrepareData` keeps 3000 Python functions (5 to 80 lines) and makes 600 modified copies:
  renamed variables, added comments, or both (fixed random seed 42).
- `producer/AssignGroups` simulates what a submission system (e.g. Moodle) would send: every submission gets a
  university (`najah`, `birzeit`, `hebron`), a course (`CS101`, `CS201`) and an assignment (`hw1`-`hw3`).
  Every copy stays in the same group as its original, by another student of the same university.
- The prepared data is in the repo: `producer/data/submissions.jsonl` (3600 lines) and
  `producer/data/ground_truth.csv` (which submissions are copies of which; used only for evaluation, never streamed).

Message on `code-submissions`:

```json
{"submission_id":"sub_00001","student_id":"student_192","university_id":"hebron","course_id":"CS101","assignment_id":"hw1","code":"def ...","timestamp":"2026-12-13T01:52:58.123Z"}
```

## Requirements

- Windows 11, Java 21, IntelliJ IDEA with the Scala plugin (sbt), Scala 2.13.18, Spark 4.2.0
- Kafka 4.1.0 (KRaft mode) at `C:\kafka`
- MongoDB running locally on `mongodb://127.0.0.1:27017`
- Hadoop winutils at `C:\hadoop` with `HADOOP_HOME` set (needed by Spark on Windows)

## Setup (first time only)

Kafka storage and topics (PowerShell, in `C:\kafka`):

```powershell
$env:KAFKA_HEAP_OPTS="-Xmx1G -Xms1G"
$id = .\bin\windows\kafka-storage.bat random-uuid
.\bin\windows\kafka-storage.bat format --standalone -t $id -c config\server.properties
.\bin\windows\kafka-server-start.bat config\server.properties
```

In a second window, once Kafka is up:

```powershell
cd C:\kafka
.\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --topic code-submissions --partitions 3 --replication-factor 1
.\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --topic similarity-alerts --partitions 1 --replication-factor 1
```

## Run the whole system

1. Start Kafka (keep the window open):
   ```powershell
   cd C:\kafka; $env:KAFKA_HEAP_OPTS="-Xmx1G -Xms1G"; .\bin\windows\kafka-server-start.bat config\server.properties
   ```
2. Open `streaming/` in IntelliJ and run, each in its own Run window:
   `IngestJob`, `SimilarityJob`, `AlertsToMongoJob`.
3. Open `producer/` in IntelliJ and run `producer.KafkaProducerApp` with program arguments `rate limit`,
   e.g. `10 3600` (10 submissions per second, all 3600, about 6 minutes: good for a live demo). No arguments = 100 per second, all 3600.
   To send the data again from zero, first stop everything and clear Kafka, the `checkpoints/` and `state/` folders and the MongoDB database `codeguard`.
4. Run `codeguard.analytics.LiveDashboardServer` (in `streaming/`) and open http://127.0.0.1:8080.
   The page asks the server every 2 seconds, so the numbers move while the producer is sending.
   Pick a university, course, assignment and similarity range; the page lists all matching pairs and students and shows
   submissions per second, the average alert delay and the five-minute windows. Click a pair to see both codes.
   (`AnalyticsJob` can be run any time to compute the Spark SQL summaries into the `dashboard_*` collections.)

Details on every job, the MongoDB collections and the test tools: [`streaming/README.md`](streaming/README.md).

## Results (full run, 3600 submissions)

| | Value |
|---|---|
| Alerts (similarity > 0.7, different students, same course + assignment) | 625 |
| Copies found (recall vs ground truth) | 600 / 600 = 100% |
| Alerts that are real copies (vs ground truth) | 600 of 625 |
| MinHash LSH vs exact Jaccard (5 hash tables) | same 625 pairs, error 0 |
| Running time, MinHash LSH vs exact Jaccard | 5.7 s vs 27.3 s |

## Repository layout

```
producer/    dataset preparation and Kafka producer (Scala, sbt)
  data/      submissions.jsonl, ground_truth.csv
streaming/   Spark jobs (Scala, sbt)
  src/main/scala/codeguard/
    job1_ingest/      Job 1 (IngestJob)
    job2_similarity/  Job 2 (SimilarityJob)
    job3_alerts/      Job 3 (AlertsToMongoJob)
    analytics/        Spark SQL (AnalyticsJob) and the live dashboard server (LiveDashboardServer)
    minhash/          MinHash LSH, exact Jaccard, evaluation, benchmark, saved model
    common/           shared code: Preprocessing, message schema, MongoSink
    tools/            small demos
  models/    saved HashingTF + MinHash LSH model used by Job 2
  results/   created when the evaluation jobs run (not committed)
  dashboard/ the live dashboard page (live.html)
```

## Team

| Member | Part |
|---|---|
| Marah Abukharmah | Spark Structured Streaming (Job 1, Job 2), integration |
| Noor Mashaqi | Dataset (CodeSearchNet), data preparation, Kafka producer |
| Nabeeha Awadeh | MinHash LSH, exact Jaccard, evaluation, saved model |
| Tleen Bsharah | MongoDB, Job 3, Spark SQL analytics, dashboard |

## Notes

- Never delete a Kafka topic on Windows: Kafka cannot rename the folder, marks the log directory as failed and stops.
- Each streaming job keeps its progress in `streaming/checkpoints/`; delete it (and `streaming/state/`) to process a topic again from the start.
