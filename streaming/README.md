# streaming

The Spark jobs and the live dashboard of CodeGuard. The main README in the folder above explains the whole project and how to run it. This one explains each part.

## The jobs

Everything is in `src/main/scala/codeguard/`, one folder per job. Each `object` can be started with the green Run arrow in IntelliJ.

| Folder | Name | What it does |
|---|---|---|
| `job1_ingest/` | `IngestJob` | Reads `code-submissions`, cleans the code, saves each submission to MongoDB, and counts submissions in 5-minute windows (10-minute watermark). |
| `job2_similarity/` | `SimilarityJob` | Compares each new submission with the earlier ones of the same university, course and assignment using the saved MinHash model. Similar pairs (0.7 or more, different students) go to `similarity-alerts`. |
| `job3_alerts/` | `AlertsToMongoJob` | Reads `similarity-alerts` and saves the alerts in MongoDB. |
| `analytics/` | `AnalyticsJob` | Spark SQL on MongoDB. Writes summaries to the `dashboard_*` collections. |
| `analytics/` | `LiveDashboardServer` | Small web server. Reads MongoDB and serves `dashboard/live.html`. |
| `minhash/` | `MinHashSimilarity`, `ExactJaccard`, `Evaluation`, `MinHashBenchmark`, `PerformanceComparison`, `SaveMinHashModel` | Compares MinHash LSH with exact Jaccard (error, time, memory) and saves the model used by Job 2. |
| `common/` | `Preprocessing`, `KafkaReaderJob`, `MongoSink` | Shared code: cleaning the code into tokens and shingles, the message format, and writing to MongoDB. |
| `tools/` | `PreprocessingDemo`, `WindowTestSender` | Small demos (see below). |

Full names look like `codeguard.job1_ingest.IngestJob`.

## How the code is cleaned

Comments are dropped, names become `ID`, strings become `STR`, numbers become `NUM`. Then the tokens are cut into groups of 3 (shingles). So a copy that only renames variables or adds comments gives the same shingles as the original.

## Job 2 in short

For each batch, Job 2 splits the new submissions by group (university, course, assignment). It turns the shingles into a MinHash signature with the saved model in `models/` and compares them with the earlier submissions of the same group. The earlier submissions are kept in `state/seen_submissions`.

An alert looks like this:

```json
{"submission_id":"sub_00005","student_id":"student_033","university_id":"najah","course_id":"CS101","assignment_id":"hw1","matched_submission_id":"sub_02689","matched_student_id":"student_041","similarity":1.0,"detected_at":"2026-12-12T00:34:33.673+02:00"}
```

The newer submission is the suspected copy and the older one is the source. An alert is only a suspicion, the teacher decides.

## The dashboard

`LiveDashboardServer` has two endpoints: `/api/summary` (all the numbers, tables and lists) and `/api/pair` (the code of two submissions). The page asks `/api/summary` every 2 seconds.

You can filter by university, course, assignment and similarity range, and show only the top N per assignment. The page also shows submissions per second, the average alert delay, and a table of the 5-minute windows. Click a pair to see both codes side by side.

## MongoDB (database `codeguard`)

| Collection | Written by | What is in it |
|---|---|---|
| `submissions` | Job 1 | every clean submission |
| `window_stats` | Job 1 | counts per 5-minute window, university and course |
| `alerts` | Job 3 | every alert |
| `dashboard_*` | `AnalyticsJob` | Spark SQL summaries: totals, top students, top pairs, similarity ranges, submissions over time, summary per group, alerts with both codes |

## Test tools

They never touch the real topic.

- `PreprocessingDemo` shows that renamed code with a comment gives the same tokens. Nothing needs to be running.
- `WindowTestSender` sends 8 submissions with chosen times to the test topic `window-demo`, to show the watermark. Run `IngestJob` with the program argument `window-demo` first, wait for `Batch: 0`, then run `WindowTestSender`. The 10:04 message joins the 10:00-10:05 window. The 09:50 message is dropped because its window is already closed.

## Notes

- Kafka, Spark and the producer must run on the same laptop (`localhost:9092`).
- Each job keeps its progress in `checkpoints/`. Delete it (and `state/`) to process a topic again from the start.
- Never delete a Kafka topic on Windows. Kafka cannot rename the folder and stops.
