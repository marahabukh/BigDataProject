# CodeGuard

Finding copied code in student submissions, live. Big Data Engineering (10672333), An-Najah National University, Fall 2026, Dr. Hamed Abdelhaq.

Student submissions arrive as a stream. We compare each new one with the earlier ones of the same course and assignment, and raise an alert when two students sent almost the same code. A live dashboard shows the alerts and the two codes side by side.

## Pipeline

![CodeGuard pipeline](docs/pipeline.svg)

- **Producer** reads the dataset and sends the submissions to Kafka (`code-submissions`).
- **Job 1** cleans the code and counts submissions in 5-minute windows.
- **Job 2** finds similar submissions with MinHash LSH and sends alerts to Kafka (`similarity-alerts`).
- **Job 3** saves the alerts in MongoDB.
- **AnalyticsJob** makes Spark SQL summaries from MongoDB.
- **LiveDashboardServer** reads MongoDB and shows the live dashboard.

## Data

We use 3000 Python functions from [CodeSearchNet](https://github.com/github/CodeSearchNet) (Husain et al., 2019, arXiv:1909.09436), plus 600 copies we made by renaming variables and adding comments. That is 3600 submissions.

The dataset has no university, course or assignment, so we made them up (3 universities, 2 courses, 3 assignments) to act like a real submission system.

The prepared data is in `producer/data/`:
- `submissions.jsonl`: the 3600 submissions, one per line
- `ground_truth.csv`: which submission is a copy of which (only used to check the results, never sent to Kafka)

One message looks like this:

```json
{"submission_id":"sub_00001","student_id":"student_192","university_id":"hebron","course_id":"CS101","assignment_id":"hw1","code":"def ...","timestamp":"2026-12-13T01:52:58.123Z"}
```

## What you need

- Windows 11, Java 21, IntelliJ IDEA with the Scala plugin
- Kafka 4.1.0 at `C:\kafka`
- MongoDB running on `mongodb://127.0.0.1:27017`
- Hadoop winutils at `C:\hadoop` (with `HADOOP_HOME` set), because Spark needs it on Windows

## How to run

**First time only.** Prepare Kafka (PowerShell, in `C:\kafka`):

```powershell
$env:KAFKA_HEAP_OPTS="-Xmx1G -Xms1G"
$id = .\bin\windows\kafka-storage.bat random-uuid
.\bin\windows\kafka-storage.bat format --standalone -t $id -c config\server.properties
```

**Every time:**

1. Start Kafka and keep the window open:
   ```powershell
   cd C:\kafka; $env:KAFKA_HEAP_OPTS="-Xmx1G -Xms1G"; .\bin\windows\kafka-server-start.bat config\server.properties
   ```
2. In a second window, create the two topics (only after a fresh Kafka):
   ```powershell
   cd C:\kafka
   .\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --topic code-submissions --partitions 3 --replication-factor 1
   .\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --topic similarity-alerts --partitions 1 --replication-factor 1
   ```
3. Open `streaming/` in IntelliJ and run these three, each in its own Run window: `IngestJob`, `SimilarityJob`, `AlertsToMongoJob`.
4. Run `LiveDashboardServer` (also in `streaming/`) and open http://127.0.0.1:8080. It shows 0 until the data arrives.
5. Open `producer/` in IntelliJ and run `producer.KafkaProducerApp` with the arguments `10 3600` (10 submissions per second, all 3600, about 6 minutes). The numbers on the dashboard start to move.

`AnalyticsJob` can be run any time to write the Spark SQL summaries into the `dashboard_*` collections.

**To start again from zero:** stop everything, then delete the Kafka data, the folders `streaming/checkpoints` and `streaming/state`, and the MongoDB database `codeguard`. Do not delete Kafka topics with a command on Windows, it crashes Kafka.

More about each job: [`streaming/README.md`](streaming/README.md).

## Results (3600 submissions)

| | Value |
|---|---|
| Alerts | 625 |
| Copies found (compared with the ground truth) | 600 of 600 |
| Alerts that are real copies | 600 of 625 |
| MinHash LSH against exact Jaccard | same 625 pairs, no pair missed |
| Time, MinHash LSH against exact Jaccard | 5.7 s against 27.3 s |
| Average alert delay at 10 submissions per second | about 78 s |

The other 25 alerts are pairs of different original functions that look alike.

## Folders

```
producer/    prepares the data and sends it to Kafka
  data/      submissions.jsonl, ground_truth.csv
streaming/   the Spark jobs and the dashboard
  src/main/scala/codeguard/
    job1_ingest/  job2_similarity/  job3_alerts/
    analytics/    AnalyticsJob and LiveDashboardServer
    minhash/      MinHash LSH, exact Jaccard, evaluation, saved model
    common/       shared code
  dashboard/ live.html
  models/    the saved MinHash model used by Job 2
docs/        the pipeline picture
```

## Team

| Member | Part |
|---|---|
| Marah Abukharmah | Job 1, Job 2, integration |
| Noor Mashaqi | Dataset, data preparation, Kafka producer |
| Nabeeha Awadeh | MinHash LSH, exact Jaccard, evaluation, saved model |
| Tleen Bsharah | MongoDB, Job 3, Spark SQL, dashboard |
