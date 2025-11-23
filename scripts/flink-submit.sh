#!/bin/bash
set -euo pipefail

JOB_NAME="FlinkKafkaIcebergJob"
JAR_PATH="/jars/flink-kafka-to-iceberg-1.0-SNAPSHOT.jar"
JOB_CLASS="com.example.data.ingestion.job.flink.FlinkKafkaIcebergJob"
JOBMANAGER_REST="http://jobmanager:8081"

# -----------------------------
# Wait for JobManager
# -----------------------------
echo 'Waiting for JobManager REST API...'
until curl -fsS "$JOBMANAGER_REST" >/dev/null 2>&1; do
    echo "...waiting..."
    sleep 2
done
echo 'JobManager is ready.'

# -----------------------------
# Submit Flink job if not running
# -----------------------------
echo 'Checking if job already exists...'
if ! flink list | grep -Fq "$JOB_NAME"; then
    echo 'Submitting Flink job...'
    flink run -d -c "$JOB_CLASS" "$JAR_PATH"
else
    echo 'Job already running. Skipping submission.'
fi

echo 'Job submission complete!'
