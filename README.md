# 📘 Demo: Flink → Kafka → Iceberg Nessie Lakehouse

*End-to-end streaming lakehouse pipeline with versioned table management.*

This project serves as a hands-on learning environment for exploring data engineering concepts, lakehouse architectures, versioned data, and real-time streaming ingestion.

<!-- TOC -->

<!-- /TOC -->

## 🧭 Overview

This demo showcases an end-to-end streaming lakehouse architecture built from:

**Kafka → Flink → Iceberg → MinIO → Nessie → Streamlit UI**

It demonstrates how to ingest real-time events from Kafka, process them with Flink, write results to Iceberg tables stored in MinIO, and track catalog metadata in Nessie. Streamlit provides an interactive UI for exploring table data, browsing Nessie branches, inspecting commit history, and viewing aggregated alert events emitted by Flink during processing.

## 🏗️ System Architecture Overview

```mermaid
flowchart LR

    start([Data Gen]) -->|events| K

    %% Data plane
    K[(Kafka)] -->|events| F[Flink Job]
    F -->|send alert events| K

    F -->|data write| I[Apache Iceberg Tables]

    %% Iceberg physical storage
    I -->|file io| M[(MinIO S3 Storage)]

    %% Metadata plane
    I -.->|metadata operations| N[(Project Nessie Catalog)]

    %% Streamlit UI queries
    UI[Streamlit UI] -.->|query catalog/metadata| N
    UI -->|read table data| M
    UI -->|Iceberg API/table scans| I
    UI -->|read alerts topic| K

```

The architecture illustrates a real-time streaming lakehouse consisting of the following major components:

- **Kafka** — event ingestion
- **Flink** — real-time stream processing and alert generation
- **Iceberg** — ACID data lake table format
- **MinIO** — S3-compatible object storage
- **Nessie** — catalog + version control for tables and metadata
- **Streamlit UI** — interactive exploration, alerts, commits & branches

Data flows through Kafka → Flink → Iceberg (MinIO), while Nessie tracks metadata and Streamlit provides visibility to data, metadata and alerts.

### Explanation

#### *Data Plane*

- **Kafka → Flink**: Flink consumes streaming data.
- **Flink → Iceberg**: Flink writes streaming data into Iceberg managed tables.
- **Flink → Kafka**: If Flink detects anomalies in the input data stream then it emits events to the Kafka topic _alerts_. These are two types of messages:
  - _High-value transaction_
  - _Too many transactions_
- Flink checkpoints also ensure exactly-once delivery into Iceberg.

#### *Storage Plane*

- **Iceberg → MinIO**: Iceberg stores Parquet files and internal metadata (manifests, snapshots, metadata.json) in MinIO.
- MinIO is the physical data lake storage layer.

#### *Metadata Plane*

- **Iceberg → Nessie**: Iceberg uses Nessie for:
  - table definitions
  - snapshots
  - branches/tags
  - commit metadata
  - versioning (like Git for data tables)

#### *UI Plane*

- **Streamlit UI → Nessie**: Fetches catalog info, snapshots, branches, commit history.
- **Streamlit UI → MinIO**: Loads Parquet files or Iceberg table scans.
- **Streamlit UI → Iceberg**: Runs table scans via PyIceberg or DuckDB/pyarrow.

## 🚀 Installation & Quick Start

### 1. Prerequisites

Make sure you have installed:

- Docker + Docker Compose
- Java 17 SDK (optional for dev/test)
- Maven 3.6+ (optional for dev/test)
- Python 3.10+ (optional for dev/test, for the UI)

### 2. Clone the Repository

```bash
git clone https://github.com/your-org/demo-iceberg-nessie-data-lake
cd demo-iceberg-nessie-data-lake
```

<ins>Important</ins>: Make sure you have a ``.env`` file containing your MinIO username and password. If you prefer, you can simply set the default MinIO credentials here.

```bash
MINIO_USER=<type_your_user_here>
MINIO_PASSWORD=<type_your_password_here>
```

### 3. (Optional) Build the Flink Job Manually

You can skip this step, as Docker Compose performs this step automatically.

The Flink application is packaged as a fat JAR and later mounted into the job-submission container.

```bash
mvn clean install -U
```

This produces `target/flink-kafka-to-iceberg-1.0-SNAPSHOT.jar`.

### 4. Start the Full Environment

To start all services (Kafka, MinIO, Nessie, Flink, Streamlit, bucket creator, job submitter):

```bash
docker compose build # optional: rebuild custom images
docker compose up -d
```

### 5. Verify Everything Is Running

```bash
docker ps
```

Example output:

```bash
CONTAINER ID   IMAGE                                       COMMAND                  CREATED       STATUS       PORTS                                                                 NAMES
7ca95cca5e29   demo-flink:latest                           "/docker-entrypoint.…"   2 hours ago   Up 2 hours   6123/tcp, 8081/tcp                                                    taskmanager
46e616f96111   demo-flink-kafka-iceberg-nessie-streamlit   "streamlit run app.p…"   2 hours ago   Up 2 hours   0.0.0.0:8501->8501/tcp, [::]:8501->8501/tcp                           streamlit
523eb1ba7b1a   ghcr.io/projectnessie/nessie:0.105.6        "/opt/jboss/containe…"   2 hours ago   Up 2 hours   8080/tcp, 8443/tcp, 0.0.0.0:19120->19120/tcp, [::]:19120->19120/tcp   nessie
8eee22790230   minio/minio:latest                          "/usr/bin/docker-ent…"   2 hours ago   Up 2 hours   0.0.0.0:9000-9001->9000-9001/tcp, [::]:9000-9001->9000-9001/tcp       minio
13235f511fac   demo-flink:latest                           "/docker-entrypoint.…"   2 hours ago   Up 2 hours   6123/tcp, 0.0.0.0:8081->8081/tcp, [::]:8081->8081/tcp                 jobmanager
7f57e2e4630a   bitnami/kafka:3.7                           "/opt/bitnami/script…"   2 hours ago   Up 2 hours   0.0.0.0:9092->9092/tcp, [::]:9092->9092/tcp                           kafka
```

After the environment boots:

- Kafka topics and MinIO bucket are automatically created.
- Flink job is already running and ingesting Kafka → Iceberg.
- Tables are automatically created in the Nessie catalog.
- Streamlit UI is available.

### 5. Service URLs


| Component           | URL                                                                  |
| --------------------- | ---------------------------------------------------------------------- |
| **Streamlit UI**    | [http://localhost:8501](http://localhost:8501)                       |
| **Flink Dashboard** | [http://localhost:8081](http://localhost:8081)                       |
| **MinIO Console**   | [http://localhost:9001](http://localhost:9001)                       |
| **Nessie UI**       | [http://localhost:19120/tree/main](http://localhost:19120/tree/main) |

You are now fully running. 🎉

## 🧪 Usage & Testing the Pipeline

Once the system is running, you can explore and interact with the lakehouse pipeline. The pipeline ingests data from Kafka, processes it with Flink, and writes it to the lakehouse (Iceberg tables).

### 1. Produce Sample Events into Kafka:

Use the provided Kafka producer script ``data-generator.sh`` to send random events to the `transactions` topic:

```bash
# Basic usage (3 producers, 1000 messages each)
./data-generator.sh

# Specify number of producers and messages per producer
./data-generator.sh 5 2000

# Specify key prefix, upper limit value, and number of different keys
./data-generator.sh 3 1000 user 15000 10

# print help message
./data-generator.sh -h

```

**Message Format**:

```php
<key>,<value>  e.g., user01,12345
```

- Keys are zero-padded automatically based on NUMBER_DIFFERENT_KEYS
- Total messages sent = NUM_PRODUCERS * NUM_MESSAGES

**Testing Tips**:

- Adjust NUM_PRODUCERS and NUM_MESSAGES to simulate different loads
- Change KEY_PREFIX and NUMBER_DIFFERENT_KEYS to test key distribution
- Use UPPER_LIMIT_VALUE to simulate different transaction amounts

### 2. Monitor Flink Job Processing

**Flink Web Dashboard**

Open:

👉 http://localhost:8081

You can inspect:

- Dataflow topology
- Operator throughput
- Checkpoints
- Backpressure
- Task metrics

**JobManager Logs** (job submission, scheduling, checkpoints):

```bash
docker logs jobmanager -f
```

**TaskManager Logs** (actual processing, parameter values, and message throughput):

```bash
docker logs taskmanager -f
```

### 3. Explore Iceberg Tables in MinIO

Open MinIO console:

👉 http://localhost:9001

Navigate to:

```bash
nessie-bucket/warehouse/
```

You will find:

- Iceberg `nessie-bucket/warehouse/db/transactions_*/metadata/` folder containing
  - Manifest files (Avro Format: Lists actual data files + stats for a snapshot)
  - Metadata files (JSON Format: Table-level info, snapshot pointers, history)
- Iceberg `nessie-bucket/warehouse/db/transactions_*/data/` folder containing
  - Parquet data files (enclosing the actual data)

### 4. Browse Nessie Catalog and Commit History

Open the Nessie UI:

👉 http://localhost:19120/tree/main

Here you can view:

- Branches and tags
- Commit history
- Iceberg table entries and their metadata locations

When selecting a table (e.g., ``main  nessie / db / transactions``), the UI shows something like:

```pgsql
Type: ICEBERG_TABLE
Metadata Location: s3://nessie-bucket/warehouse/db/transactions_<UUID>/metadata/00022-xxxx.metadata.json
```

Meaning:

- **ICEBERG_TABLE** — Nessie is tracking this entry as an Iceberg table.
- **Metadata Location** — Path to the current Iceberg metadata.json (schema, snapshot pointer, table properties).
- **UUID folder** — Each table has a unique UUID for stable, collision-free metadata storage.

<ins>Note</ins>: The UI only shows table references and commit history.
It does <ins>not</ins> display Iceberg snapshots, manifests, or data files.

### 5. View Dashboards in Streamlit

Navigate to:

👉 http://localhost:8501

The interface contains three main tabs.

#### **1. View Table Data**

Use this tab to visually explore historical table states stored in **Iceberg** and versioned by **Nessie**.

![View Table Data](assets/img/view_table_data.png)

**Select Branch**<br/>
Choose the Nessie branch whose Iceberg table history you want to browse.

**Select Commit**<br/>
After selecting a branch, the UI loads its commit log.
Each commit entry displays:

- Commit hash
- Timestamp
- Commit message
- Associated Iceberg metadata file path

Example commit:

```go
2eeaf25a | 2025-11-20 19:27:56 | Iceberg append against db.transactions
```

The selected commit shows:

- **Full commit hash**
- **Metadata file location**
- Confirmation that the Iceberg table was successfully loaded from this point in history

---

**Snapshots Viewer**<br/>
It lists all Iceberg snapshots available at that commit, including:

- snapshot_id
- timestamp
- manifest_list paths (S3 Lakehouse metadata)

Example:

```go
snapshot_id             timestamp              manifest_list
2949893722781396147    2025-11-20 18:30:57    s3://nessie-bucket/.../snap-2949893722781396147-1.avro
...
5834010589523058097    2025-11-20 19:27:56    s3://nessie-bucket/.../snap-5834010589523058097-1.avro
```

---

**Sample Data Preview**

The UI loads and displays sample Iceberg table data from the selected commit:

```yaml
key       value
user09    9203
user01    9529
user02    1046
user08    3873
...
```

This tab provides a full time-travel browsing experience:<br/>
**Choose branch → Choose commit → Explore snapshots → View table data.**

#### **2. Manage Branches**

This tab provides branch-level management and visibility into your Nessie catalog.
Use it to inspect branches, create new branches, merge branches, and browse commit histories.

![Manage Branches](assets/img/manage_branches.png)

---

**View Branch Info**<br/>
Displays metadata about the currently selected branch, including:

- Branch name
- Number of associated data rows
- Associated snapshot id
- Latest commit

Useful for understanding branch state before merges or time-travel queries.

---

**Create New Branch**<br/>
Create new Nessie branches directly from the UI.

- **Name of new branch**<br/> Enter a branch name and submit to create the branch at the current HEAD of the default base branch.

---

**Merge Branches**<br/>
Perform branch merges from the Streamlit interface.

Inputs:

- **Source branch** – the branch to merge from
- **Target branch** – the branch to merge into (e.g., ``main``)

After triggering the merge, Nessie applies the appropriate fast-forward or conflict-aware merge logic.

---

**Show Branch Commits**<br/>
Browse commit logs for any branch.

Inputs:

- **Choose branch**
- **Number of commits to display**

The resulting table includes:

- **Hash**
- **Commit Time**
- **Author**
- **Message**

Example:

```yaml
Hash      Commit Time                     Author   Message
6337a2f   2025-11-20 19:40:56+00:00        flink    Iceberg append against db.transactions
24244da   2025-11-20 19:30:56+00:00        flink    Iceberg append against db.transactions
2eeaf25   2025-11-20 19:27:56+00:00        flink    Iceberg append against db.transactions
2dbd12b   2025-11-20 19:20:56+00:00        flink    Iceberg append against db.transactions
fae03eb   2025-11-20 19:10:56+00:00        flink    Iceberg append against db.transactions
70b55bc   2025-11-20 19:00:56+00:00        flink    Iceberg append against db.transactions
...
cd13d22   2025-11-20 18:29:46+00:00        flink    Iceberg table created/registered with name db.transactions
e4c0031   2025-11-20 18:29:44+00:00        flink    create namespace db
```

The UI also includes a:

- **Show Commit Graph** button — triggers retrieval and rendering of the commits as a graph.

This tab provides a full Nessie branch workflow in the UI:<br/>
**inspect branch → create new → merge → view commit history**.

#### **3. View Alerts**

This tab provides visibility into alert messages generated across the Flink → Kafka → Iceberg → Nessie pipeline.
It depicts summary statistics derived from the raw alerts.

**Alerts (aggregated by key)**<br/>

![View Alerts](assets/img/view_alerts.png)

The UI computes and displays aggregated alert statistics.

- Reads messages from the Kafka topic ``alerts``
- Groups alerts by key (e.g. key can be userId)
- Displays alert counts per key in a table and chart

This makes it easy to identify:

- Keys generating the most alerts
- Potential anomalies or hotspots
- Behavioral patterns in your data pipeline

## 🛑 Stopping & Cleaning Up

Stop containers:

```bash
docker compose down
```

Stop and remove everything including volumes:

```bash
docker compose down -v
```

## 🗂️ Project Structure

```bash
demo-flink-kafka-iceberg-nessie/
├── assets/                 # Documentation resources (images, diagrams, etc.)
├── conf/                   # Flink configuration files
├── pipeline/               # Java sources for the Flink–Kafka–Iceberg–Nessie pipeline
├── scripts/                # Utility scripts (e.g., submit Flink jobs, create Kafka topics)
├── ui/                     # Streamlit UI (Python)
├── .env                    # Environment variables (e.g., MinIO credentials)
├── data-generator.sh       # Script to generate sample data events
├── docker-compose.yml      # Defines and orchestrates the service stack
└── README.md               # Project documentation
```

## 📚 Documentation

- Flink docs<br/>
  https://flink.apache.org/documentation/
- Kafka docs<br/>
  https://kafka.apache.org/documentation/
- Iceberg docs<br/>
  https://iceberg.apache.org/docs
- Nessie docs<br/>
  https://projectnessie.org
- Streamlit docs<br/>
  https://docs.streamlit.io

This project includes an end-to-end example of using all of them together.

## 🧠 Concepts

This demo illustrates a modern lakehouse architecture that combines **Flink** and **Kafka** for real-time data ingestion and processing, **Iceberg** for open table storage, and **Nessie** for Git-like **data versioning**. Users can perform **time-travel queries** on historical snapshots and leverage **isolated development branches** for experimentation without affecting production data. Designed for cloud object storage, the system efficiently manages both data and metadata, while **Streamlit** provides an interactive UI for exploring table contents, commit history, and alerts, enabling end-to-end visibility and reproducibility.

## Pros and Cons

### ✅ Pros

**Flink**

- Real-time processing with low latency and strong event-time semantics.
- Exactly-once guarantees when integrated properly with Kafka and Iceberg.
- Scalable & fault-tolerant via distributed checkpointing.

**Kafka**

- Durable, high-throughput ingestion layer suited for streaming workloads.
- Decouples producers/consumers, enabling flexible downstream processing.
- Replayability supports reprocessing and recovery scenarios.

**Iceberg**

- ACID transactions for structured data lakes.
- Schema evolution & partition evolution without table rewrites.
- Efficient querying via metadata, partition pruning, and hidden partitioning.
- Works seamlessly with engines like Flink, Spark, Trino, and Snowflake.

**Nessie**

- Git-like version control for data tables (branches, commits, merges).
- Enables safe experimentation, CI/CD for data, and isolated pipelines.
- Atomic operations and reproducibility across environments.

### ❌ Cons

**Flink**

- Operational complexity (state management, checkpoint tuning).
- Requires careful resource management to avoid backpressure.

**Kafka**

- Operational overhead with brokers, partitions, replication, and retention.
- Schema compatibility issues if not managed (e.g., with Schema Registry).

**Iceberg**

- Requires managing a catalog service (e.g., Nessie, Hive Metastore, Glue) for table metadata.
- Needs periodic maintenance operations (e.g., manifest rewriting, file compaction, data/metadata optimization), which introduce additional compute cost.
- Query performance varies based on the underlying object store (latency, consistency model, small-file behavior, etc.).

**Nessie**

- Additional architectural component to operate and maintain.
- Branching/merging patterns require governance and process discipline.
- Some tools/engines may have partial or evolving support.


## 🙌 Acknowledgements

This demo is powered by:

- Apache Iceberg
- Project Nessie
- Apache Kafka
- Apache Flink
- MinIO
- Streamlit
