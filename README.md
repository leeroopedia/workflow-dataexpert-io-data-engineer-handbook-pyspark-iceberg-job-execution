# PySpark Iceberg Job Execution

> Run PySpark transformation jobs (SCD Type 2, aggregation, graph vertices) against Apache Iceberg tables in a Dockerized Spark cluster.

## Overview

### What is this?

A set of PySpark data transformation jobs that read from Apache Iceberg tables, apply SQL-based transformations, and write results back to Iceberg. The jobs run inside a Docker Compose stack that bundles Spark, Iceberg, and MinIO (S3-compatible object storage) so you can work with production-grade table formats on your local machine.

### Why use this?

Data engineers frequently need to transform structured data at scale using distributed processing frameworks. Setting up Spark with Iceberg manually involves multiple moving parts — catalog configuration, object storage, and table format management. This workflow provides a ready-to-run environment and demonstrates three core transformation patterns commonly encountered in data engineering work.

### When to use this?

Use this workflow when you want to:
- Learn how PySpark interacts with Apache Iceberg tables
- Practice SCD Type 2 change-tracking patterns at scale
- Run distributed SQL transformations in a local Docker environment
- Explore graph vertex generation from relational data

**Example use cases:**
- Processing player season data to track scoring class changes over time (SCD Type 2)
- Aggregating monthly website hit arrays into per-day summary metrics
- Generating graph vertex records from team dimension tables

---

## Quick Start

### Prerequisites

- Python 3.10+
- Docker and Docker Compose
- Java 8 or 11 (required by PySpark)

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-dataexpert-io-data-engineer-handbook-pyspark-iceberg-job-execution.git
cd workflow-dataexpert-io-data-engineer-handbook-pyspark-iceberg-job-execution
pip install -r requirements.txt
```

### Launch the Spark Environment

```bash
make up
# Or directly:
docker compose -f infrastructure/docker-compose.yaml up -d
```

This starts:
- **Spark + Jupyter** at `localhost:8888` (notebook interface) and `localhost:8080` (Spark UI)
- **Iceberg REST catalog** at `localhost:8181`
- **MinIO** (S3 storage) at `localhost:9000` (API) and `localhost:9001` (console)

### Run a Single Job

```bash
python scripts/run_job.py players_scd
python scripts/run_job.py monthly_user_site_hits --date-partition 2023-01-01
python scripts/run_job.py team_vertex
```

### Run All Jobs

```bash
python scripts/run_all_jobs.py
# Or:
make run-all
```

---

## Project Structure

```
workflow-dataexpert-io-data-engineer-handbook-pyspark-iceberg-job-execution/
├── README.md
├── requirements.txt
├── Makefile
├── .gitignore
├── config/
│   └── pipeline_config.yaml        # Default job parameters
├── infrastructure/
│   └── docker-compose.yaml         # Spark + Iceberg + MinIO stack
├── src/
│   ├── __init__.py
│   ├── jobs/
│   │   ├── __init__.py
│   │   ├── players_scd_job.py      # SCD Type 2 transformation
│   │   ├── monthly_user_site_hits_job.py  # Monthly aggregation
│   │   └── team_vertex_job.py      # Graph vertex generation
│   └── utils/
│       ├── __init__.py
│       └── spark_session.py        # SparkSession factory
├── scripts/
│   ├── run_job.py                  # Run a single job by name
│   └── run_all_jobs.py             # Run all jobs in sequence
└── tests/
    ├── __init__.py
    ├── conftest.py                 # Shared SparkSession fixture
    ├── test_players_scd.py
    ├── test_monthly_user_site_hits.py
    └── test_team_vertex.py
```

**Why this structure?** The project follows a data pipeline layout separating concerns by responsibility:
- `src/jobs/` — Pure transformation logic (no I/O orchestration), making each job independently testable.
- `src/utils/` — Shared infrastructure like SparkSession creation.
- `scripts/` — Entry points that wire jobs to table I/O.
- `infrastructure/` — Docker stack kept separate from application code.
- `tests/` — One test file per job, using a shared SparkSession fixture.

---

## Configuration

### Pipeline Config (`config/pipeline_config.yaml`)

| Parameter | Description | Default |
|-----------|-------------|---------|
| `spark.master` | Spark master URL | `local` |
| `spark.app_name` | Application name in Spark UI | `pyspark_iceberg_job` |
| `spark.iceberg_catalog_uri` | Iceberg REST catalog URI | `null` |
| `jobs.players_scd.source_table` | Input table for SCD job | `players` |
| `jobs.players_scd.target_table` | Output table for SCD job | `players_scd` |
| `jobs.monthly_user_site_hits.date_partition` | Date partition to process | `2023-01-01` |
| `jobs.team_vertex.source_table` | Input table for vertex job | `teams` |
| `jobs.team_vertex.target_table` | Output table for vertex job | `team_vertex` |

### Command-line Arguments

All configuration can be overridden via CLI flags on `scripts/run_job.py`:

```bash
python scripts/run_job.py players_scd --master spark://host:7077 --iceberg-catalog http://rest:8181
```

---

## Detailed Usage

### Transformation Jobs

#### 1. Player SCD Type 2 (`players_scd`)

Tracks scoring class changes across player seasons using window functions (`LAG`, `SUM` with `CASE`). Consecutive seasons with the same scoring class are grouped into a single record with `start_date` and `end_date`.

```bash
python scripts/run_job.py players_scd
```

**Input schema:** `player_name`, `current_season`, `scoring_class`
**Output schema:** `player_name`, `scoring_class`, `start_date`, `end_date`

#### 2. Monthly User Site Hits (`monthly_user_site_hits`)

Aggregates per-user hit arrays into daily totals (first three days of each month) for a given date partition. Uses `COALESCE` and the `get` array function for safe element access.

```bash
python scripts/run_job.py monthly_user_site_hits --date-partition 2023-01-01
```

**Input schema:** `month_start`, `hit_array` (ARRAY<INT>), `date_partition`
**Output schema:** `month_start`, `num_hits_first_day`, `num_hits_second_day`, `num_hits_third_day`

#### 3. Team Vertex (`team_vertex`)

Generates deduplicated graph vertices from team dimension data. Each vertex includes an identifier, a type label, and a properties map for use in graph analytics.

```bash
python scripts/run_job.py team_vertex
```

**Input schema:** `team_id`, `abbreviation`, `nickname`, `city`, `arena`, `yearfounded`
**Output schema:** `identifier`, `type`, `properties` (MAP<STRING, STRING>)

### Docker Services

| Service | Port | Purpose |
|---------|------|---------|
| `spark-iceberg` | 8888 | Jupyter Notebook |
| `spark-iceberg` | 8080 | Spark Master UI |
| `rest` | 8181 | Iceberg REST Catalog |
| `minio` | 9000 | S3-compatible API |
| `minio` | 9001 | MinIO Console |

---

## Development

### Running Tests

```bash
python -m pytest tests/ -v
# Or:
make test
```

Tests use [chispa](https://github.com/MrPowers/chispa) for DataFrame equality assertions and a session-scoped SparkSession fixture to avoid repeated JVM startups.

### Stopping the Docker Stack

```bash
make down
```

---

## References

- [DataExpert.io Data Engineer Handbook](https://github.com/DataExpert-io/data-engineer-handbook) — Source repository
- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [Apache Iceberg Documentation](https://iceberg.apache.org/docs/latest/)
- [chispa — PySpark DataFrame Testing](https://github.com/MrPowers/chispa)

---

## License

This project is for educational purposes, based on the [DataExpert.io Data Engineer Handbook](https://github.com/DataExpert-io/data-engineer-handbook).
