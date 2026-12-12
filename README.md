# Mini Data Platform (Dockerized)

[![CI/CD](https://github.com/Dushimimanaprince/CI-CD-Workflow-Automation/actions/workflows/main.yml/badge.svg)](https://github.com/Dushimimanaprince/CI-CD-Workflow-Automation/actions/workflows/main.yml)

An end-to-end data platform that runs entirely in Docker Compose. Raw files are collected in object storage, cleaned and loaded by an orchestrated pipeline, stored in a relational database, and visualized in a BI dashboard. A GitHub Actions workflow lints, builds, deploys and validates the whole data flow on every push.

## Contents

- [Architecture](#architecture)
- [Getting started](#getting-started)
- [The pipeline](#the-pipeline)
- [Dashboard](#dashboard)
- [CI/CD and integration tests](#cicd-and-integration-tests)
- [Configuration](#configuration)
- [Repository structure](#repository-structure)
- [Design decisions](#design-decisions)
- [Troubleshooting](#troubleshooting)

## Architecture

```text
 Data generator ──> MinIO ──> Airflow DAG ──> PostgreSQL ──> Metabase
 (synthetic CSV)   (raw files) (detect, clean, (warehouse)   (dashboards)
                                 load)
```

| Service | Technology | Purpose | URL |
| :--- | :--- | :--- | :--- |
| Storage | MinIO | S3-compatible object storage for raw CSV files | API `localhost:9000`, console `localhost:9001` |
| Processing | Apache Airflow | Orchestrates the detect, clean and load pipeline | `localhost:8080` |
| Database | PostgreSQL | `warehouse` (clean sales data) plus the `airflow` and `metabase` metadata databases | `localhost:5432` |
| Dashboards | Metabase | Charts and KPIs on top of the warehouse | `localhost:3000` |

All services share one bridge network (`platform`) and use named volumes, so data survives restarts. Inside the network, services reach each other by service name (`postgres`, `minio`, ...).

Only the Airflow image is built from this repo (`config/airflow/Dockerfile`, which adds the MinIO Python client). Postgres, MinIO and Metabase run stock images that are pulled.

**Three databases in one Postgres instance:**

| Database | Holds |
| :--- | :--- |
| `warehouse` | The business data: the `sales` and `processed_files` tables |
| `airflow` | Airflow's own metadata (DAG runs, task states, users) |
| `metabase` | Metabase's own data (dashboards, saved questions, users) |

## Getting started

### Prerequisites

- Docker with Docker Compose
- Python 3.12 (optional, only to run the generator without Docker)

### 1. Configure and start

```bash
cp .env.example .env
docker compose up -d --build
docker compose ps
```

All values in `.env.example` work as they are. Change the passwords in `.env` if you like, but avoid `$`, `#`, spaces and quotes in values.

### 2. Generate data

The generator creates a CSV of synthetic sales orders and uploads it to the `raw-sales` bucket in MinIO. Each run uploads a new file.

```bash
pip install -r data_generator/requirements.txt
python data_generator/generate.py            # --rows N to change the size (default 200)
```

Without a local Python install, run it in a container on the platform network:

```bash
docker run --rm --network mini-data-platform_platform --env-file .env \
  -v "$PWD/data_generator:/app" -w /app python:3.12-slim \
  sh -c "pip install -q -r requirements.txt && python generate.py --endpoint minio:9000"
```

On Windows PowerShell, use `${PWD}` instead of `$PWD`.

### 3. Run the pipeline

Open Airflow at `http://localhost:8080` and log in with `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`. The `sales_pipeline` DAG is created unpaused, so it runs every 5 minutes on its own, and you can also trigger it manually in the UI. If it shows as paused (for example on a database created before this setting), unpause it:

```bash
docker compose exec airflow airflow dags unpause sales_pipeline
```

Check the result:

```bash
docker compose exec postgres psql -U platform -d warehouse -c "SELECT count(*) FROM sales;"
```

(Replace `platform` with your `POSTGRES_USER` if you changed it.)

### 4. Open the dashboard

Open `http://localhost:3000`, create an admin account, and add a PostgreSQL database:

| Field | Value |
| :--- | :--- |
| Host | `postgres` |
| Port | `5432` |
| Database name | `warehouse` |
| Username / password | `POSTGRES_USER` / `POSTGRES_PASSWORD` from `.env` |

The host is `postgres`, not `localhost`, because Metabase connects from inside the Docker network.

Then build the dashboard described in [Dashboard](#dashboard). It is not created automatically.

## The pipeline

The `sales_pipeline` DAG (`dags/sales_pipeline.py`) has three tasks:

1. **detect_new_files**: lists the CSV files in the bucket and compares them with the `processed_files` table. If nothing is new, the run is skipped.
2. **clean_and_transform**: cleans each new file with pandas and writes the result to a temporary folder.
3. **load_to_postgres**: inserts the cleaned rows into `sales` and records the file in `processed_files`, in a single transaction.

### Data cleaning rules

The generator injects realistic problems on purpose. The DAG fixes each one:

| Problem in the raw file | What the DAG does |
| :--- | :--- |
| Duplicate orders | Keeps one row per `order_id` |
| Mixed case and extra spaces (`"  RWANDA "`, `laptop`) | Trims and title-cases text columns |
| Missing customer name, country, product or category | Replaces with `Unknown` |
| Quantity or unit price that is 0 or negative | Drops the row |
| Missing `order_id`, `customer_id`, date, quantity or price, or unparseable numbers and dates | Drops the row |
| No order total | Adds `total_amount = quantity * unit_price` |

Whole files are handled too. A file where every row is invalid is recorded in `processed_files` with `row_count` 0, so it is not reprocessed. A file that cannot be read or is missing required columns is logged as `Skipping <file>` in the task log and skipped; the other files in the same run are still loaded. A skipped file is not recorded, so it is retried on every run.

### Data model

`sales` (one row per order):

| Column | Type |
| :--- | :--- |
| `order_id` (primary key) | TEXT |
| `order_date` | DATE |
| `customer_id`, `customer_name`, `country` | TEXT |
| `product`, `category` | TEXT |
| `quantity` | INT |
| `unit_price` | NUMERIC(10, 2) |
| `total_amount` | NUMERIC(12, 2) |
| `source_file` | TEXT |

`processed_files` records `file_name` (primary key), `row_count` and `processed_at`.

## Dashboard

![Sales Overview dashboard](screenshots/metabase-dashboard.png)

The **Sales Overview** dashboard has three KPI cards and four charts, all built on the `sales` table. It is not created automatically: after the first pipeline run, create each question in Metabase (**New → Question**, database `warehouse`, table `Sales`), save it, and add it to a new dashboard.

| Card | Type | Question |
| :--- | :--- | :--- |
| Total Revenue | Number | Sum of `total_amount` |
| Total Orders | Number | Count of rows |
| Average Order Value | Number | Average of `total_amount` |
| Revenue per Day | Area | Sum of `total_amount` by `order_date` (day) |
| Revenue by Category | Donut | Sum of `total_amount` by `category` |
| Revenue by Product | Bar (horizontal) | Sum of `total_amount` by `product` |
| Revenue by Country | Bar | Sum of `total_amount` by `country` |

Metabase stores only the chart definitions. Every time the dashboard is opened it queries `warehouse` live, so new data shows up after a refresh.

## CI/CD and integration tests

`.github/workflows/main.yml` has two jobs:

| Job | Runs on | What it does |
| :--- | :--- | :--- |
| `ci` | every push and pull request | Lints the Airflow Dockerfile (hadolint) and the Python code (flake8), validates the compose file, builds the Airflow image and pulls the other service images |
| `deploy-and-test` | pushes to `main` (environment `test`) | Starts the whole stack with Docker Compose, then runs the integration test |

The `test` environment is a GitHub Actions environment. The stack is deployed on the job's runner, a fresh virtual machine that is destroyed when the job ends, so every run is a clean deployment of the whole platform.

![GitHub Actions run](screenshots/github-actions-run.png)

`tests/integration_test.py` validates the whole data flow:

1. **MinIO:** generates a CSV, uploads it and checks that it is in the bucket.
2. **Airflow:** triggers the DAG through the REST API and waits for a successful run.
3. **PostgreSQL:** checks that the file is recorded in `processed_files` and that its rows are in `sales`.
4. **Metabase API:** runs a query through Metabase and checks that it returns the same row count as PostgreSQL. On a fresh instance the test creates the admin account itself.

Run it locally against a running stack:

```bash
docker run --rm --network mini-data-platform_platform --env-file .env \
  -e MINIO_ENDPOINT=minio:9000 -e POSTGRES_HOST=postgres \
  -e AIRFLOW_URL=http://airflow:8080 -e METABASE_URL=http://metabase:3000 \
  -v "$PWD:/app" -w /app python:3.12-slim \
  sh -c "pip install -q -r data_generator/requirements.txt requests psycopg2-binary && python tests/integration_test.py"
```

Locally, `METABASE_ADMIN_EMAIL` and `METABASE_ADMIN_PASSWORD` in `.env` must match your Metabase admin account.

Run the same lint checks as CI:

```bash
docker run --rm -v "$PWD:/app" -w /app python:3.12-slim \
  sh -c "pip install -q flake8 && flake8 --max-line-length=100 dags data_generator tests"
```

## Configuration

Everything is configured through `.env` (copy it from `.env.example`):

| Variable | Used for |
| :--- | :--- |
| `POSTGRES_USER`, `POSTGRES_PASSWORD` | Postgres login, shared by Airflow and Metabase |
| `WAREHOUSE_DB` | Name of the warehouse database |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` | MinIO login (password needs 8+ characters) |
| `MINIO_BUCKET` | Bucket that receives the raw CSV files |
| `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` | Airflow web login and REST API |
| `AIRFLOW_SECRET_KEY` | Airflow webserver secret (keep it stable) |
| `METABASE_ADMIN_EMAIL`, `METABASE_ADMIN_PASSWORD` | Metabase admin used by the integration test |

`.env` is git-ignored and never committed.

## Repository structure

```text
├── dags/                # Airflow DAG definitions
├── data_generator/      # Python scripts for synthetic data
├── tests/               # End-to-end integration test
├── screenshots/         # Images used in this README
├── docker-compose.yml   # Platform orchestration
├── config/              # Postgres init script and Airflow Dockerfile
├── .github/workflows/   # CI/CD pipeline
├── .gitignore           # Excluding volumes, logs, and .env
└── README.md            # Setup instructions and documentation
```

## Design decisions

- **Idempotent loading.** `order_id` is the primary key and inserts use `ON CONFLICT DO NOTHING`, so reprocessing a file never creates duplicates. The rows and the `processed_files` entry are written in one transaction, so a failed load leaves no half-loaded file.
- **One run at a time.** The DAG uses `max_active_runs=1`. Without it, a scheduled run and a manual run could create the tables or process the same file at the same instant, which caused a real race condition in CI.
- **Healthchecks before dependants.** Airflow and Metabase wait for Postgres (and MinIO) to be healthy, not just started.
- **Deploy and test in one job.** The runner and its containers disappear when a job ends, so the data flow test must run in the same job that starts the stack.
- **Pinned versions.** Airflow, Metabase and MinIO are pinned in the Dockerfile and `docker-compose.yml` for reproducible builds.
- **Cleaned data is handed between tasks as files** in the container's `/tmp`. That works because Airflow runs with `LocalExecutor` (one container). With several workers, a shared volume or MinIO would be needed.
- **Retries and bad files.** Tasks retry once after 30 seconds (`retries=1`, `retry_delay`). A file that cannot be cleaned is logged and skipped instead of failing the whole run.
- **Fail fast on startup.** The Airflow container stops if the database migration fails, instead of running on a broken metadata database. The only ignored error is "admin already exists" on restarts.

## Troubleshooting

| Problem | Fix |
| :--- | :--- |
| `failed to connect to the docker API` | The Docker engine is not running. Start it (`docker desktop start`) and retry. |
| `pull access denied for minio/minio` | MinIO removed its official images from Docker Hub and Quay in 2026. This project uses a pinned third-party mirror (`dappros/minio`), fine for a lab but not for production. |
| `airflow` / `metabase` databases missing | The Postgres init script runs only on an empty volume. Reset with `docker compose down -v` and start again. |
| Changed a password in `.env` but nothing changed | Postgres and MinIO create their users on the first start only. Reset the volumes with `docker compose down -v`. |
| DAG does not appear in Airflow | Run `docker compose exec airflow airflow dags reserialize`, or check for errors with `docker compose logs airflow`. |
| Airflow REST API returns 401 | Recreate the container so it picks up the auth setting: `docker compose up -d airflow`. |
| Metabase cannot connect to the database | Use host `postgres`, not `localhost`. |
| Metabase login fails in the integration test | `METABASE_ADMIN_EMAIL` / `METABASE_ADMIN_PASSWORD` in `.env` must match your Metabase account. No quotes around the values. |

To stop everything and delete all data: `docker compose down -v`.