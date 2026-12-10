# Mini Data Platform (Dockerized)

An end-to-end data platform that runs entirely in Docker Compose: raw files are collected in object storage, cleaned and transformed by an orchestrated pipeline, stored in a relational database, and visualized in a BI dashboard. A GitHub Actions workflow lints, builds, deploys and validates the whole data flow on every push.

## Architecture

```text
Data generator ──> MinIO ──> Airflow DAG ──> PostgreSQL ──> Metabase
 (synthetic CSV)  (raw files)  (clean + load)  (warehouse)   (dashboards)
```

| Service | Technology | Purpose | URL |
| :--- | :--- | :--- | :--- |
| Storage | MinIO | S3-compatible storage for raw CSV files | API `localhost:9000`, console `localhost:9001` |
| Processing | Apache Airflow | Orchestrates the cleaning and loading pipeline | `localhost:8080` |
| Database | PostgreSQL | `warehouse` (sales data), plus `airflow` and `metabase` metadata databases | `localhost:5432` |
| Dashboards | Metabase | Charts and KPIs on top of the warehouse | `localhost:3000` |

All services share one Docker bridge network (`platform`) and use named volumes, so data survives restarts.

## Getting started

### Prerequisites

- Docker with Docker Compose
- Python 3.12 (optional, only to run the data generator without Docker)

### 1. Configure and start the platform

```bash
cp .env.example .env
docker compose up -d --build
docker compose ps
```

Edit `.env` first if you want your own passwords. All values are placeholders that work as they are. Avoid `$`, `#`, spaces and quotes in values.

### 2. Generate data

The generator creates a CSV of synthetic sales orders (with a few duplicates, missing values and invalid rows on purpose) and uploads it to the `raw-sales` bucket in MinIO.

```bash
pip install -r data_generator/requirements.txt
python data_generator/generate.py
```

Without a local Python install, run it in a container on the platform network:

```bash
docker run --rm --network mini-data-platform_platform --env-file .env \
  -v "$PWD/data_generator:/app" -w /app python:3.12-slim \
  sh -c "pip install -q -r requirements.txt && python generate.py --endpoint minio:9000"
```

Each run uploads a new file. Use `--rows N` to change the number of rows (default 200).

### 3. Run the pipeline

Log in to Airflow at `http://localhost:8080` with `AIRFLOW_ADMIN_USER` and `AIRFLOW_ADMIN_PASSWORD` from `.env`, and unpause the `sales_pipeline` DAG (or run `docker compose exec airflow airflow dags unpause sales_pipeline`). It runs every 5 minutes and can also be triggered manually.

### 4. Open the dashboard

Open `http://localhost:3000`, create an admin account, and add a PostgreSQL database with:

| Field | Value |
| :--- | :--- |
| Host | `postgres` |
| Port | `5432` |
| Database name | `warehouse` |
| Username / password | `POSTGRES_USER` / `POSTGRES_PASSWORD` from `.env` |

The host is `postgres`, not `localhost`, because Metabase connects from inside the Docker network.

## The pipeline

The `sales_pipeline` DAG (`dags/sales_pipeline.py`) has three tasks:

1. **detect_new_files**: lists the CSV files in the MinIO bucket and compares them with the `processed_files` table. If nothing is new, the run is skipped.
2. **clean_and_transform**: removes duplicate orders, standardizes text, fills missing names and countries with `Unknown`, drops invalid rows (quantity of 0 or less), parses dates and adds `total_amount = quantity * unit_price`.
3. **load_to_postgres**: inserts the cleaned rows into `sales` and records the file in `processed_files`, in a single transaction. Inserts use `ON CONFLICT DO NOTHING`, so reprocessing a file never creates duplicates.

## Dashboard

![Sales Overview dashboard](screenshots/metabase-dashboard.png)

The **Sales Overview** dashboard shows total revenue, total orders, average order value, revenue per day, top products, revenue by country and revenue by category.

## CI/CD

`.github/workflows/main.yml` has two jobs:

- **ci** (every push and pull request): lints the Airflow Dockerfile (hadolint) and the Python code (flake8), validates the compose file, builds the Airflow image and pulls the other service images.
- **deploy-and-test** (pushes to `main`, runs in the `test` environment): starts the full stack with Docker Compose, then runs `tests/integration_test.py`.

The integration test validates the whole data flow:

1. **MinIO:** generates and uploads a CSV.
2. **Airflow:** triggers the DAG and waits for a successful run.
3. **PostgreSQL:** checks that the file is recorded and its rows are in `sales`.
4. **Metabase API:** runs a query through Metabase and checks that it returns the same row count as PostgreSQL.

To run the test locally against a running stack:

```bash
docker run --rm --network mini-data-platform_platform --env-file .env \
  -e MINIO_ENDPOINT=minio:9000 -e POSTGRES_HOST=postgres \
  -e AIRFLOW_URL=http://airflow:8080 -e METABASE_URL=http://metabase:3000 \
  -v "$PWD:/app" -w /app python:3.12-slim \
  sh -c "pip install -q -r data_generator/requirements.txt requests psycopg2-binary && python tests/integration_test.py"
```

`METABASE_ADMIN_EMAIL` and `METABASE_ADMIN_PASSWORD` in `.env` must match your Metabase admin account locally. In CI, the test creates that account itself.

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

## Notes

- **MinIO image:** MinIO removed its official images from Docker Hub and Quay in 2026, so `minio/minio` no longer pulls. This project uses a pinned, third-party mirror of the last community release (`dappros/minio`). It is fine for a local lab but should be replaced before any real deployment.
- **Pinned versions:** Airflow (`2.10.5`) and Metabase (`v0.64.1`) are pinned for reproducible builds.
- **Reset everything:** `docker compose down -v` stops the stack and deletes all volumes, including the databases.