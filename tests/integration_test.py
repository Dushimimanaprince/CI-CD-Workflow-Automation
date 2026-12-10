import os
import sys
import time
from pathlib import Path

import psycopg2
import requests


from dotenv import load_dotenv
from minio import Minio

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from data_generator.generate import (  # noqa: E402
    build_customers,
    build_row,
    make_dirty,
    upload,
)

load_dotenv()

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
AIRFLOW_URL = os.getenv("AIRFLOW_URL", "http://localhost:8080")
METABASE_URL = os.getenv("METABASE_URL", "http://localhost:3000")
DAG_ID = "sales_pipeline"


def step(message):
    print(f"\n==> {message}", flush=True)


def fail(message):
    print(f"FAILED: {message}", file=sys.stderr, flush=True)
    sys.exit(1)


def wait_until(check, timeout, what, interval=5):
    deadline = time.time() + timeout
    while time.time() < deadline:
        result = check()
        if result:
            return result
        time.sleep(interval)
    fail(f"timed out after {timeout}s waiting for {what}")


def check_minio_ingestion():
    step("MinIO: upload a generated CSV")
    customers = build_customers()
    rows = make_dirty([build_row(customers) for _ in range(100)])
    object_name = upload(rows, MINIO_ENDPOINT)

    client = Minio(
        MINIO_ENDPOINT,
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=False,
    )
    names = [o.object_name for o in client.list_objects(os.environ["MINIO_BUCKET"])]
    if object_name not in names:
        fail(f"{object_name} not found in bucket")
    print(f"OK: {object_name} is in the bucket")
    return object_name


def main():
    check_minio_ingestion()
    print("\nAll checks passed")


def airflow_request(method, path, **kwargs):
    return requests.request(
        method,
        f"{AIRFLOW_URL}/api/v1{path}",
        auth=(os.environ["AIRFLOW_ADMIN_USER"], os.environ["AIRFLOW_ADMIN_PASSWORD"]),
        timeout=30,
        **kwargs,
    )


def query_one(sql, params=()):
    conn = psycopg2.connect(
        host=POSTGRES_HOST,
        port=5432,
        dbname=os.environ["WAREHOUSE_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchone()
    finally:
        conn.close()


def check_airflow_run():
    step("Airflow: trigger the DAG and wait for it to finish")

    def dag_ready():
        try:
            return airflow_request("GET", f"/dags/{DAG_ID}").ok
        except requests.RequestException:
            return False

    wait_until(dag_ready, 180, "the Airflow API and the DAG")

    airflow_request("PATCH", f"/dags/{DAG_ID}", json={"is_paused": False}).raise_for_status()
    response = airflow_request("POST", f"/dags/{DAG_ID}/dagRuns", json={})
    response.raise_for_status()
    run_id = response.json()["dag_run_id"]
    print(f"Triggered {run_id}")

    def run_finished():
        state = airflow_request("GET", f"/dags/{DAG_ID}/dagRuns/{run_id}").json()["state"]
        return state if state in ("success", "failed") else None

    state = wait_until(run_finished, 300, "the DAG run to finish")
    if state != "success":
        fail(f"DAG run {run_id} ended as {state}")
    print(f"OK: DAG run {run_id} succeeded")


def check_postgres_load(object_name):
    step("PostgreSQL: file recorded and rows loaded")

    def recorded():
        return query_one(
            "SELECT row_count FROM processed_files WHERE file_name = %s", (object_name,)
        )

    recorded_rows = wait_until(recorded, 120, f"{object_name} in processed_files")[0]
    sales_rows = query_one(
        "SELECT count(*) FROM sales WHERE source_file = %s", (object_name,)
    )[0]
    if sales_rows == 0 or sales_rows != recorded_rows:
        fail(f"expected {recorded_rows} rows in sales, found {sales_rows}")
    print(f"OK: {sales_rows} rows from {object_name} are in sales")


def metabase_login():
    def healthy():
        try:
            response = requests.get(f"{METABASE_URL}/api/health", timeout=10)
            return response.json().get("status") == "ok"
        except (requests.RequestException, ValueError):
            return False

    wait_until(healthy, 300, "Metabase to be healthy")

    email = os.environ["METABASE_ADMIN_EMAIL"]
    password = os.environ["METABASE_ADMIN_PASSWORD"]
    props = requests.get(f"{METABASE_URL}/api/session/properties", timeout=30).json()
    token = props.get("setup-token")

    if token:
        payload = {
            "token": token,
            "user": {
                "first_name": "CI",
                "last_name": "Test",
                "email": email,
                "password": password,
            },
            "prefs": {"site_name": "CI", "site_locale": "en", "allow_tracking": False},
        }
        response = requests.post(f"{METABASE_URL}/api/setup", json=payload, timeout=60)
    else:
        response = requests.post(
            f"{METABASE_URL}/api/session",
            json={"username": email, "password": password},
            timeout=30,
        )
    if not response.ok:
        fail(f"Metabase login failed: {response.status_code} {response.text}")
    return {"X-Metabase-Session": response.json()["id"]}


def metabase_warehouse_id(headers):
    response = requests.get(f"{METABASE_URL}/api/database", headers=headers, timeout=30)
    response.raise_for_status()
    body = response.json()
    databases = body["data"] if isinstance(body, dict) else body
    for database in databases:
        details = database.get("details") or {}
        is_postgres = database.get("engine") == "postgres"
        if is_postgres and details.get("dbname") == os.environ["WAREHOUSE_DB"]:
            return database["id"]
    payload = {
        "engine": "postgres",
        "name": "Warehouse",
        "details": {
            "host": "postgres",
            "port": 5432,
            "dbname": os.environ["WAREHOUSE_DB"],
            "user": os.environ["POSTGRES_USER"],
            "password": os.environ["POSTGRES_PASSWORD"],
            "ssl": False,
        },
    }
    response = requests.post(
        f"{METABASE_URL}/api/database", headers=headers, json=payload, timeout=60
    )
    if not response.ok:
        fail(f"Could not add the warehouse to Metabase: {response.text}")
    return response.json()["id"]


def check_metabase_api():
    step("Metabase: query the warehouse through its API")
    headers = metabase_login()
    database_id = metabase_warehouse_id(headers)

    query = {
        "database": database_id,
        "type": "native",
        "native": {"query": "SELECT count(*) FROM sales"},
    }
    response = requests.post(
        f"{METABASE_URL}/api/dataset", headers=headers, json=query, timeout=60
    )
    response.raise_for_status()
    body = response.json()
    if body.get("status") != "completed":
        fail(f"Metabase query failed: {body.get('error')}")

    metabase_count = body["data"]["rows"][0][0]
    postgres_count = query_one("SELECT count(*) FROM sales")[0]
    if metabase_count == 0 or metabase_count != postgres_count:
        fail(f"Metabase sees {metabase_count} rows, PostgreSQL has {postgres_count}")
    print(f"OK: Metabase and PostgreSQL both report {metabase_count} rows")


def main():
    object_name = check_minio_ingestion()
    check_airflow_run()
    check_postgres_load(object_name)
    check_metabase_api()
    print("\nAll checks passed")


if __name__ == "__main__":
    main()
