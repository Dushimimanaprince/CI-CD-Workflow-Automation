import io
import logging
import os
from datetime import datetime, timedelta

import pandas as pd
from airflow.decorators import dag, task
from minio import Minio
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from airflow.exceptions import AirflowSkipException

BUCKET = os.environ["MINIO_BUCKET"]
CLEAN_DIR = "/tmp/cleaned"
log = logging.getLogger("airflow.task")

CREATE_PROCESSED_FILES = """
CREATE TABLE IF NOT EXISTS processed_files (
    file_name TEXT PRIMARY KEY,
    row_count INT,
    processed_at TIMESTAMP DEFAULT NOW()
)
"""

CREATE_SALES = """
CREATE TABLE IF NOT EXISTS sales (
    order_id TEXT PRIMARY KEY,
    order_date DATE,
    customer_id TEXT,
    customer_name TEXT,
    country TEXT,
    product TEXT,
    category TEXT,
    quantity INT,
    unit_price NUMERIC(10, 2),
    total_amount NUMERIC(12, 2),
    source_file TEXT
)
"""

INSERT_SALES = """
INSERT INTO sales (
    order_id, order_date, customer_id, customer_name, country,
    product, category, quantity, unit_price, total_amount, source_file
) VALUES (
    :order_id, :order_date, :customer_id, :customer_name, :country,
    :product, :category, :quantity, :unit_price, :total_amount, :source_file
)
ON CONFLICT (order_id) DO NOTHING
"""

INSERT_PROCESSED = """
INSERT INTO processed_files (file_name, row_count)
VALUES (:file_name, :row_count)
ON CONFLICT (file_name) DO NOTHING
"""


def get_minio():
    return Minio(
        os.environ["MINIO_ENDPOINT"],
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=False,
    )


def get_engine():
    url = URL.create(
        "postgresql+psycopg2",
        username=os.environ["WAREHOUSE_USER"],
        password=os.environ["WAREHOUSE_PASSWORD"],
        host=os.environ["WAREHOUSE_HOST"],
        port=int(os.environ["WAREHOUSE_PORT"]),
        database=os.environ["WAREHOUSE_DB"],
    )
    return create_engine(url)


def init_tables(engine):
    with engine.begin() as conn:
        conn.execute(text(CREATE_PROCESSED_FILES))
        conn.execute(text(CREATE_SALES))


def clean_sales(df, source_file):
    df = df.drop_duplicates(subset="order_id").copy()

    for col in ["customer_name", "country", "product", "category"]:
        df[col] = df[col].fillna("").astype(str).str.strip().str.title()
        df[col] = df[col].replace("", "Unknown")

    df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce")
    df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce")
    df["order_date"] = pd.to_datetime(df["order_date"], errors="coerce").dt.date

    df = df.dropna(
        subset=["order_id", "customer_id", "order_date", "quantity", "unit_price"]
    )
    df = df[(df["quantity"] > 0) & (df["unit_price"] > 0)].copy()

    df["customer_id"] = df["customer_id"].astype(str).str.strip().str.upper()
    df["quantity"] = df["quantity"].astype(int)
    df["total_amount"] = (df["quantity"] * df["unit_price"]).round(2)
    df["source_file"] = source_file
    return df


@dag(
    dag_id="sales_pipeline",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["sales"],
)
def sales_pipeline():
    @task
    def detect_new_files():
        engine = get_engine()
        init_tables(engine)

        client = get_minio()
        in_bucket = {
            obj.object_name
            for obj in client.list_objects(BUCKET)
            if obj.object_name.endswith(".csv")
        }

        with engine.connect() as conn:
            rows = conn.execute(text("SELECT file_name FROM processed_files"))
            processed = {row[0] for row in rows}

        new_files = sorted(in_bucket - processed)
        if not new_files:
            raise AirflowSkipException("No new files")
        return new_files

    @task
    def clean_and_transform(file_names):
        client = get_minio()
        os.makedirs(CLEAN_DIR, exist_ok=True)
        cleaned = []
        for name in file_names:
            try:
                response = client.get_object(BUCKET, name)
                try:
                    raw = pd.read_csv(io.BytesIO(response.read()))
                finally:
                    response.close()
                    response.release_conn()
                df = clean_sales(raw, name)
            except Exception as error:
                log.error("Skipping %s: %s", name, error)
                continue

            path = os.path.join(CLEAN_DIR, name)
            df.to_csv(path, index=False)
            cleaned.append(
                {
                    "file_name": name,
                    "path": path,
                    "raw_rows": len(raw),
                    "clean_rows": len(df),
                }
            )
        return cleaned

    @task
    def load_to_postgres(cleaned):
        engine = get_engine()
        loaded = []
        for item in cleaned:
            df = pd.read_csv(item["path"])
            records = df.to_dict("records")
            with engine.begin() as conn:
                if records:
                    conn.execute(text(INSERT_SALES), records)
                conn.execute(
                    text(INSERT_PROCESSED),
                    {"file_name": item["file_name"], "row_count": len(df)},
                )
            loaded.append({"file_name": item["file_name"], "rows": len(df)})
        return loaded

    new_files = detect_new_files()
    cleaned_files = clean_and_transform(new_files)
    load_to_postgres(cleaned_files)


sales_pipeline()
