import argparse
import csv
import io
import os
import random
import uuid
from datetime import datetime, timedelta

from dotenv import load_dotenv
from faker import Faker
from minio import Minio

PRODUCTS = {
    "Laptop": ("Electronics", 650.00),
    "Smartphone": ("Electronics", 420.00),
    "Headphones": ("Electronics", 55.00),
    "Office Chair": ("Furniture", 120.00),
    "Desk": ("Furniture", 210.00),
    "Notebook": ("Stationery", 3.50),
    "Pen Pack": ("Stationery", 6.00),
    "Backpack": ("Accessories", 35.00),
}
COUNTRIES = ["Rwanda", "Kenya", "Uganda", "Tanzania", "Nigeria", "Ghana"]
COLUMNS = [
    "order_id", "order_date", "customer_id", "customer_name",
    "country", "product", "category", "quantity", "unit_price",
]

fake = Faker()


def build_customers(count=50):
    return [
        (f"C{i:04d}", fake.name(), random.choice(COUNTRIES))
        for i in range(1, count + 1)
    ]


def build_row(customers):
    customer_id, customer_name, country = random.choice(customers)
    product = random.choice(list(PRODUCTS))
    category, unit_price = PRODUCTS[product]
    order_date = datetime.now() - timedelta(days=random.randint(0, 29))
    return {
        "order_id": f"ORD-{uuid.uuid4().hex[:8].upper()}",
        "order_date": order_date.strftime("%Y-%m-%d"),
        "customer_id": customer_id,
        "customer_name": customer_name,
        "country": country,
        "product": product,
        "category": category,
        "quantity": random.randint(1, 5),
        "unit_price": unit_price,
    }


def make_dirty(rows):
    for row in rows:
        roll = random.random()
        if roll < 0.04:
            row["customer_name"] = ""
        elif roll < 0.08:
            row["country"] = ""
        elif roll < 0.14:
            row["country"] = f"  {row['country'].upper()} "
            row["product"] = row["product"].lower()
        elif roll < 0.17:
            row["quantity"] = random.choice([0, -1, -3])
    duplicates = random.sample(rows, k=max(1, len(rows) // 30))
    return rows + [dict(row) for row in duplicates]


def upload(rows, endpoint):
    client = Minio(
        endpoint,
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=False,
    )
    bucket = os.environ["MINIO_BUCKET"]
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)

    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=COLUMNS)
    writer.writeheader()
    writer.writerows(rows)
    data = buffer.getvalue().encode("utf-8")

    object_name =   f"sales_{datetime.now():%Y%m%d_%H%M%S}.csv"
    client.put_object(
        bucket, object_name, io.BytesIO(data), len(data), content_type="text/csv"
    )
    return object_name


def main():
    load_dotenv()
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=200)
    parser.add_argument("--endpoint", default="localhost:9000")
    args = parser.parse_args()

    customers = build_customers()
    rows = [build_row(customers) for _ in range(args.rows)]
    rows = make_dirty(rows)
    name = upload(rows, args.endpoint)
    print(f"Uploaded {len(rows)} rows to {os.environ['MINIO_BUCKET']}/{name}")


if __name__ == "__main__":
    main()