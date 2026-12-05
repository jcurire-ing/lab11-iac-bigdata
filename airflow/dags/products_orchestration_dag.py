from __future__ import annotations

from datetime import datetime, timedelta
from io import BytesIO
import json
import pyarrow.parquet as pq
import requests

from airflow.sdk import dag, task
from airflow.sdk.bases.operator import chain
from airflow.providers.amazon.aws.hooks.glue import GlueJobHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator


AWS_CONN_ID = "aws_floci"
BUCKET_NAME = "ucv-data-platform"
GLUE_DATABASE = "products_domain"
GOLD_TABLE_NAME = "products_gold"

@dag(
    dag_id="products_medallion_orchestration",
    description="Orquestacion Bronze -> Silver -> Gold y validacion de calidad para productos",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(seconds=15),
    },
    tags=["ucv", "medallion", "products", "floci"],
)
def products_medallion_orchestration():

    @task
    def ingest_bronze(ds: str) -> str:
        response = requests.get("https://dummyjson.com/products?limit=0", timeout=30)
        response.raise_for_status()
        payload = response.json()

        s3_key = f"products/bronze/ingestion_date={ds}/products.json"
        s3_hook = S3Hook(aws_conn_id=AWS_CONN_ID)
        s3_hook.load_string(
            string_data=json.dumps(payload, ensure_ascii=False, indent=2),
            key=s3_key,
            bucket_name=BUCKET_NAME,
            replace=True,
        )
        return f"s3://{BUCKET_NAME}/{s3_key}"

    run_glue_bronze_to_silver = GlueJobOperator(
        task_id="run_glue_bronze_to_silver",
        job_name="products-bronze-to-silver",
        iam_role_name="ucv-glue-role",
        aws_conn_id=AWS_CONN_ID,
        region_name="us-east-1",
        script_args={
            "--INGESTION_DATE": "{{ ds }}",
            "--S3_BUCKET": BUCKET_NAME,
        },
        wait_for_completion=True,
        verbose=True,
        deferrable=False,
    )

    run_glue_silver_to_gold = GlueJobOperator(
        task_id="run_glue_silver_to_gold",
        job_name="products-silver-to-gold",
        iam_role_name="ucv-glue-role",
        aws_conn_id=AWS_CONN_ID,
        region_name="us-east-1",
        script_args={
            "--INGESTION_DATE": "{{ ds }}",
            "--S3_BUCKET": BUCKET_NAME,
        },
        wait_for_completion=True,
        verbose=True,
        deferrable=False,
    )

    @task
    def validate_gold_catalog_and_data() -> dict:
        # 1. Validar existencia y esquema de products_gold en Glue Data Catalog
        glue_hook = GlueJobHook(aws_conn_id=AWS_CONN_ID, region_name="us-east-1")
        table_resp = glue_hook.conn.get_table(
            DatabaseName=GLUE_DATABASE,
            Name=GOLD_TABLE_NAME,
        )
        columns = [
            col["Name"]
            for col in table_resp["Table"]["StorageDescriptor"]["Columns"]
        ]
        location = table_resp["Table"]["StorageDescriptor"]["Location"]

        # 2. Leer archivos Parquet de la capa Gold en S3 y validar calidad
        s3_hook = S3Hook(aws_conn_id=AWS_CONN_ID)
        keys = s3_hook.list_keys(bucket_name=BUCKET_NAME, prefix="products/gold/") or []
        parquet_keys = [k for k in keys if k.endswith(".parquet") and "/metadata/" not in k]

        if not parquet_keys:
            raise ValueError("No se encontraron archivos Parquet en s3://ucv-data-platform/products/gold/")

        total_categories = 0
        total_products_sum = 0
        null_records = 0

        for key in parquet_keys:
            obj = s3_hook.get_key(key=key, bucket_name=BUCKET_NAME)
            buf = BytesIO(obj.get()["Body"].read())
            table = pq.read_table(buf)
            df_dict = table.to_pydict()

            categories = df_dict.get("category", [])
            totals = df_dict.get("total_products", [])
            total_categories += len(categories)

            for cat, tot in zip(categories, totals):
                if cat is None or tot is None:
                    null_records += 1
                else:
                    total_products_sum += int(tot)

        if total_categories <= 0 or total_products_sum <= 0:
            raise ValueError(
                f"Validacion Gold fallida: categories={total_categories}, products={total_products_sum}"
            )
        if null_records > 0:
            raise ValueError(f"Validacion Gold fallida: {null_records} registros con nulos")

        return {
            "database": GLUE_DATABASE,
            "table": GOLD_TABLE_NAME,
            "location": location,
            "columns": columns,
            "parquet_files": len(parquet_keys),
            "total_categories": total_categories,
            "total_products_sum": total_products_sum,
            "null_records": null_records,
            "status": "PASSED",
        }

    bronze_uri = ingest_bronze()
    gold_validation = validate_gold_catalog_and_data()

    chain(
        bronze_uri,
        run_glue_bronze_to_silver,
        run_glue_silver_to_gold,
        gold_validation,
    )


products_medallion_orchestration()
