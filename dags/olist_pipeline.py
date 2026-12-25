import os
import sys
import subprocess
import pendulum

from pathlib import Path
from airflow.sdk import dag, task

PROJECT_DIR = Path("/opt/olist")


@dag(
    dag_id="olist_pipeline",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["olist", "data-engineering"]
)
def olist_pipeline():

    @task
    def validate_source():
        raw = list((PROJECT_DIR / "data/raw").glob("*.csv"))
        processed = list((PROJECT_DIR / "data/processed").glob("*.csv"))

        if len(raw) != 9 or len(processed) != 3:
            raise ValueError("Incomplete source files")

        print("All 12 source files are ready")

    @task
    def load_data():
        subprocess.run(
            [
                sys.executable,
                str(PROJECT_DIR / "load_data.py")
            ],
            check=True
        )

    @task
    def validate_database():
        import psycopg2
        from psycopg2 import sql

        expected = {
            "dashboard_orders": 99441,
            "dashboard_items": 110197,
            "dashboard_risk": 14471
        }

        conn = psycopg2.connect(
            host=os.environ["PGHOST"],
            port=int(os.environ["PGPORT"]),
            dbname="olist",
            user="postgres",
            password=os.environ["POSTGRES_PASSWORD"]
        )

        try:
            with conn.cursor() as cur:
                for table, expected_rows in expected.items():
                    cur.execute(
                        sql.SQL("SELECT COUNT(*) FROM analytics.{}")
                        .format(sql.Identifier(table))
                    )

                    actual_rows = cur.fetchone()[0]

                    if actual_rows != expected_rows:
                        raise ValueError(f"Row mismatch: {table}")

                    print(f"{table}: {actual_rows} rows — OK")
        finally:
            conn.close()

    validate_source() >> load_data() >> validate_database()


olist_pipeline()