import argparse
import csv
import os
import re
from pathlib import Path

import psycopg2
from dotenv import load_dotenv
from psycopg2 import sql


BASE_DIR = Path(__file__).resolve().parent
IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
DATE_SUFFIXES = ("_date", "_timestamp", "_at")
INTEGER_COLUMNS = {
    "late_delivery",
    "actual_late",
    "predicted_late",
}


def parse_args():
    parser = argparse.ArgumentParser(
        description="Stream Olist CSV files into PostgreSQL with COPY."
    )
    parser.add_argument(
        "--project-dir",
        type=Path,
        default=BASE_DIR,
        help=argparse.SUPPRESS,
    )
    parser.add_argument(
        "--only",
        nargs="+",
        metavar="TABLE",
        help="Load/check only these table names (for example dashboard_orders).",
    )
    # Kept for compatibility with the previous script. Resume is now the default.
    parser.add_argument("--resume", action="store_true", help=argparse.SUPPRESS)
    return parser.parse_args()


def quote_identifiers(names):
    for name in names:
        if not IDENTIFIER.fullmatch(name):
            raise ValueError(f"Unsafe or invalid CSV column name: {name!r}")
    return sql.SQL(", ").join(sql.Identifier(name) for name in names)


def classify(value):
    try:
        int(value)
        return "integer"
    except ValueError:
        pass
    try:
        float(value)
        return "float"
    except ValueError:
        return "text"


def inspect_csv(path):
    """Return headers, row count, inferred types, and distinct order IDs.

    This scans a file with the standard-library CSV reader and keeps only small
    per-column state in memory. The order-id set is at most about 100k values for
    the processed Olist files and is used for end-to-end validation.
    """
    with path.open("r", encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream)
        try:
            columns = next(reader)
        except StopIteration as exc:
            raise ValueError(f"CSV is empty: {path}") from exc

        if not columns or len(columns) != len(set(columns)):
            raise ValueError(f"CSV has empty or duplicate columns: {path}")
        quote_identifiers(columns)

        kinds = ["integer" for _ in columns]
        order_index = columns.index("order_id") if "order_id" in columns else None
        order_ids = set() if order_index is not None else None
        rows = 0

        for line_number, row in enumerate(reader, start=2):
            if len(row) != len(columns):
                raise ValueError(
                    f"{path.name}:{line_number} has {len(row)} fields; "
                    f"expected {len(columns)}"
                )
            rows += 1
            if order_ids is not None and row[order_index]:
                order_ids.add(row[order_index])
            for index, value in enumerate(row):
                if not value or kinds[index] == "text":
                    continue
                value_kind = classify(value)
                if value_kind == "text":
                    kinds[index] = "text"
                elif value_kind == "float" and kinds[index] == "integer":
                    kinds[index] = "float"

    types = []
    for column, kind in zip(columns, kinds):
        if column.endswith(DATE_SUFFIXES):
            types.append("timestamp without time zone")
        elif column in INTEGER_COLUMNS:
            types.append("bigint")
        elif kind == "integer":
            types.append("bigint")
        elif kind == "float":
            types.append("double precision")
        else:
            types.append("text")
    if path.stem in {"dashboard_orders", "dashboard_risk", "olist_orders_dataset"}:
        if not order_ids or len(order_ids) != rows:
            raise ValueError(f"Missing or duplicate order_id in {path.name}")
    return columns, rows, types, None if order_ids is None else len(order_ids)


def connect(project_dir):
    load_dotenv(project_dir / ".env")
    return psycopg2.connect(
        host=os.getenv("PGHOST", "127.0.0.1"),
        port=int(os.getenv("PGPORT", "5434")),
        dbname="olist",
        user="postgres",
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10,
        application_name="olist_copy_loader",
        keepalives=1,
        keepalives_idle=30,
        keepalives_interval=10,
        keepalives_count=5,
    )


def table_exists(cursor, schema, table):
    cursor.execute("SELECT to_regclass(%s)", (f"{schema}.{table}",))
    return cursor.fetchone()[0] is not None


def table_count(cursor, schema, table):
    cursor.execute(
        sql.SQL("SELECT count(*) FROM {}.{}").format(
            sql.Identifier(schema), sql.Identifier(table)
        )
    )
    return cursor.fetchone()[0]


def database_columns(cursor, schema, table):
    cursor.execute(
        """
        SELECT column_name, data_type
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
        ORDER BY ordinal_position
        """,
        (schema, table),
    )
    return cursor.fetchall()


def create_table(cursor, schema, table, columns, types):
    definitions = sql.SQL(", ").join(
        sql.SQL("{} {}").format(sql.Identifier(column), sql.SQL(data_type))
        for column, data_type in zip(columns, types)
    )
    cursor.execute(
        sql.SQL("CREATE TABLE {}.{} ({})").format(
            sql.Identifier(schema), sql.Identifier(table), definitions
        )
    )


def create_text_stage(cursor, stage, columns):
    definitions = sql.SQL(", ").join(
        sql.SQL("{} text").format(sql.Identifier(column)) for column in columns
    )
    cursor.execute(
        sql.SQL("CREATE TEMP TABLE {} ({}) ON COMMIT DROP").format(
            sql.Identifier(stage), definitions
        )
    )


def cast_expression(column, data_type):
    value = sql.SQL("NULLIF({}, '')").format(sql.Identifier(column))
    if data_type in {"smallint", "integer", "bigint"}:
        # pandas-produced CSVs can contain integral values formatted as 0.0/1.0.
        return sql.SQL("regexp_replace({}, '[.]0+$', '')::{}").format(value, sql.SQL(data_type))
    if data_type in {
        "text",
        "character varying",
        "character",
    }:
        return value
    return sql.SQL("{}::{}").format(value, sql.SQL(data_type))


def copy_csv(cursor, path, destination, columns):
    copy_statement = sql.SQL(
        "COPY {} ({}) FROM STDIN WITH (FORMAT CSV, HEADER TRUE, NULL '', ENCODING 'UTF8')"
    ).format(destination, quote_identifiers(columns))
    with path.open("r", encoding="utf-8-sig", newline="") as stream:
        cursor.copy_expert(copy_statement.as_string(cursor), stream, size=1024 * 1024)


def fill_table(conn, path, schema, table, columns, types, expected_rows):
    """Load one table atomically; existing data remains intact on any failure."""
    stage = f"_olist_load_{table}"
    with conn.cursor() as cursor:
        cursor.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
        exists = table_exists(cursor, schema, table)

        if exists:
            db_columns = database_columns(cursor, schema, table)
            db_names = [name for name, _ in db_columns]
            if db_names != columns:
                raise ValueError(
                    f"Column mismatch for {schema}.{table}: "
                    f"database={db_names}, csv={columns}"
                )
        else:
            create_table(cursor, schema, table, columns, types)
            db_columns = database_columns(cursor, schema, table)

        create_text_stage(cursor, stage, columns)
        destination = sql.Identifier(stage)

        copy_csv(cursor, path, destination, columns)
        cursor.execute(sql.SQL("SELECT count(*) FROM {}").format(destination))
        loaded_rows = cursor.fetchone()[0]
        if loaded_rows != expected_rows:
            raise RuntimeError(
                f"COPY count mismatch for {schema}.{table}: "
                f"loaded={loaded_rows}, csv={expected_rows}"
            )

        target = sql.Identifier(schema, table)
        if exists:
            cursor.execute(sql.SQL("LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE").format(target))
        cast_values = sql.SQL(", ").join(
            cast_expression(column, data_type)
            for column, data_type in db_columns
        )
        names = quote_identifiers(columns)
        source = sql.SQL("SELECT {} FROM {}").format(cast_values, destination)
        if exists:
            # Preserve legitimate repeated rows, including geolocation records.
            source += sql.SQL(" EXCEPT ALL SELECT {} FROM {}").format(names, target)
        cursor.execute(sql.SQL("INSERT INTO {} ({}) ").format(target, names) + source)


def validate_table(conn, schema, table, expected_rows, expected_unique_orders):
    with conn.cursor() as cursor:
        actual_rows = table_count(cursor, schema, table)
        if actual_rows != expected_rows:
            raise RuntimeError(
                f"Validation failed for {schema}.{table}: "
                f"database={actual_rows}, csv={expected_rows}"
            )

        unique_orders = None
        if expected_unique_orders is not None:
            cursor.execute(
                sql.SQL("SELECT count(DISTINCT order_id) FROM {}.{}").format(
                    sql.Identifier(schema), sql.Identifier(table)
                )
            )
            unique_orders = cursor.fetchone()[0]
            if unique_orders != expected_unique_orders:
                raise RuntimeError(
                    f"Unique order_id mismatch for {schema}.{table}: "
                    f"database={unique_orders}, csv={expected_unique_orders}"
                )

        columns = database_columns(cursor, schema, table)
    return actual_rows, unique_orders, columns


def selected_files(project_dir, only):
    groups = (
        (project_dir / "data" / "raw", "raw", 9),
        (project_dir / "data" / "processed", "analytics", 3),
    )
    selected = []
    all_names = set()
    for folder, schema, expected in groups:
        files = sorted(folder.glob("*.csv"))
        if len(files) != expected:
            raise ValueError(f"Expected {expected} CSV files in {folder}; found {len(files)}")
        for path in files:
            all_names.add(path.stem)
            if not only or path.stem in only:
                selected.append((path, schema, path.stem))
    if only:
        unknown = set(only) - all_names
        if unknown:
            raise ValueError(f"Unknown table name(s): {', '.join(sorted(unknown))}")
    return selected


def main():
    args = parse_args()
    project_dir = args.project_dir.resolve()
    only = args.only
    if args.resume and not only:
        only = ["dashboard_orders", "dashboard_risk"]
    files = selected_files(project_dir, only)
    conn = connect(project_dir)
    try:
        for path, schema, table in files:
            print(f"Inspecting {path.name}...", flush=True)
            columns, csv_rows, inferred_types, unique_orders = inspect_csv(path)

            with conn.cursor() as cursor:
                exists = table_exists(cursor, schema, table)
                current_rows = table_count(cursor, schema, table) if exists else None

            if exists and current_rows > csv_rows:
                raise ValueError(f"Extra rows in {schema}.{table}")
            if exists and current_rows == csv_rows:
                action = "SKIP complete"
            else:
                old = "missing" if current_rows is None else f"{current_rows:,} rows"
                print(
                    f"Loading {schema}.{table} ({old} -> {csv_rows:,} rows) with COPY...",
                    flush=True,
                )
                try:
                    fill_table(
                        conn,
                        path,
                        schema,
                        table,
                        columns,
                        inferred_types,
                        csv_rows,
                    )
                except Exception:
                    conn.rollback()
                    raise
                action = "LOADED"

            rows, db_unique, db_columns = validate_table(
                conn, schema, table, csv_rows, unique_orders
            )
            if [name for name, _ in db_columns] != columns:
                raise ValueError(f"Column mismatch for {schema}.{table}")
            for (name, actual), expected in zip(db_columns, inferred_types):
                if actual != expected and {actual, expected} != {"bigint", "double precision"}:
                    raise ValueError(f"{table}.{name}: expected {expected}, got {actual}")
            conn.commit()
            type_summary = ", ".join(f"{name}:{kind}" for name, kind in db_columns)
            unique_summary = "" if db_unique is None else f", unique order_id={db_unique:,}"
            print(
                f"{action} {schema}.{table}: {rows:,} rows{unique_summary}\n"
                f"  types: {type_summary}",
                flush=True,
            )
    finally:
        conn.close()
    print("Ingestion and validation completed successfully.", flush=True)


if __name__ == "__main__":
    main()
