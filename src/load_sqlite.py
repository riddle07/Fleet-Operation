import os
import sqlite3

SCHEMA_PATH = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "sql", "schema.sql")


def init_db(db_path):
    if os.path.exists(db_path):
        os.remove(db_path)
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    conn = sqlite3.connect(db_path)
    with open(SCHEMA_PATH, "r", encoding="utf-8") as f:
        conn.executescript(f.read())
    return conn


def write_spark_df(conn, df, table_name):
    pdf = df.toPandas()
    pdf.to_sql(table_name, conn, if_exists="append", index=False)
    return len(pdf)


def write_pandas_df(conn, pdf, table_name):
    pdf.to_sql(table_name, conn, if_exists="append", index=False)
    return len(pdf)
