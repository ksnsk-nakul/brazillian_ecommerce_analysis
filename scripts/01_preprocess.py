import os
import urllib.parse
from pathlib import Path
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
import time
from sqlalchemy.exc import DBAPIError, OperationalError

TRANSIENT_AZURE_HINTS = (
    "login timeout expired",
    "hyt00",
    "not currently available",
    "database is resuming",
    "40613",  # Azure SQL DB unavailable / waking
    "40197",  # Service error while processing request
    "40501",  # Service is currently busy
    "08s01",  # Communication link failure
)

def connect_with_retry(
    engine,
    retries: int = 4,
    delay_seconds: int = 20,
    max_delay_seconds: int = 45,
):
    """Attempt to connect to Azure SQL, waking a paused serverless DB if needed."""
    last_error = None

    for attempt in range(1, retries + 1):
        conn = None
        try:
            # Opening a connection triggers serverless auto-resume; SELECT 1 confirms it is ready.
            conn = engine.connect()
            conn.execute(text("SELECT 1"))
            print(f"Connected to Azure SQL on attempt {attempt}.")
            return conn
        except OperationalError as exc:
            last_error = exc
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

            msg = str(exc)
            msg_lower = msg.lower()
            is_transient = any(hint in msg_lower for hint in TRANSIENT_AZURE_HINTS)

            print(f"[Attempt {attempt}/{retries}] Connection error: {msg.splitlines()[0]}")

            if is_transient:
                print(
                    "Hint: Serverless DB may be waking from Paused (cold start ~30-60s), "
                    "or your current IPv4 may not be allowed in Azure SQL Networking."
                )
            else:
                print("Non-transient operational error detected; stopping retries.")
                break

            if attempt < retries:
                wait_for = min(delay_seconds * attempt, max_delay_seconds)
                print(f"Disposing pool and waiting {wait_for}s for Azure SQL to resume...")
                engine.dispose()
                time.sleep(wait_for)
        except DBAPIError as exc:
            last_error = exc
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
            print(f"[Attempt {attempt}/{retries}] Database driver error: {exc}")
            break

    raise RuntimeError(
        "Failed to connect to Azure SQL after retries. "
        "Check that the DB finishes resuming from Paused, your current IPv4 is "
        "whitelisted in Azure SQL Networking, and .env credentials/auth mode match."
    ) from last_error

def get_engine():
    server = os.getenv("SQL_SERVER")
    database = os.getenv("SQL_DATABASE")
    username = os.getenv("SQL_USERNAME")
    password = os.getenv("SQL_PASSWORD")
    driver = os.getenv("SQL_DRIVER", "ODBC Driver 18 for SQL Server")

    odbc_str = (
        f"DRIVER={{{driver}}};"
        f"SERVER={server};"
        f"DATABASE={database};"
        f"UID={username};"
        f"PWD={password};"
        "Encrypt=yes;"
        "TrustServerCertificate=no;"
        "Connection Timeout=30;"
    )
    params = urllib.parse.quote_plus(odbc_str)
    return create_engine(
        f"mssql+pyodbc:///?odbc_connect={params}",
        fast_executemany=True,
    )

# Load .env from project root (one level above scripts/)
BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

RAW_DIR = BASE_DIR / "data" / "raw"

# Order matters: parent/dimension tables first, child/fact tables last
CSV_TO_TABLE = [
    ("product_category_name_translation.csv", "product_category_name_translation"),
    ("olist_customers_dataset.csv", "customers"),
    ("olist_geolocation_dataset.csv", "geolocation"),
    ("olist_sellers_dataset.csv", "sellers"),
    ("olist_products_dataset.csv", "products"),
    ("olist_orders_dataset.csv", "orders"),
    ("olist_order_items_dataset.csv", "order_items"),
    ("olist_order_payments_dataset.csv", "order_payments"),
    ("olist_order_reviews_dataset.csv", "order_reviews"),
]

def add_relationships(conn):
    """Add Primary Keys (NOT NULL required in SQL Server) and Foreign Key relationships."""
    ddl_statements = [
        # Ensure key columns are NOT NULL and appropriate lengths for indexing
        "ALTER TABLE dbo.customers ALTER COLUMN customer_id VARCHAR(50) NOT NULL;",
        "ALTER TABLE dbo.orders ALTER COLUMN order_id VARCHAR(50) NOT NULL;",
        "ALTER TABLE dbo.orders ALTER COLUMN customer_id VARCHAR(50) NOT NULL;",
        "ALTER TABLE dbo.products ALTER COLUMN product_id VARCHAR(50) NOT NULL;",
        "ALTER TABLE dbo.sellers ALTER COLUMN seller_id VARCHAR(50) NOT NULL;",
        "ALTER TABLE dbo.order_items ALTER COLUMN order_id VARCHAR(50) NOT NULL;",
        "ALTER TABLE dbo.order_items ALTER COLUMN product_id VARCHAR(50) NOT NULL;",
        "ALTER TABLE dbo.order_items ALTER COLUMN seller_id VARCHAR(50) NOT NULL;",
        "ALTER TABLE dbo.order_payments ALTER COLUMN order_id VARCHAR(50) NOT NULL;",
        "ALTER TABLE dbo.order_reviews ALTER COLUMN order_id VARCHAR(50) NOT NULL;",
        # Primary Keys
        "ALTER TABLE dbo.customers ADD CONSTRAINT PK_customers PRIMARY KEY (customer_id);",
        "ALTER TABLE dbo.orders ADD CONSTRAINT PK_orders PRIMARY KEY (order_id);",
        "ALTER TABLE dbo.products ADD CONSTRAINT PK_products PRIMARY KEY (product_id);",
        "ALTER TABLE dbo.sellers ADD CONSTRAINT PK_sellers PRIMARY KEY (seller_id);",
    ]

    for stmt in ddl_statements:
        conn.execute(text(stmt))
    print("Primary Key relationships created.")

def main() -> None:
    print("Preprocessing and SQL Server upload started.")
    try:
        engine = get_engine()
        conn = connect_with_retry(engine, retries=3, delay_seconds=20)
        conn.close()
    except Exception as exc:
        print(f"Aborting preprocessing: {exc}")
        return

    try:
        for filename, table_name in CSV_TO_TABLE:
            csv_path = RAW_DIR / filename
            if not csv_path.exists():
                print(f"Skipping missing file: {csv_path}")
                continue

            df = pd.read_csv(csv_path)
            df.to_sql(
                name=table_name,
                con=engine,
                schema="dbo",
                if_exists="replace",
                index=False,
                chunksize=5000,
            )
            print(f"Loaded {len(df):,} rows into dbo.{table_name}")

        with engine.begin() as conn:
            add_relationships(conn)

        print("Preprocessing and SQL Server upload complete.")
    except Exception as exc:
        print(f"Upload/DDL failed: {exc}")
    finally:
        engine.dispose()
        print("Preprocessing and SQL Server upload complete.")

if __name__ == "__main__":
    main()
