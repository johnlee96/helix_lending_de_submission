import csv
import json
import os
import duckdb
import shutil
import subprocess
import sys
from pathlib import Path
from datetime import datetime
from dateutil import parser as date_parser
from typing import Optional

from dagster import (
    AssetExecutionContext,
    Config,
    Failure,
    MaterializeResult,
    MetadataValue,
    asset,
)


# Get the path to the workspace data directory
WORKSPACE_ROOT = Path(__file__).parent.parent
DATA_DIR = WORKSPACE_ROOT / "data"
DB_PATH = WORKSPACE_ROOT / "dbt_project" / "local.duckdb"
DBT_PROJECT_DIR = WORKSPACE_ROOT / "dbt_project"
EDR_TARGET_DIR = WORKSPACE_ROOT / "output"
EDR_REPORT_PATH = EDR_TARGET_DIR / "edr_report.html"


class LoansConfig(Config):
    """Configuration for loans ingestion"""
    source_csv: str = str(DATA_DIR / "loans.csv")
    full_load: bool = False  # If True, truncate and reload; if False, incremental


class PaymentsConfig(Config):
    """Configuration for payments ingestion"""
    source_jsonl: str = str(DATA_DIR / "payments.jsonl")
    full_load: bool = False  # If True, truncate and reload; if False, incremental


class ElementaryReportConfig(Config):
    """Configuration for Elementary report generation."""
    report_path: str = str(EDR_REPORT_PATH)
    days_back: int = 30


def get_db_connection() -> duckdb.DuckDBPyConnection:
    """Get or create a DuckDB connection"""
    return duckdb.connect(str(DB_PATH))


def get_edr_executable() -> str:
    """Locate the Elementary CLI installed in the current environment."""
    env_edr = Path(sys.executable).with_name("edr")
    if env_edr.exists():
        return str(env_edr)

    edr_on_path = shutil.which("edr")
    if edr_on_path:
        return edr_on_path

    raise Failure(
        "Could not find the 'edr' CLI. Install dependencies so Elementary is available."
    )


def create_loans_table(conn: duckdb.DuckDBPyConnection) -> None:
    """Create the loans table if it doesn't exist"""
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS main.loans (
        loan_id VARCHAR,
        customer_id VARCHAR,
        product_type VARCHAR,
        principal_amount DECIMAL(12, 2),
        interest_rate DECIMAL(5, 2),
        term_months INTEGER,
        origination_date DATE,
        origination_channel VARCHAR,
        status VARCHAR,
        borrower_info VARCHAR,
        _loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (loan_id)
    )
    """
    conn.execute(create_table_sql)


def create_payments_table(conn: duckdb.DuckDBPyConnection) -> None:
    """Create the payments table if it doesn't exist"""
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS main.payments (
        payment_id VARCHAR,
        loan_id VARCHAR,
        amount DECIMAL(12, 2),
        timestamp TIMESTAMP,
        payment_method VARCHAR,  -- JSON as string
        metadata VARCHAR,  -- JSON as string
        _loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (payment_id),
        FOREIGN KEY (loan_id) REFERENCES main.loans(loan_id)
    )
    """
    conn.execute(create_table_sql)


def get_max_origination_date(conn: duckdb.DuckDBPyConnection) -> Optional[str]:
    """Get the maximum origination_date from loans table"""
    result = conn.execute(
        "SELECT MAX(origination_date) as max_date FROM main.loans WHERE origination_date IS NOT NULL"
    ).fetchall()
    if result and result[0][0]:
        return result[0][0].strftime("%Y-%m-%d")
    return None


def get_max_payment_timestamp(conn: duckdb.DuckDBPyConnection) -> Optional[datetime]:
    """Get the maximum timestamp from payments table"""
    result = conn.execute(
        "SELECT MAX(timestamp) as max_ts FROM main.payments WHERE timestamp IS NOT NULL"
    ).fetchall()
    if result and result[0][0]:
        # Ensure timezone-naive for comparison consistency
        ts = result[0][0]
        if hasattr(ts, 'tzinfo') and ts.tzinfo is not None:
            return ts.replace(tzinfo=None)
        return ts
    return None


@asset(key_prefix="raw", group_name="elt")
def loans(config: LoansConfig) -> dict:
    """
    Ingest loans.csv into DuckDB.
    
    Performs full load if table doesn't exist or config.full_load=True,
    otherwise performs incremental load based on max origination_date.
    
    Returns metadata about the load operation.
    """
    conn = get_db_connection()
    
    try:
        # Create table if it doesn't exist
        create_loans_table(conn)
        
        # Determine if full load is needed
        if config.full_load:
            conn.execute("DELETE FROM main.loans")
            max_origination_date = None
        else:
            max_origination_date = get_max_origination_date(conn)
        
        # Read and process CSV
        rows_loaded = 0
        with open(config.source_csv, 'r') as f:
            reader = csv.DictReader(f)
            for row in reader:
                # Parse origination_date
                try:
                    origination_date = date_parser.parse(row['origination_date']).date()
                except (ValueError, TypeError):
                    origination_date = None
                
                # Filter for incremental load
                if max_origination_date and origination_date and origination_date <= date_parser.parse(max_origination_date).date():
                    continue
                
                # Parse principal_amount (handle both float and string)
                try:
                    principal_amount = float(row['principal_amount'])
                except (ValueError, TypeError):
                    principal_amount = None
                
                # Parse interest_rate
                try:
                    interest_rate = float(row['interest_rate'])
                except (ValueError, TypeError):
                    interest_rate = None
                
                # Parse term_months
                try:
                    term_months = int(row['term_months'])
                except (ValueError, TypeError):
                    term_months = None
                
                # Preserve borrower_info as JSON string
                borrower_info = row.get('borrower_info', '')
                
                # Insert or upsert row
                conn.execute("""
                    INSERT INTO main.loans 
                    (loan_id, customer_id, product_type, principal_amount, interest_rate,
                     term_months, origination_date, origination_channel, status, borrower_info)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (loan_id) DO UPDATE SET
                        customer_id = EXCLUDED.customer_id,
                        product_type = EXCLUDED.product_type,
                        principal_amount = EXCLUDED.principal_amount,
                        interest_rate = EXCLUDED.interest_rate,
                        term_months = EXCLUDED.term_months,
                        origination_date = EXCLUDED.origination_date,
                        origination_channel = EXCLUDED.origination_channel,
                        status = EXCLUDED.status,
                        borrower_info = EXCLUDED.borrower_info
                """, (
                    row['loan_id'],
                    row.get('customer_id'),
                    row.get('product_type'),
                    principal_amount,
                    interest_rate,
                    term_months,
                    origination_date,
                    row.get('origination_channel'),
                    row.get('status'),
                    borrower_info
                ))
                rows_loaded += 1
        
        conn.commit()
        
        return {
            "status": "success",
            "rows_loaded": rows_loaded,
            "full_load": config.full_load,
            "source": config.source_csv
        }
    finally:
        conn.close()


@asset(key_prefix="raw", group_name="elt", deps=["loans"])
def payments(config: PaymentsConfig) -> dict:
    """
    Ingest payments.jsonl into DuckDB.
    
    Performs full load if table doesn't exist or config.full_load=True,
    otherwise performs incremental load based on max timestamp.
    
    Returns metadata about the load operation.
    """
    conn = get_db_connection()
    
    try:
        # Create table if it doesn't exist
        create_payments_table(conn)
        
        # Determine if full load is needed
        if config.full_load:
            conn.execute("DELETE FROM main.payments")
            max_timestamp = None
        else:
            max_timestamp = get_max_payment_timestamp(conn)
        
        # Read and process JSONL
        rows_loaded = 0
        with open(config.source_jsonl, 'r') as f:
            for line in f:
                if not line.strip():
                    continue
                
                try:
                    data = json.loads(line)
                except json.JSONDecodeError:
                    # Skip malformed JSON
                    continue
                
                # Parse timestamp
                try:
                    timestamp = date_parser.parse(data['timestamp'])
                    # Ensure timezone-naive for comparison consistency
                    if timestamp.tzinfo is not None:
                        timestamp = timestamp.replace(tzinfo=None)
                except (ValueError, TypeError, KeyError):
                    timestamp = None
                
                # Filter for incremental load
                if max_timestamp and timestamp and timestamp <= max_timestamp:
                    continue
                
                # Parse amount
                try:
                    amount = float(data.get('amount', 0))
                except (ValueError, TypeError):
                    amount = None
                
                # Serialize nested structures to JSON strings
                payment_method = json.dumps(data.get('payment_method', {}))
                metadata = json.dumps(data.get('metadata', {})) if data.get('metadata') else None
                
                # Insert row
                conn.execute("""
                    INSERT INTO main.payments 
                    (payment_id, loan_id, amount, timestamp, payment_method, metadata)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT (payment_id) DO UPDATE SET
                        loan_id = EXCLUDED.loan_id,
                        amount = EXCLUDED.amount,
                        timestamp = EXCLUDED.timestamp,
                        payment_method = EXCLUDED.payment_method,
                        metadata = EXCLUDED.metadata
                """, (
                    data.get('payment_id'),
                    data.get('loan_id'),
                    amount,
                    timestamp,
                    payment_method,
                    metadata
                ))
                rows_loaded += 1
        
        conn.commit()
        
        return {
            "status": "success",
            "rows_loaded": rows_loaded,
            "full_load": config.full_load,
            "source": config.source_jsonl
        }
    finally:
        conn.close()


@asset(
    group_name="observability",
    deps=[
        "mart_30d_delinquency_rate_by_product",
        "mart_customers_inconsistent_payments",
    ],
)
def elementary_report(
    context: AssetExecutionContext,
    config: ElementaryReportConfig,
) -> MaterializeResult:
    """Generate an Elementary HTML report after the dbt asset graph completes."""
    EDR_TARGET_DIR.mkdir(parents=True, exist_ok=True)
    report_path = Path(config.report_path)
    report_path.parent.mkdir(parents=True, exist_ok=True)

    command = [
        get_edr_executable(),
        "report",
        "--project-dir",
        str(DBT_PROJECT_DIR),
        "--profiles-dir",
        str(DBT_PROJECT_DIR),
        "--profile-target",
        "dev",
        "--project-profile-target",
        "dev",
        "--target-path",
        str(EDR_TARGET_DIR),
        "--file-path",
        str(report_path),
        "--days-back",
        str(config.days_back),
        "--select",
        "last_invocation",
    ]

    result = subprocess.run(
        command,
        cwd=str(DBT_PROJECT_DIR),
        env={**os.environ, "DBT_DUCKDB_PATH": str(DB_PATH)},
        capture_output=True,
        text=True,
        check=False,
    )

    if result.returncode != 0:
        raise Failure(
            description="Elementary report generation failed.",
            metadata={
                "stdout": MetadataValue.text(result.stdout or ""),
                "stderr": MetadataValue.text(result.stderr or ""),
                "command": MetadataValue.text(" ".join(command)),
            },
        )

    return MaterializeResult(
        metadata={
            "report_path": MetadataValue.path(str(report_path)),
            "target_path": MetadataValue.path(str(EDR_TARGET_DIR)),
            "stdout": MetadataValue.text(result.stdout or ""),
        }
    )

