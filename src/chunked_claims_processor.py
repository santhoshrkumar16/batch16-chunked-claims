
# =====================================================================
# BATCH 16 - PYTHON TASK 8
#
# CHUNKED PROCESSING OF LARGE FILES
# MEMORY-SAFE PYTHON / GENERATORS
#
# Project      : Pharmaceutical Claims Processing Pipeline
# Objective    : Process 250,000 pharmaceutical claims using generators,
#                chunk-based validation, incremental quarantine,
#                running aggregation and PostgreSQL loading.
#
# Created By   : Santhosh Kumar
# Created Date : 25-12-2026
# Modified Date: 25-12-2026
#
# =====================================================================
#
# PSEUDOCODE:
#
# Step 1  : Import libraries and read configuration settings.
# Step 2  : Create required directories and configure logging.``
# Step 3  : Connect to PostgreSQL and initialize the summary table.
# Step 4  : Start execution timer and memory monitoring.
# Step 5  : Read the CSV file using a generator in chunks of 10,000.
# Step 6  : Normalize fields and handle missing rebate values.
# Step 7  : Validate records and identify rejection reasons.
# Step 8  : Export rejected records incrementally to quarantine.
# Step 9  : Calculate revenue and aggregate records by territory
#           and drug code.
# Step 10 : Load the consolidated summary into PostgreSQL.
#
# =====================================================================


# =====================================================================
# STEP 1: IMPORT REQUIRED PYTHON LIBRARIES
# =====================================================================

import sys
import logging
import configparser
import time
import tracemalloc

from pathlib import Path

import pandas as pd

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


# =====================================================================
# STEP 2: DEFINE PROJECT PATHS AND READ CONFIGURATION
# =====================================================================

BASE_DIR = Path(__file__).resolve().parent.parent

CONFIG_FILE = BASE_DIR / "config" / "settings.ini"

config = configparser.ConfigParser()

if not CONFIG_FILE.exists():
    raise FileNotFoundError(
        f"Configuration file not found: {CONFIG_FILE}"
    )

config.read(CONFIG_FILE)


# Read database configuration

DB_HOST = config.get(
    "database", "host", fallback="localhost"
)

DB_PORT = config.getint(
    "database", "port", fallback=5432
)

DB_NAME = config.get(
    "database", "dbname", fallback="pharma_ops_db"
)

DB_USER = config.get(
    "database", "user", fallback="pharma_admin"
)

DB_PASSWORD = config.get(
    "database", "password", fallback=""
)


# Read file paths

INPUT_CSV = BASE_DIR / config.get(
    "paths",
    "input_csv",
    fallback="data/incoming/wholesaler_claims_250k.csv"
)

QUARANTINE_CSV = BASE_DIR / config.get(
    "paths",
    "quarantine_csv",
    fallback="output/quarantined_claims.csv"
)

SQL_FILE = BASE_DIR / config.get(
    "paths",
    "sql_init_file",
    fallback="sql/create_claims_summary_table.sql"
)

LOG_FILE = BASE_DIR / config.get(
    "paths",
    "log_file",
    fallback="logs/chunked_processor.log"
)


# Read processing configuration

CHUNK_SIZE = config.getint(
    "processing",
    "chunk_size",
    fallback=10000
)

MAX_REBATE = config.getfloat(
    "processing",
    "max_rebate_pct",
    fallback=25.0
)

VALID_TERRITORIES = [
    value.strip().upper()
    for value in config.get(
        "processing",
        "valid_territories",
        fallback="NORTH,SOUTH,EAST,WEST"
    ).split(",")
]


# =====================================================================
# STEP 3: CREATE REQUIRED DIRECTORIES AND CONFIGURE LOGGING
# =====================================================================

for directory in [
    INPUT_CSV.parent,
    QUARANTINE_CSV.parent,
    LOG_FILE.parent
]:
    directory.mkdir(
        parents=True,
        exist_ok=True
    )


logger = logging.getLogger("CHUNKED_CLAIMS")

logger.setLevel(logging.INFO)

logger.handlers.clear()

formatter = logging.Formatter(
    "%(asctime)s | %(levelname)s | %(message)s"
)

# Console logging

console_handler = logging.StreamHandler(sys.stdout)

console_handler.setFormatter(formatter)

# File logging

file_handler = logging.FileHandler(
    LOG_FILE,
    mode="a",
    encoding="utf-8"
)

file_handler.setFormatter(formatter)

logger.addHandler(console_handler)

logger.addHandler(file_handler)


def log_step_start(step_number, description):

    logger.info(
        f"STEP {step_number}: {description} started."
    )


def log_step_success(step_number):

    logger.info(
        f"STEP {step_number} completed successfully."
    )


# =====================================================================
# STEP 4: CONNECT TO POSTGRESQL
# =====================================================================

DATABASE_URL = URL.create(
    drivername="postgresql+psycopg2",
    username=DB_USER,
    password=DB_PASSWORD,
    host=DB_HOST,
    port=DB_PORT,
    database=DB_NAME
)

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True
)


def connect_database():

    global engine

    try:

        with engine.connect() as connection:

            connection.execute(
                text("SELECT 1")
            )

        logger.info(
            "Connected to PostgreSQL successfully."
        )

    except Exception:

        logger.warning(
            "PostgreSQL connection failed. "
            "Switching to SQLite fallback."
        )

        engine.dispose()

        sqlite_path = BASE_DIR / "data" / "pharma_ops.db"

        sqlite_path.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        engine = create_engine(
            f"sqlite:///{sqlite_path.as_posix()}"
        )

        with engine.connect() as connection:

            connection.execute(
                text("SELECT 1")
            )

        logger.info(
            "Connected to SQLite fallback successfully."
        )


# =====================================================================
# STEP 5: INITIALIZE DATABASE TABLE
# =====================================================================

def initialize_database():

    logger.info(
        "Database table initialization started."
    )

    if not SQL_FILE.exists():

        raise FileNotFoundError(
            f"SQL file not found: {SQL_FILE}"
        )

    sql_script = SQL_FILE.read_text(
        encoding="utf-8"
    )

    with engine.begin() as connection:

        connection.exec_driver_sql(sql_script)

    logger.info(
        "Database table initialized successfully."
    )


# =====================================================================
# STEP 6: GENERATOR-BASED CHUNK READER
# =====================================================================

def stream_claims_chunks(csv_path: Path, chunk_size: int):

    chunk_index = 0

    for chunk_df in pd.read_csv(
        csv_path,
        chunksize=chunk_size
    ):

        chunk_index += 1

        yield chunk_index, chunk_df


# =====================================================================
# STEP 7: DATA NORMALIZATION
# =====================================================================

def normalize_chunk(chunk_df):

    chunk_df = chunk_df.copy()

    # Remove whitespace and normalize casing

    for column in ["territory", "drug_code"]:

        chunk_df[column] = (
            chunk_df[column]
            .astype("string")
            .str.strip()
            .str.upper()
        )

    # Handle missing rebate values

    chunk_df["rebate_pct"] = (
        chunk_df["rebate_pct"]
        .replace(r"^\s*$", pd.NA, regex=True)
    )

    chunk_df["rebate_pct"] = pd.to_numeric(
        chunk_df["rebate_pct"],
        errors="coerce"
    ).fillna(0.00)

    # Convert numeric fields

    chunk_df["vials_qty"] = pd.to_numeric(
        chunk_df["vials_qty"],
        errors="raise"
    ).astype("int64")

    chunk_df["unit_price_usd"] = pd.to_numeric(
        chunk_df["unit_price_usd"],
        errors="raise"
    ).astype("float64")

    chunk_df["rebate_pct"] = (
        chunk_df["rebate_pct"].astype("float64")
    )

    return chunk_df


# =====================================================================
# STEP 8: VALIDATE CLAIMS AND ASSIGN REJECTION REASONS
# =====================================================================

def validate_claims(chunk_df):

    chunk_df = chunk_df.copy()

    chunk_df["rejection_reason"] = pd.Series(
        pd.NA,
        index=chunk_df.index,
        dtype="string"
    )

    # Rule 1: Invalid quantity

    invalid_qty = chunk_df["vials_qty"] <= 0

    chunk_df.loc[
        invalid_qty,
        "rejection_reason"
    ] = "INVALID_QTY"

    # Rule 2: Invalid rebate

    invalid_rebate = (
        (chunk_df["rebate_pct"] < 0.0)
        |
        (chunk_df["rebate_pct"] > MAX_REBATE)
    )

    invalid_rebate = (
        invalid_rebate
        & chunk_df["rejection_reason"].isna()
    )

    chunk_df.loc[
        invalid_rebate,
        "rejection_reason"
    ] = "REBATE_OUT_OF_RANGE"

    # Rule 3: Invalid territory

    invalid_territory = (
        ~chunk_df["territory"].isin(VALID_TERRITORIES)
    )

    invalid_territory = (
        invalid_territory
        & chunk_df["rejection_reason"].isna()
    )

    chunk_df.loc[
        invalid_territory,
        "rejection_reason"
    ] = "INVALID_TERRITORY"

    # Partition valid and rejected records

    quarantine_df = chunk_df[
        chunk_df["rejection_reason"].notna()
    ].copy()

    valid_df = chunk_df[
        chunk_df["rejection_reason"].isna()
    ].drop(
        columns=["rejection_reason"]
    ).copy()

    return valid_df, quarantine_df


# =====================================================================
# STEP 9: INCREMENTAL QUARANTINE EXPORT
# =====================================================================

def export_quarantine(
    quarantine_df,
    first_write
):

    if not quarantine_df.empty:

        quarantine_df.to_csv(
            QUARANTINE_CSV,
            mode="a",
            header=first_write,
            index=False
        )

        logger.info(
            "Quarantine records exported: %s",
            len(quarantine_df)
        )

        return False

    return first_write


# =====================================================================
# STEP 10: CALCULATE COMMERCIAL REVENUE
# =====================================================================

def calculate_revenue(valid_df):

    valid_df = valid_df.copy()

    valid_df["gross_sales_usd"] = (
        valid_df["vials_qty"]
        * valid_df["unit_price_usd"]
    ).round(2)

    valid_df["net_sales_usd"] = (
        valid_df["gross_sales_usd"]
        * (
            1 - valid_df["rebate_pct"] / 100.0
        )
    ).round(2)

    return valid_df


# =====================================================================
# STEP 11: RUNNING CROSS-CHUNK AGGREGATION
# =====================================================================

def update_running_summary(valid_df, running_summary):

    if valid_df.empty:

        return running_summary

    chunk_summary = (

        valid_df.groupby(
            ["territory", "drug_code"],
            as_index=False
        )

        .agg(
            claim_count=("claim_id", "count"),
            total_vials=("vials_qty", "sum"),
            gross_sales_usd=("gross_sales_usd", "sum"),
            net_sales_usd=("net_sales_usd", "sum")
        )

    )

    for _, row in chunk_summary.iterrows():

        key = (
            row["territory"],
            row["drug_code"]
        )

        if key not in running_summary:

            running_summary[key] = {
                "territory": row["territory"],
                "drug_code": row["drug_code"],
                "claim_count": 0,
                "total_vials": 0,
                "gross_sales_usd": 0.0,
                "net_sales_usd": 0.0
            }

        running_summary[key]["claim_count"] += int(
            row["claim_count"]
        )

        running_summary[key]["total_vials"] += int(
            row["total_vials"]
        )

        running_summary[key]["gross_sales_usd"] += float(
            row["gross_sales_usd"]
        )

        running_summary[key]["net_sales_usd"] += float(
            row["net_sales_usd"]
        )

    return running_summary


# =====================================================================
# STEP 12: LOAD CONSOLIDATED SUMMARY INTO DATABASE
# =====================================================================

def load_summary_to_database(running_summary):

    if not running_summary:

        logger.warning(
            "No valid claims available for database insertion."
        )

        return

    summary_df = pd.DataFrame(
        list(running_summary.values())
    )

    summary_df["gross_sales_usd"] = (
        summary_df["gross_sales_usd"].round(2)
    )

    summary_df["net_sales_usd"] = (
        summary_df["net_sales_usd"].round(2)
    )

    with engine.begin() as connection:

        if engine.dialect.name == "sqlite":

            connection.execute(
                text(
                    "DELETE FROM stg_claims_territory_summary"
                )
            )

        else:

            connection.execute(
                text(
                    "TRUNCATE TABLE stg_claims_territory_summary"
                )
            )

        summary_df.to_sql(
            name="stg_claims_territory_summary",
            con=connection,
            if_exists="append",
            index=False
        )

    logger.info(
        "Database insertion completed successfully. "
        "Records inserted: %s",
        len(summary_df)
    )


# =====================================================================
# STEP 13: RECONCILIATION AUDIT
# =====================================================================

def reconcile_records(
    total_source_rows,
    total_valid_rows,
    total_quarantined_rows,
    running_summary
):

    aggregated_claim_count = sum(
        item["claim_count"]
        for item in running_summary.values()
    )

    balanced = (
        total_source_rows
        == total_valid_rows + total_quarantined_rows
        and
        aggregated_claim_count == total_valid_rows
    )

    status = (
        "BALANCED" if balanced else "UNBALANCED"
    )

    logger.info(
        "Status: %s | Total: %s | Valid: %s | Quarantined: %s",
        status,
        total_source_rows,
        total_valid_rows,
        total_quarantined_rows
    )

    logger.info(
        "Aggregation verification | Aggregated claims: %s | Valid claims: %s",
        aggregated_claim_count,
        total_valid_rows
    )

    if not balanced:

        raise ValueError(
            "Record reconciliation failed."
        )


# =====================================================================
# STEP 14: MAIN CHUNK PROCESSING FUNCTION
# =====================================================================

def process_claims():

    if not INPUT_CSV.exists():

        raise FileNotFoundError(
            f"Input CSV not found: {INPUT_CSV}"
        )

    # Remove previous quarantine output

    if QUARANTINE_CSV.exists():

        QUARANTINE_CSV.unlink()

    total_source_rows = 0

    total_valid_rows = 0

    total_quarantined_rows = 0

    first_quarantine_write = True

    running_summary = {}

    # Process each chunk using the generator

    for chunk_index, chunk_df in stream_claims_chunks(
        INPUT_CSV,
        CHUNK_SIZE
    ):

        total_chunk_rows = len(chunk_df)

        total_source_rows += total_chunk_rows

        # Normalize data

        chunk_df = normalize_chunk(chunk_df)

        # Validate data

        valid_df, quarantine_df = validate_claims(
            chunk_df
        )

        valid_count = len(valid_df)

        quarantine_count = len(quarantine_df)

        total_valid_rows += valid_count

        total_quarantined_rows += quarantine_count

        # Export rejected records incrementally

        first_quarantine_write = export_quarantine(
            quarantine_df,
            first_quarantine_write
        )

        # Calculate revenue

        valid_df = calculate_revenue(valid_df)

        # Aggregate valid records

        running_summary = update_running_summary(
            valid_df,
            running_summary
        )

        # Progress logging

        logger.info(
            "Chunk %s | rows=%s | valid=%s | quarantined=%s",
            chunk_index,
            total_chunk_rows,
            valid_count,
            quarantine_count
        )

        del chunk_df
        del valid_df
        del quarantine_df

    # Load consolidated results

    load_summary_to_database(
        running_summary
    )

    # Perform final reconciliation

    reconcile_records(
        total_source_rows,
        total_valid_rows,
        total_quarantined_rows,
        running_summary
    )

    return {
        "total_source_rows": total_source_rows,
        "total_valid_rows": total_valid_rows,
        "total_quarantined_rows": total_quarantined_rows,
        "summary_rows": len(running_summary)
    }


# =====================================================================
# STEP 15: MAIN FUNCTION
# =====================================================================

def main():

    start_time = None

    try:

        logger.info(
            "chunked_claims_processor.py started."
        )

        # Step 1

        log_step_start(
            1,
            "Reading configuration file"
        )

        log_step_success(1)

        # Step 2

        log_step_start(
            2,
            "Connecting to PostgreSQL"
        )

        connect_database()

        log_step_success(2)

        # Step 3

        log_step_start(
            3,
            "Initializing database table"
        )

        initialize_database()

        log_step_success(3)

        # Step 4

        log_step_start(
            4,
            "Starting memory and execution monitoring"
        )

        tracemalloc.start()

        start_time = time.perf_counter()

        log_step_success(4)

        # Step 5

        log_step_start(
            5,
            "Reading and processing claims in chunks"
        )

        results = process_claims()

        log_step_success(5)

        # Step 6

        log_step_start(
            6,
            "Generating processing summary"
        )

        logger.info("=" * 65)

        logger.info("PROCESSING SUMMARY")

        logger.info(
            "Total claims processed: %s",
            results["total_source_rows"]
        )

        logger.info(
            "Valid claims: %s",
            results["total_valid_rows"]
        )

        logger.info(
            "Quarantined claims: %s",
            results["total_quarantined_rows"]
        )

        logger.info(
            "Summary rows inserted: %s",
            results["summary_rows"]
        )

        logger.info(
            "Database table: stg_claims_territory_summary"
        )

        logger.info(
            "Quarantine file: %s",
            QUARANTINE_CSV
        )

        log_step_success(6)

        return 0

    except Exception:

        logger.exception(
            "CHUNKED CLAIMS PROCESSING FAILED."
        )

        return 1

    finally:

        if start_time is not None:

            execution_time = (
                time.perf_counter() - start_time
            )

            current_memory, peak_memory = (
                tracemalloc.get_traced_memory()
            )

            peak_memory_mb = (
                peak_memory / (1024 * 1024)
            )

            tracemalloc.stop()

            logger.info(
                "Execution Time: %.2f seconds",
                execution_time
            )

            logger.info(
                "Peak Memory Usage: %.2f MB",
                peak_memory_mb
            )

        if engine is not None:

            engine.dispose()

        from datetime import datetime

        logger.info(
            "chunked_claims_processor.py completed at %s",
            datetime.now().strftime("%d/%m/%Y %H:%M:%S")
        )

        logger.info("=" * 65)


# =====================================================================
# SCRIPT ENTRY POINT
# =====================================================================

if __name__ == "__main__":

    sys.exit(main())
