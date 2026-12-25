
# =====================================================================
# BATCH 16 - PYTHON TASK 8
#
# SAMPLE PHARMACEUTICAL CLAIMS DATA GENERATOR
#
# Project      : Pharmaceutical Claims Processing Pipeline
# Objective    : Generate 250,000 synthetic pharmaceutical claims
#                containing valid and invalid records for testing
#                chunk-based processing and data validation.
#
# Created By   : Santhosh Kumar
# Created Date : 25-12-2026
# Modified Date: 25-12-2026
#
# =====================================================================
#
# PSEUDOCODE:
#
# Step 1 : Import required Python libraries.
# Step 2 : Define project paths and dataset parameters.
# Step 3 : Create the incoming data directory.
# Step 4 : Configure console and file logging.
# Step 5 : Define pharmaceutical drug codes and territories.
# Step 6 : Generate randomized claim records.
# Step 7 : Introduce controlled data-quality anomalies.
# Step 8 : Write records incrementally into the CSV file.
# Step 9 : Validate the generated file and record count.
# Step 10: Generate the final execution summary.
#
# =====================================================================


# =====================================================================
# STEP 1: IMPORT REQUIRED PYTHON LIBRARIES
# =====================================================================

import sys
import csv
import random
import logging

from pathlib import Path
from datetime import date, timedelta, datetime


# =====================================================================
# STEP 2: DEFINE PROJECT PATHS AND DATASET PARAMETERS
# =====================================================================

BASE_DIR = Path(__file__).resolve().parent.parent

OUTPUT_DIR = BASE_DIR / "data" / "incoming"

OUTPUT_FILE = OUTPUT_DIR / "wholesaler_claims_250k.csv"

LOG_DIR = BASE_DIR / "logs"

LOG_FILE = LOG_DIR / "sample_claims_generator.log"

TOTAL_RECORDS = 250000

RANDOM_SEED = 42

random.seed(RANDOM_SEED)


# =====================================================================
# STEP 3: CREATE REQUIRED DIRECTORIES
# =====================================================================

OUTPUT_DIR.mkdir(
    parents=True,
    exist_ok=True
)

LOG_DIR.mkdir(
    parents=True,
    exist_ok=True
)


# =====================================================================
# STEP 4: CONFIGURE LOGGING
# =====================================================================

logger = logging.getLogger("SAMPLE_CLAIMS_GENERATOR")

logger.setLevel(logging.INFO)

logger.handlers.clear()

formatter = logging.Formatter(
    "%(asctime)s | %(levelname)s | %(message)s"
)

console_handler = logging.StreamHandler(sys.stdout)

console_handler.setFormatter(formatter)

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
# STEP 5: DEFINE PHARMACEUTICAL MASTER DATA
# =====================================================================

DRUG_CODES = [
    "DRG-ONC-01",
    "DRG-IMM-02",
    "DRG-CRD-03",
    "DRG-NEU-04",
    "DRG-ONC-05"
]

VALID_TERRITORIES = [
    "NORTH",
    "SOUTH",
    "EAST",
    "WEST"
]

# Include casing and whitespace variations for normalization testing.

TERRITORY_VARIANTS = [
    "NORTH",
    "SOUTH",
    "EAST",
    "WEST",
    " north ",
    " south ",
    "east",
    "west"
]

# Invalid territories for validation testing.

INVALID_TERRITORIES = [
    "CENTRAL",
    "UNKNOWN",
    "INVALID"
]

DRUG_PRICES = {
    "DRG-ONC-01": 950.00,
    "DRG-IMM-02": 680.00,
    "DRG-CRD-03": 150.00,
    "DRG-NEU-04": 420.00,
    "DRG-ONC-05": 1200.00
}

START_DATE = date(2026, 1, 1)

END_DATE = date(2026, 12, 31)

DATE_RANGE = (
    END_DATE - START_DATE
).days


# =====================================================================
# STEP 6: GENERATE INDIVIDUAL CLAIM RECORDS
# =====================================================================

def generate_claim_record(record_number):

    claim_id = f"CLM-{record_number:06d}"

    drug_code = random.choice(
        DRUG_CODES
    )

    territory = random.choice(
        TERRITORY_VARIANTS
    )

    # Introduce invalid territories in approximately 1% of records.

    if random.random() < 0.01:

        territory = random.choice(
            INVALID_TERRITORIES
        )

    # Generate vial quantities.

    vials_qty = random.randint(
        1,
        20
    )

    # Introduce invalid quantities in approximately 1% of records.

    if random.random() < 0.01:

        vials_qty = random.choice(
            [0, -1, -5]
        )

    # Drug-specific unit price.

    unit_price_usd = DRUG_PRICES[
        drug_code
    ]

    # Generate rebate percentages.

    rebate_pct = round(
        random.uniform(0, 20),
        2
    )

    # Introduce missing rebate values.

    if random.random() < 0.03:

        rebate_pct = ""

    # Introduce invalid rebate values.

    elif random.random() < 0.02:

        rebate_pct = round(
            random.uniform(25.1, 40.0),
            2
        )

    # Generate random claim dates in 2026.

    random_days = random.randint(
        0,
        DATE_RANGE
    )

    claim_date = (
        START_DATE + timedelta(days=random_days)
    )

    return [
        claim_id,
        drug_code,
        territory,
        vials_qty,
        unit_price_usd,
        rebate_pct,
        claim_date.isoformat()
    ]


# =====================================================================
# STEP 7: WRITE CLAIM RECORDS INCREMENTALLY
# =====================================================================

def generate_sample_claims():

    headers = [
        "claim_id",
        "drug_code",
        "territory",
        "vials_qty",
        "unit_price_usd",
        "rebate_pct",
        "claim_date"
    ]

    records_generated = 0

    logger.info(
        "Sample claims generation started."
    )

    with open(
        OUTPUT_FILE,
        mode="w",
        newline="",
        encoding="utf-8"
    ) as csv_file:

        writer = csv.writer(csv_file)

        writer.writerow(headers)

        for record_number in range(
            1,
            TOTAL_RECORDS + 1
        ):

            record = generate_claim_record(
                record_number
            )

            writer.writerow(record)

            records_generated += 1

            # Log progress every 25,000 records.

            if records_generated % 25000 == 0:

                logger.info(
                    "Records generated: %s / %s",
                    records_generated,
                    TOTAL_RECORDS
                )

    return records_generated


# =====================================================================
# STEP 8: VALIDATE GENERATED CSV FILE
# =====================================================================

def validate_generated_file(records_generated):

    if not OUTPUT_FILE.exists():

        raise FileNotFoundError(
            "Generated CSV file was not found."
        )

    file_size = OUTPUT_FILE.stat().st_size

    with open(
        OUTPUT_FILE,
        mode="r",
        newline="",
        encoding="utf-8"
    ) as csv_file:

        reader = csv.reader(csv_file)

        header = next(reader)

        actual_records = sum(
            1 for _ in reader
        )

    if actual_records != TOTAL_RECORDS:

        raise ValueError(
            "Generated record count does not match expected count."
        )

    if records_generated != actual_records:

        raise ValueError(
            "Record generation and file validation counts do not match."
        )

    if len(header) != 7:

        raise ValueError(
            "Unexpected number of CSV columns."
        )

    logger.info(
        "Generated CSV file validated successfully."
    )

    logger.info(
        "Output file: %s",
        OUTPUT_FILE
    )

    logger.info(
        "File size: %.2f MB",
        file_size / (1024 * 1024)
    )

    logger.info(
        "Validated records: %s",
        actual_records
    )

    return actual_records


# =====================================================================
# STEP 9: MAIN FUNCTION
# =====================================================================

def main():

    try:

        logger.info(
            "generate_sample_claims.py started at %s",
            datetime.now().strftime("%d/%m/%Y %H:%M:%S")
        )

        # Step 1

        log_step_start(
            1,
            "Importing required Python libraries"
        )

        log_step_success(1)

        # Step 2

        log_step_start(
            2,
            "Defining project paths and dataset parameters"
        )

        log_step_success(2)

        # Step 3

        log_step_start(
            3,
            "Creating required directories"
        )

        log_step_success(3)

        # Step 4

        log_step_start(
            4,
            "Configuring logging"
        )

        log_step_success(4)

        # Step 5

        log_step_start(
            5,
            "Defining pharmaceutical master data"
        )

        log_step_success(5)

        # Step 6

        log_step_start(
            6,
            "Generating pharmaceutical claim records"
        )

        log_step_success(6)

        # Step 7

        log_step_start(
            7,
            "Writing sample claims to CSV"
        )

        records_generated = generate_sample_claims()

        logger.info(
            "Total records generated: %s",
            records_generated
        )

        log_step_success(7)

        # Step 8

        log_step_start(
            8,
            "Validating generated CSV file"
        )

        actual_records = validate_generated_file(
            records_generated
        )

        log_step_success(8)

        # Step 9

        log_step_start(
            9,
            "Generating final execution summary"
        )

        logger.info("=" * 65)

        logger.info("SAMPLE CLAIMS GENERATION SUMMARY")

        logger.info(
            "Total records generated: %s",
            records_generated
        )

        logger.info(
            "Total records validated: %s",
            actual_records
        )

        logger.info(
            "Output file: %s",
            OUTPUT_FILE
        )

        logger.info(
            "Status: SUCCESS"
        )

        logger.info("=" * 65)

        log_step_success(9)

        return 0

    except Exception:

        logger.exception(
            "SAMPLE CLAIMS GENERATION FAILED."
        )

        return 1

    finally:

        logger.info(
            "generate_sample_claims.py completed at %s",
            datetime.now().strftime("%d/%m/%Y %H:%M:%S")
        )


# =====================================================================
# SCRIPT ENTRY POINT
# =====================================================================

if __name__ == "__main__":

    sys.exit(main())
