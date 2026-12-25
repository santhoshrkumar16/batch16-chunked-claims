Batch 16 – Python Task 8

Chunked Processing of Large Pharmaceutical Claims

Created By: Santhosh Kumar

Project Overview

This project demonstrates memory-efficient processing of a large pharmaceutical wholesaler claims dataset using Python chunk processing and generators.

Key Features

Generation of 250,000 synthetic pharmaceutical claims.

Chunk-based CSV reading using Pandas.

Data cleaning and normalization.

Validation of pharmaceutical claim records.

Quarantine of invalid records.

Calculation of gross and net sales.

Aggregation by territory and drug code.

PostgreSQL database integration.

Reconciliation and memory monitoring.

Project Structure

batch16-chunked-claims/
├── config/
├── data/
│   └── incoming/
├── logs/
├── output/
├── sql/
│   └── create_claims_summary_table.sql
└── src/
    ├── generate_sample_claims.py
    └── chunked_claims_processor.py

Technologies Used

Python

Pandas

PostgreSQL

SQLAlchemy

Generators

CSV processing

Python logging

Execution

Generate the sample dataset:

python src/generate_sample_claims.py

Run the chunked processor:

python src/chunked_claims_processor.py

Git Branches

main

feature/chunked-claims-processing