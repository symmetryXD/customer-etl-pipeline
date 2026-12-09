# Customer Data ETL Pipeline with PII Masking

A batch ETL pipeline that ingests messy customer data from **CSV, JSON and XML**, cleans and validates it with **Python and Pandas**, **masks PII**, quarantines bad rows with reasons, and loads the result into **Parquet** and **MongoDB** using idempotent upserts. Every run writes a **lineage record**, and the whole thing is orchestrated by a **Bash** script and covered by **pytest**.

All data is synthetic (generated with Faker), so there is no real personal data anywhere in the repo.

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A[customers_crm.csv]
        B[customers_web.json]
        C[customers_legacy.xml]
    end
    A & B & C --> E[Extract<br/>map to canonical schema<br/>add source file + row]
    E --> S[Standardise<br/>trim, case, dates, phones]
    S --> V{Validate}
    V -- invalid --> Q[(rejected.csv<br/>reason per row)]
    V -- valid --> D{Deduplicate<br/>by customer_id}
    D -- duplicate --> Q
    D -- unique --> P[PII controls<br/>mask / hash / redact]
    P --> PQ[(Parquet)]
    P --> M[(MongoDB<br/>upsert by customer_id)]
    E & V & D & P --> L[(Run log / lineage<br/>JSON file + pipeline_runs)]
```

## Quick start (Linux)

This project uses [uv](https://docs.astral.sh/uv/) to manage Python and dependencies.

```bash
# one-time: install uv
curl -LsSf https://astral.sh/uv/install.sh | sh

uv sync                                     # creates .venv and installs everything from uv.lock

# 1. No database needed: Parquet + quarantine + run log only
./run_pipeline.sh --regen --no-mongo

# 2. With MongoDB
docker compose up -d
export PII_SALT="choose-a-long-random-string"
./run_pipeline.sh
```

You can also call the commands directly: `uv run etl-generate --rows 1000` and `uv run etl-pipeline --no-mongo`.

`run_pipeline.sh` generates sample data on first run (use `--regen` for a fresh set), runs the pipeline through `uv run`, and prints a summary. Settings are environment variables: `MONGO_URI`, `MONGO_DB`, `PII_SALT`, `ROWS`, `SEED`.

Example output (1,000 customers, seed 42):

```
rows extracted  : 1030
rows loaded     : 903
rows rejected   : 127
    missing_email             31
    invalid_email             31
    duplicate_customer_id     27
    invalid_signup_date       24
    missing_full_name         10
    signup_date_out_of_range  6
phones nulled   : 31
```

1,030 rows because the generator adds 30 duplicate records to the 1,000 customers. A row can fail several rules at once, so the reason counts add up to more than the number of rejected rows.

Check the data in MongoDB:

```bash
docker exec -it customer-etl-mongo mongosh customer_etl --eval '
  db.customers.countDocuments();
  db.customers.findOne();
  db.pipeline_runs.find({}, {run_id:1, status:1, counts:1}).sort({started_at:-1}).limit(3)'
```

## What the pipeline does

| Stage | What happens | Code |
|---|---|---|
| **Extract** | Reads CSV, JSON and XML. Each source uses different field names (`signupDate`, `signup_date`, `email_address`...), mapped onto one canonical schema. Fails with a clear error if required columns are missing. Tags every row with `source_file` and `source_row`. | `extract.py` |
| **Standardise** | Trims whitespace, lowercases emails, uppercases IDs, parses three date formats, normalises Indian mobile numbers to `+91XXXXXXXXXX`. | `transform.py` |
| **Validate** | Rules: required fields present, email matches a regex, signup date exists and is between 2015-01-01 and today. A bad phone number is **nulled, not rejected** (phone is optional). | `transform.py` |
| **Deduplicate** | One row per `customer_id`; keeps the most complete record (earliest wins ties). Dropped duplicates are quarantined too. | `transform.py` |
| **PII controls** | See below. | `pii.py` |
| **Load** | Writes Parquet, writes `rejected.csv`, upserts into MongoDB, records the run. | `load.py` |
| **Orchestrate** | Runs the stages in order, enforces the row-count invariant, writes the lineage record even if the run fails. | `pipeline.py`, `run_pipeline.sh` |

### PII handling (data minimisation)

| Field | Treatment | Example |
|---|---|---|
| email | masked + salted SHA-256 hash (so you can still join on it) | `r***@gmail.com` |
| phone | keep country code and last 4 digits | `+91******3210` |
| name | initials only | `R*** K***` |
| address | dropped; only the postal code is kept | `411001` |
| free-text notes | emails and phone numbers redacted in place | `Prefers calls on [REDACTED_PHONE]` |

The raw data is also **scanned for PII** before any masking, and the counts per column are written to the run log (`pii_detected_in_raw`). `rejected.csv` contains no PII either: it holds only `source_file`, `source_row`, `customer_id` and `reject_reason`, which is enough to find the record in the source.

## Design decisions

- **Idempotent loads.** MongoDB documents are upserted with `_id = customer_id`. Re-running on the same input changes nothing but `last_run_id` and `updated_at`; `first_loaded_at` is set once with `$setOnInsert`. There is a test for this.
- **Nothing disappears silently.** Every extracted row ends up either loaded or in `rejected.csv`, and the pipeline raises an error if `extracted != loaded + rejected`.
- **Fail fast.** If MongoDB is requested but unreachable, the run stops before doing any work, with a hint to use `--no-mongo`.
- **Lineage at two levels.** Per run: source files with row counts and SHA-256 checksums, counts at each stage, reject reasons, PII detected, outputs. Per record: `source_file`, `source_row` and `last_run_id` stored on each document.
- **Documented assumption:** `03/04/2024` is read as day-first (3 April). The date formats live in one constant in `transform.py`.
- **ETL rather than ELT** on purpose: PII is masked *before* it is stored anywhere.

## Lineage record

One JSON file per run in `data/output/runs/` (also inserted into the `pipeline_runs` collection). A full example is in [`docs/sample_run.json`](docs/sample_run.json).

## Tests

```bash
uv run pytest
```

48 tests covering date and phone parsing, every validation rule, deduplication, masking and redaction, the three file formats, the row-count invariant, absence of raw PII in outputs, idempotent MongoDB upserts, and failed-run logging. MongoDB is simulated with `mongomock` in tests; use `docker compose up -d` to try the real thing. `pymongo` is pinned below 4.11 in the dev group because `mongomock` does not support newer releases yet (see `pyproject.toml`).

## Project layout

```
.
├── run_pipeline.sh          # Bash entry point (uses uv run)
├── docker-compose.yml       # local MongoDB
├── pyproject.toml           # dependencies, entry points, pytest config
├── uv.lock                  # exact locked versions
├── src/etl/
│   ├── generate_data.py     # synthetic messy data (CSV, JSON, XML)
│   ├── extract.py
│   ├── transform.py
│   ├── pii.py
│   ├── load.py
│   └── pipeline.py
├── tests/
└── docs/sample_run.json
```

## Possible next steps

- Schedule it with Airflow or cron, and run it on newly arriving files only
- Validate input against a JSON Schema or Avro schema instead of hand-written column checks
- Deduplicate on email or fuzzy name as well as `customer_id`
- Vectorise the row-level validation for much larger files, or move to chunked reads / PySpark
- Load into a warehouse (Postgres, BigQuery) alongside MongoDB
