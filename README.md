# Helix Lending Data Engineering Submission

This repository contains a complete data pipeline for Helix Lending data ingestion and transformation.

## Project Structure

```
.
├── data/                          # Source data files
│   ├── loans.csv                  # Loan origination records
│   ├── payments.jsonl             # Payment events (newline-delimited JSON)
│   └── data_dictionary.md         # Schema documentation
├── dbt_project/                   # dbt project for transformation layer
│   ├── dbt_project.yml            # dbt configuration
│   ├── profiles.yml               # DuckDB connection config
│   ├── packages.yml               # Package dependencies
│   ├── models/
│   │   └── sources.yml            # Source definitions with tests
│   └── tests/                     # Custom test definitions
├── dagster_project/               # Dagster orchestration project
│   ├── pyproject.toml             # Project dependencies
│   ├── dagster.yaml               # Dagster configuration
│   └── dagster_project/
│       ├── assets/
│       │   └── __init__.py        # Asset definitions (ingestion)
│       └── definitions.py         # Dagster definitions
├── pyproject.toml                 # Root project dependencies
└── README.md                       # This file
```

## Quick Start

### 1. Install Dependencies

```bash
pip install -e .
```

This installs:
- Dagster 1.13.10 and related packages
- dbt-core 1.10.22 with dbt-duckdb adapter
- Data processing libraries (pandas, duckdb, python-dateutil)

### 2. Full Data Load (First Time)

```bash
# From dagster_project directory
cd dagster_project
python -m dagster dev
```

This starts the Dagster UI at http://localhost:3000

Then materialize the ingestion assets with full_load=True

### 3. Incremental Load (Subsequent Runs)

Subsequent runs will automatically perform incremental loads:
- **loans**: Loads rows where origination_date > existing max
- **payments**: Loads rows where timestamp > existing max

### 4. Run dbt Tests

```bash
cd dbt_project
dbt test
```

This validates:
- loans.loan_id is NOT NULL and UNIQUE
- payments.loan_id is NOT NULL with valid foreign key reference

## Data Pipeline Overview

### Phase 1: Ingestion (Dagster Assets)

Two Dagster assets load raw data into DuckDB:

**ingest_loans_csv**
- Reads data/loans.csv
- Creates/updates main.loans table
- Handles data type conversions and JSON fields
- Supports both full and incremental loads

**ingest_payments_jsonl**
- Reads data/payments.jsonl (newline-delimited JSON)
- Creates/updates main.payments table
- Handles nested JSON structures
- Supports both full and incremental loads

### Phase 2: Validation (dbt Tests)

The dbt project defines sources and tests:
- **loans source tests**: NOT NULL, UNIQUE on loan_id
- **payments source tests**: NOT NULL on loan_id, referential integrity check (FK → loans.loan_id)

### Phase 3: Transformation (dbt Models)

The dbt project can build models on top of the raw sources:
```sql
{% set loans = source('raw', 'loans') %}
{% set payments = source('raw', 'payments') %}
-- Build transformations here
```

## Data Schemas

See [dbt_project/README.md](dbt_project/README.md) for detailed schema information including:
- Column descriptions from data_dictionary.md
- Data type mappings
- Test configurations

## Configuration

### Database
- **Type**: DuckDB
- **Location**: `./local.duckdb` (created in workspace root)
- **Schema**: main

### Profiles
- **dbt profiles.yml**: Located in dbt_project/
- **Profile name**: dbt_project
- **Target**: dev (DuckDB local)

### Environment Variables

None required for basic setup. Optional for advanced configurations:
- Set `DAGSTER_HOME` to customize Dagster home directory
- Set `DBT_PROFILES_DIR` if using different dbt directory structure

## Key Design Decisions

### Data Type Handling
- **principal_amount, amount**: DECIMAL(12, 2) for financial accuracy
- **interest_rate**: DECIMAL(5, 2) for percentage values
- **timestamps**: TIMESTAMP with timezone support via dateutil.parser
- **JSON fields**: Stored as VARCHAR strings for flexibility

### Incremental Loading
- **Strategy**: Max timestamp/date tracking per table
- **loans**: Incremental on origination_date > max_existing_date
- **payments**: Incremental on timestamp > max_existing_timestamp
- **Error handling**: Malformed rows/JSON skipped gracefully

### Foreign Key Relationship
- **payments.loan_id** → **loans.loan_id**
- Enforced at database level (DuckDB FK constraints)
- Validated by dbt test: dbt_utils.referential_integrity

## Testing & Validation

### Data Quality Tests (dbt)
```bash
cd dbt_project
dbt test                           # Run all tests
dbt test --select source:raw       # Test raw sources only
```

### Manual Validation (DuckDB)
```bash
duckdb ./local.duckdb
SELECT COUNT(*) FROM main.loans;
SELECT COUNT(*) FROM main.payments;
SELECT COUNT(DISTINCT loan_id) FROM main.loans;
```

## Common Tasks

### Check Data Load Status
```bash
# In DuckDB
SELECT 
  'loans' as table_name,
  COUNT(*) as row_count,
  MAX(_loaded_at) as last_loaded
FROM main.loans
UNION ALL
SELECT 
  'payments' as table_name,
  COUNT(*) as row_count,
  MAX(_loaded_at) as last_loaded
FROM main.payments;
```

### Reset and Full Reload
```bash
# In Dagster UI, set full_load=True in asset config, then materialize
# Or via code:
config = {
    "ingest_loans_csv": {"config": {"full_load": True}},
    "ingest_payments_jsonl": {"config": {"full_load": True}}
}
```

### View dbt Manifest
```bash
cd dbt_project
dbt parse
# Manifest is in target/manifest.json
```

## Dependencies

### Core Versions
- Python: >=3.12
- Dagster: 1.13.10
- dagster-dbt: 0.29.10
- dbt-core: 1.10.22
- dbt-duckdb: 1.10.1
- DuckDB: >=1.1.0
- pandas: >=2.0.0
- python-dateutil: >=2.8.2

### dbt Packages
- dbt-utils: 1.1.1 (for referential_integrity test macro)

## Troubleshooting

### DuckDB Connection Issues
- Ensure local.duckdb file has proper permissions
- Check that the workspace root path is correct
- Verify DuckDB version compatibility (>=1.1.0)

### dbt Test Failures
- Run `dbt debug` to verify connection
- Check profiles.yml path matches dbt_project.yml
- Ensure source table names match in sources.yml

### Missing Data
- Check full_load flag setting in Dagster config
- Verify data files exist in data/ directory
- Check _loaded_at timestamp in tables

## Next Steps

1. **Customize Ingestion**: Modify asset configs for production paths/schedules
2. **Build Transformations**: Add dbt models in dbt_project/models/
3. **Add Tests**: Extend dbt tests for business logic validation
4. **Schedule Runs**: Configure Dagster sensors/schedules for automation
5. **Deploy**: Push to Dagster Cloud or self-hosted Dagster instance

## Support

For detailed information on specific components, see:
- [dbt_project/README.md](dbt_project/README.md) - dbt setup and testing
- [dagster_project/README.md](dagster_project/README.md) - Asset definitions and schema
- [data/data_dictionary.md](data/data_dictionary.md) - Source data schemas
