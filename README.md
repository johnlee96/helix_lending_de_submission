# Helix Lending Data Engineering Submission

This repository implements a small local analytics stack for Helix Lending using Dagster, dbt, DuckDB, and Elementary.
Raw CSV and JSONL files are ingested into DuckDB by Dagster assets, dbt models transform that data into staging and mart layers, and an Elementary HTML report is generated after dbt finishes.

## Project Structure

```text
.
├── data/
│   ├── loans.csv
│   ├── payments.jsonl
│   └── data_dictionary.md
├── dagster_project/
│   ├── assets.py
│   ├── definitions.py
│   └── defs/
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── packages.yml
│   ├── macros/
│   ├── models/
│   │   ├── staging/
│   │   ├── intermediate/
│   │   └── marts/
│   └── tests/
├── output/
├── tests/
├── pyproject.toml
└── README.md
```

## What Is In This Repo

- `data/` contains the source files and the data dictionary.
- `dagster_project/` contains orchestration, ingestion assets, and the Dagster definitions entry point.
- `dbt_project/` contains the transformation models, source definitions, tests, and dbt profile.
- `output/` contains the elementary report and dbt docs as a result of elt job, the mart layer can be found in ./dbt_project/models/marts/.
- `tests/` at the repository root contains nothing because I am using mainly dbt tests and they are found in ./dbt_project/tests/ sql files or ./dbt_project/models/ yml file.

The main Dagster assets are `loans`, `payments`, and `elementary_report`.
The dbt layers are split into staging, intermediate, and mart models so the business logic stays readable and testable.

## How To Run It

### 1. Install dependencies

Use the locked environment if possible:

```bash
uv sync
```

### 2. Set the DuckDB path for dbt and Elementary

The dbt profile expects `DBT_DUCKDB_PATH` to point at the DuckDB file used by this project.
Replace the .env in the repository root and execute the following:
```bash
set -a;source .env;set +a
```

or add `DBT_DUCKDB_PATH` when executing dbt cli:
```bash
cd dbt_project
DBT_DUCKDB_PATH="/Users/jiunherng.lee/Downloads/helix_lending_de_submission/dbt_project/local.duckdb" dbt docs generate --static --target-path ../output
```

### 3. Start Dagster

Run Dagster from the repository root:

```bash
source .venv/bin/activate
dg dev
```

Materialize the `elt_job` assets in Dagster to load the source data, build the dbt models, and generate the Elementary report.

### 4. Run dbt directly

If you want to run dbt without Dagster, use the dbt project directory and the same DuckDB path:

```bash
cd dbt_project
dbt build
```

To run only tests:

```bash
dbt test
```

To run only unit tests:

```bash
dbt test --select "test_type:unit"
```

### 5. Generate the Elementary report directly

The report asset runs Elementary after dbt completes, but you can also generate the report manually:

```bash
cd dbt_project
edr report
```

## Architectural Choices

### Dagster for orchestration
Dagster is the orchestration layer because it gives a single asset graph for raw ingestion, dbt transformations, and report generation.
That makes the pipeline easy to run locally and makes lineage visible in one place.

### Python ingestion assets for raw files
The raw inputs are file-based, so Python assets are the simplest way to parse CSV and JSONL, normalize types, and upsert rows into DuckDB.
Keeping ingestion in Python also makes incremental loading logic explicit instead of hiding it inside SQL.

### dbt for transformation logic
The transformation layer is split into dbt models because dbt is good at declarative SQL, documentation, and testable model layers.
Staging models normalize raw fields, an intermediate model creates the joined loan-payment grain, and mart models answer the business questions.

### DuckDB as the local warehouse
DuckDB keeps the project self-contained and avoids external infrastructure.
It is also fast enough for repeated local development and simple enough to keep the setup light.

### Elementary for post-run observability
Elementary is used to generate a readable HTML report after dbt test runs.
That provides a quick way to review test and run outcomes without opening dbt artifacts manually.

## Dependency Justification

- `dagster==1.13.10` is the orchestration engine that defines and runs the asset graph.
- `dagster-dg-cli==1.13.10` is needed because this project uses the newer `dg` workflow for local Dagster development.
- `dagster-dbt==0.29.10` connects the dbt project to Dagster so the dbt models appear as assets.
- `dagster-webserver==1.13.10` provides the local Dagster UI used to inspect and materialize assets.
- `dbt-core==1.10.22` compiles and runs the dbt models, tests, and artifacts.
- `dbt-duckdb==1.10.1` lets dbt talk to the local DuckDB warehouse without any external database service.
- `elementary-data==0.24.1` generates the Elementary observability report from dbt artifacts and test results.
- `pandas==3.0.3` makes the file ingestion code simpler for CSV and JSONL parsing.
- `ipykernel` is included so the project can be explored interactively in notebooks when debugging locally.

## Known Limitations

- The project is intentionally local-first, so it uses DuckDB on disk instead of a managed warehouse.
- DuckDB file locking can interrupt dbt runs if another client, such as DBeaver, already has the database open.
- As the live data source link is currently unavailable, the ingestion process is simulated using a data seed approach. The data is stored in the repository for easy ingestion. For production deployment, this will need to be replaced by an API or a dedicated connector to fetch data from the actual data source.
- No scheduler has been created into this pipeline yet, it is currently running on-demand/manually.
- The ingestion logic is incremental by timestamp or date, so late-arriving backfills will not be picked up automatically unless you run a full reload.

## What I Would Do With More Time

- I would add more dbt unit tests and end to end tests.
- I would do pytest on the ingestion part to make sure there is no edge case during incremental loading.
- I would add a small CI workflow that runs Dagster checks, dbt build/test, and Elementary report generation on every pull request.
- I would host the elementary report and dbt docs for example in github pages.
- I would finish scheduling the Dagster job on a fixed interval.
- I would check with end users in advance to understand the incomplete data in loans table.
