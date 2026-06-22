# AI Collaboration Log

> This file is mandatory. Submissions without it will not be evaluated.

## Tools used

- VS Code
- GitHub Copilot: Agent mode and Auto model

## Major prompts

### Prompt 1
**Asked:**

role: you are analytics engineer, expert in dagster (1.13.10 (core) / 0.29.10 (libraries)]), dbt core (1.10.22) and dbt-duckdb (1.10.1). use dagster-expert skills and using-dbt-for-analytics-engineering skills for the following tasks.
context: you need to ingest loans.csv and payments.jsonl (from data folder) into duckdb as tables, the table schema follows both specified in data_dictionary.md and accepted by duckdb. loan_id from loans table is the primary key so add dbt tests not_null and unique, the loan_id in payments table is the foreign key so add test not null and referential integrity check using dbt_utils package.
actions: 
1. create dbt project named dbt_project, with profiles.yml type duckdb and path './local.duckdb', with sources.yml adding loans and payments tables with description given in data_dictionary, add any relevant dbt tests specified in the context, add packages.yml to add required packages
2. create dagster project named dagster_project with dbt component, dbt will depends on two dagster assets, one asset to ingest loans.csv into duckdb as loans table, another asset to ingest payments.jsonl into duckdb as payments table. define and create the table schema in advance, write incremental ingestion code (create and full load if tables not exist, ingest loans where origination_date > existing origination_date and ingest payment where timestamp > existing timestamp)

create all the required dependencies in pyproject.toml

**Got:**
[SETUP_COMPLETE](SETUP_COMPLETE.md)

**Did:**
modified
1. Remove irrelevant files (dbt test README.md and dagster_project README.md)
2. Update versions (e.g. dbt_utils from 1.1.1 to 1.4.0)
3. Fix dbt tests reference (dbt_utils.referential_integrity to dbt_utils.relationships_where)

### Prompt 2
**Asked:** 

Context: 
1. SupersessionWarning: Function `dev_command` is superseded and its usage is discouraged. Use 'dg dev' instead.
2. dbt component is not used in Dagster

actions:
1. add dg cli into the dependencies and make sure I can execute dg dev successfully without any error
2. add dbt component defs.yml and add load_from_defs_folder into the definitions.py

**Got:**
dagster-dg-cli added in pyproject.toml and dbt component is added and replace dbt_assets

**Did:**
used as-is

### Prompt 3
**Asked:**
Remove the source-level referential test that failed during payments ingestion, add a singular test for unmatched `loan_id` values, and add more source tests like `accepted_values` and `accepted_range`.

**Got:**
A recommendation to move away from the failing foreign-key-style source test.

**Did:**
use as-is

### Prompt 4
**Asked:**
Move `product_type` validation out of the raw source and into `stg_loans`.

**Got:**
A staging-layer validation plan.

**Did:**
use as-is

### Prompt 5
**Asked:**
Build a joined result from `stg_loans` and `stg_payments`, then create two mart models for delinquency by product and payment inconsistency by customer.

**Got:**
A layered model plan with an intermediate join and two marts.

**Did:**
use as-is

### Prompt 6
**Asked:**
Add `elementary-data==0.24.1` and create a Dagster asset that outputs the Elementary report after dbt finishes.

**Got:**
A report-generation asset, but the first attempt produced a blank report.

**Did:**
modified
I corrected the profile/schema assumptions and aligned Elementary with the same DuckDB file used by dbt.

### Prompt 7
**Asked:**
Add dbt unit tests for transformation logic and at least one dbt end-to-end test on a small fixture.

**Got:**
Unit-test scaffolding, but the first draft was unstable and kept shifting the model logic.

**Did:**
modified
I stop the agent from keep running, keep the only unit test that working.

## Where the AI was wrong, incomplete, or wrong-but-plausible

### Wrong example 1
**Context:**
I needed the Dagster dev workflow to use `dg` and the dbt component.

**What the AI suggested:**
It suggested the older Dagster setup.

**What was wrong with it:**
It should have suggested at least the dbt component since i have mentioned in the first prompt.

**How I caught it:**
Dagster emitted a supersession warning when I ran the project.

**What I did instead:**
I switched to `dg dev` and component-based dbt loading, manually fix.

### Wrong example 2
**Context:** I needed Dagster and dbt to share the same DuckDB file.

**What the AI suggested:**
A simple `./dbt_project/local.duckdb` path assumption.

**What was wrong with it:**
dagster write data into two paths
./dagster_project/defs/.local_defs_state/DbtProjectComponent__dbt_project__/project/local.duckdb
./dbt_project/local.duckdb
**How I caught it:**
dagster ingested data, dbt also run success in dagster, but cannot be seen in local.duckdb
**What I did instead:**
find . -name "*.duckdb"
then hardcode the path with env for local (not the best way for production)


## Where I overrode the AI's suggestion

### Override 1
**The AI suggested:**
Keep the old Dagster approach and patch only the warning.

**I chose instead:**
I rewired the project around the current `dg` workflow and component-based dbt loading.

**Reasoning:**
That matches the current Dagster direction better and avoids building on deprecated behavior.

## Reflection (150–200 words)

For the constraint error (foreign key loan_id: L0115256 not found in the referenced table), the dbt test was added in advance before I asked AI, and as a result the ingestion of the payments table was blocked. I didn't need AI to tell me, the dbt test I added in advance already indicated that the data was incomplete.

I refused to trust AI for environment setup. Configuring the Dagster-dbt integration required hands-on debugging that AI couldn't reliably guide, small mismatches like main_elementary vs elementary across profiles.yml and dbt_project.yml would be easy to miss without prior dbt familiarity. AI falls behind on tooling that updates frequently, setup guidance became unreliable. I also won't use the AI result directly when documenting, I will use it to create the first draft then add my own words.

But for logic and queries, it was genuinely useful. I relied on it heavily for SQL and Python coding, it accelerated development significantly, though I always validated the output.

If I repeated this assessment, I would skip AI entirely for setup, and lean on it more deliberately for mart model logic, SQL transforms, and test writing.
