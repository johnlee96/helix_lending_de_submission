# AI Collaboration Log

> This file is mandatory. Submissions without it will not be evaluated.
> Use this template or write your own format — the structure matters less
> than the substance.

---

## Tools used

List the GenAI tools you used in this assessment and what you used each for.

Example:
- ChatGPT (GPT-4o): exploratory prompting, brainstorming schema options
- GitHub Copilot: in-editor autocomplete while writing transformation code
- Cursor: refactoring passes and test scaffolding

Tools used:
- IDE: VS Code
- Agent: GitHub Copilot
- mode: Agent
- model: Auto

---

## Major prompts

You don't need to log every prompt. Log the ones that materially shaped the
work — the ones where you were figuring something out, not just typing
faster. 5–10 entries is about right.

For each:
- What you asked
- What you got
- What you did with it (used as-is, modified, rejected)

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
Constraint Error: Violates foreign key constraint because key "loan_id: L0115256" does not exist in the referenced table

due to the error above, remove the relationships_where from source, create a singular test to show all the keys that exist in payments table but not exist in loans table.

based on the descriptions in sources.yml, add more dbt tests, like accepted_values, accepted_range

**Got:**
**Did:**

### Prompt 4
**Asked:**
remove product_type data_Tests from source, add to stg_loans


### Prompt 5
**Asked:**
create a joined result using stg_loans left join stg_payments using loan_id, then create two dbt models that can answer these two questions:

- What is our 30-day delinquency rate by loan product?
- Which customers have payments inconsistent with their loan terms?
**Got:**
**Did:**
used as-is

### Prompt 6
**Asked:**
add elementary-data==0.24.1 in dependencies and create a dagster asset to output the result edr report after the dbt finish run

---

## Where the AI was wrong, incomplete, or wrong-but-plausible

**Minimum 2 examples.** This is the heart of the log. We want to see that
you read what the AI gave you and judged it, rather than accepting it.

### Prompt 1
**Context:**
I want AI to use the dg cli and dbt component in dagster
**What the AI suggested:**
AI suggested the dagster only and dbt component is not added
**What was wrong with it:**
SupersessionWarning: Function `dev_command` is superseded and its usage is discouraged. Use 'dg dev' instead.
**How I caught it:**
When I execute dagster dev
**What I did instead:**
Ask AI to use dg dev and at the same time use dbt component in Dagster

### Prompt 2
**Context:**
first prompt
**What the AI suggested:**
suggest the duckdb path to use ./dbt_project/local.duckdb
**What was wrong with it:**
dagster write data into two paths
./dagster_project/defs/.local_defs_state/DbtProjectComponent__dbt_project__/project/local.duckdb
./dbt_project/local.duckdb
**How I caught it:**
dagster ingested data, dbt also run success in dagster, but cannot be seen in local.duckdb
**What I did instead:**
find . -name "*.duckdb"
then hardcode the path with env for local (not the best way for production)

---

## Where I overrode the AI's suggestion

**Minimum 1 design or architectural decision.** Something where the AI's
default answer was technically correct but you chose differently. Tell us
why.

### Override 1
**The AI suggested:**
Ask AI to use dg dev and at the same time use dbt component in Dagster
**I chose instead:**
I fix the dagster snytax my own
**Reasoning:**
because AI still don't have the latest dagster documentation to help me write dagster code and fix at one shot

---

## Reflection (150–200 words)

1. Constraint Error: Violates foreign key constraint because key "loan_id: L0115256" does not exist in the referenced table
A: The dbt test is added in advance so the payments table cannot be ingested. I have to remove the foreign key constraint.

Where did you trust the AI in this work? Where did you refuse to? Why?
setup dagster dbt environment is really something we cannot rely on AI. I have to debug the error, slowly that I create on my own.

What surprised you about working with the AI on this assessment — positively
or negatively?
setup part, because it is depending on the tool itself, if the tool updated too frequent, then AI may not be up to date. but sql and python coding is definitely help a lot, we just need to validate the result

If you had this assessment to do again, how would you change how you used AI?
again i won't use it in the setup up, but creating mart model for analysis, create sql and tests.

(your reflection here)
