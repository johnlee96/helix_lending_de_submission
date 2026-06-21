from pathlib import Path

from dagster import Definitions, define_asset_job, load_from_defs_folder

from dagster_project.assets import elementary_report, loans, payments

elt_job = define_asset_job(
    "elt_job",
    selection="*",
)

defs = Definitions.merge(
    Definitions(
        assets=[loans, payments, elementary_report],
        jobs=[elt_job],
    ),
    load_from_defs_folder(project_root=Path(__file__).parent.parent),
)
