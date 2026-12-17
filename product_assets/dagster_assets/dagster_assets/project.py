from pathlib import Path

from dagster_dbt import DbtProject

dbt_dwh_assets_project = DbtProject(
    project_dir=Path(__file__).joinpath("..", "..", "..", "dbt_dwh_assets").resolve(),
    packaged_project_dir=Path(__file__).joinpath("..", "..", "dbt-project").resolve(),
)
dbt_dwh_assets_project.prepare_if_dev()