from dagster import AssetExecutionContext
from dagster_dbt import DbtCliResource, dbt_assets

from .project import dbt_dwh_assets_project


@dbt_assets(manifest=dbt_dwh_assets_project.manifest_path)
def dbt_dwh_assets_dbt_assets(context: AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()
    