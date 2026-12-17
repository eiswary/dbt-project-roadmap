from setuptools import find_packages, setup

setup(
    name="dagster_assets",
    version="0.0.1",
    packages=find_packages(),
    package_data={
        "dagster_assets": [
            "dbt-project/**/*",
        ],
    },
    install_requires=[
        "dagster",
        "dagster-cloud",
        "dagster-dbt",
        "dbt-core<1.12",
        "dbt-bigquery<1.12",
    ],
    extras_require={
        "dev": [
            "dagster-webserver",
        ]
    },
)