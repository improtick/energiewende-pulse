FROM astrocrpublic.azurecr.io/runtime:3.4-1

# dbt gets its own virtualenv, so its dependencies never clash with Airflow's. Cosmos calls it by path.
RUN python -m venv dbt_venv && dbt_venv/bin/pip install --no-cache-dir "dbt-databricks>=1.13.1,<2"
