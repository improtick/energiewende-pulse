"""Daily Energiewende pipeline. Airflow decides when and in which order; Databricks does the work.

    smard_daily (Databricks job: land SMARD -> Silver) --+
                                                         +--> dbt_gold (one Airflow task per dbt model + its tests)
    ev_ingest   (Databricks job: Kafka -> Bronze -> Silver) +

Runs every day at 06:00 UTC for the previous UTC day. Every step is idempotent, so retries and reruns are safe.
"""

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.sdk import dag
from airflow.timetables.trigger import CronTriggerTimetable
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import SourceRenderingBehavior

DBT_PROJECT = Path("/usr/local/airflow/dbt_project")  # mounted by docker-compose.override.yml
DBT_EXECUTABLE = "/usr/local/airflow/dbt_venv/bin/dbt"  # built in the Dockerfile
JOB_PREFIX = os.environ["DATABRICKS_JOB_PREFIX"]  # matches presets.name_prefix in databricks.yml

# The day before the run. run_after exists for scheduled and manual runs alike.
TARGET_DATE = "{{ macros.ds_add(dag_run.run_after | ds, -1) }}"


@dag(
    schedule=CronTriggerTimetable("0 6 * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["energiewende", "databricks", "dbt"],
    doc_md=__doc__,
)
def energiewende_daily() -> None:
    smard = DatabricksRunNowOperator(
        task_id="smard_daily",
        job_name=f"{JOB_PREFIX}energiewende_smard_daily",
        job_parameters={"target_date": TARGET_DATE},
        deferrable=True,  # waits in the triggerer, so no worker slot is blocked while Databricks runs
    )

    ev = DatabricksRunNowOperator(
        task_id="ev_ingest",
        job_name=f"{JOB_PREFIX}energiewende_ev_ingest",
        deferrable=True,
    )

    gold = DbtTaskGroup(
        group_id="dbt_gold",
        project_config=ProjectConfig(DBT_PROJECT),
        profile_config=ProfileConfig(
            profile_name="energiewende",
            target_name="dev",
            profiles_yml_filepath=DBT_PROJECT / "profiles.yml",
        ),
        execution_config=ExecutionConfig(dbt_executable_path=DBT_EXECUTABLE),
        render_config=RenderConfig(
            # source freshness becomes its own task, before the models that read the source
            source_rendering_behavior=SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS,
        ),
        operator_args={"install_deps": True},  # runs `dbt deps` (dbt_utils) before each dbt command
        default_args={"retries": 1},
    )

    [smard, ev] >> gold


energiewende_daily()
