"""
DAG: ingest_archive_dynamic
 
Per-file pipeline:
    ingest[i]  (copy landing -> ingest)
    archive[i] (copy landing -> archive)
 
archive[i] is only eligible to run once ingest[i] succeeds — NOT once the
entire ingest group finishes. This works because:
  1. ingest_params[i] and archive_params[i] are derived from the SAME
     per-file dict in the SAME loop iteration (built once in build_params),
     so index i always refers to the same file in both lists.
  2. The dependency edge `ingest >> archive` is set on the TASK objects
     (the mapped DuckDbOperator instances), not on the TaskGroup objects.
     TaskGroups here are purely cosmetic / for UI grouping.
"""
 
from __future__ import annotations
 
import yaml
from datetime import datetime
from pathlib import Path
 
from airflow import DAG
from airflow.decorators import task
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup
 
# Replace with your actual operator import
# from your_package.operators.duckdb_operator import DuckDbOperator
 
SERVICE_ACCOUNT_NAME = "your-service-account"  # replace with actual value or Variable.get(...)
CONFIG_PATH = Path(__file__).parent / "config" / "files.yaml"  # adjust path as needed
 
 
def set_business_date(**context):
    """Existing callable — kept as-is, just shown for context/wiring."""
    business_date = context["ds"]  # or however you currently derive it
    context["ti"].xcom_push(key="business_date", value=business_date)
    return business_date
 
 
with DAG(
    dag_id="ingest_archive_dynamic",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["ingest", "archive", "dynamic-mapping"],
) as dag:
 
    set_business_date_task = PythonOperator(
        task_id="set_business_date",
        python_callable=set_business_date,
    )
 
    @task
    def build_params(business_date: str) -> list[dict]:
        """
        Read the YAML config ONCE and build a single list of per-file dicts.
        Each element contains BOTH the ingest-shaped params and the
        archive-shaped params for that one file — built together, in the
        same loop iteration, so they cannot drift out of alignment.
        """
        with open(CONFIG_PATH, "r") as f:
            config = yaml.safe_load(f)
 
        all_params = []
        for entry in config["files"]:
            file_name = entry["file_name"]
            ingest_prefix = entry["ingest_prefix"]
            archive_prefix = entry["archive_prefix"]
            prefix_landing = entry["prefix_landing"]
 
            landing_path = f"{prefix_landing}/{file_name}"
 
            ingest_param = {
                "file_name": file_name,
                "source_path": landing_path,
                "dest_path": f"{ingest_prefix}/{file_name}",
                "business_date": business_date,
            }
 
            archive_param = {
                "file_name": file_name,
                "source_path": landing_path,
                "dest_path": f"{archive_prefix}/{file_name}",
                "business_date": business_date,
            }
 
            all_params.append({
                "ingest": ingest_param,
                "archive": archive_param,
            })
 
        return all_params
 
    @task
    def get_ingest_params(all_params: list[dict]) -> list[dict]:
        return [p["ingest"] for p in all_params]
 
    @task
    def get_archive_params(all_params: list[dict]) -> list[dict]:
        return [p["archive"] for p in all_params]
 
    business_date_xcom = "{{ ti.xcom_pull(task_ids='set_business_date', key='business_date') }}"
 
    all_params = build_params(business_date=business_date_xcom)
    ingest_params = get_ingest_params(all_params)
    archive_params = get_archive_params(all_params)
 
    with TaskGroup("ingest_group") as ingest_group:
        ingest = DuckDbOperator.partial(
            task_id="copy_landing_to_ingest",
            query="copy_landing_to_ingest.sql",
            service_account_name=SERVICE_ACCOUNT_NAME,
            do_xcom_push=True,
        ).expand(parameters=ingest_params)
 
    with TaskGroup("archive_group") as archive_group:
        archive = DuckDbOperator.partial(
            task_id="copy_landing_to_archive",
            query="copy_landing_to_archive.sql",
            service_account_name=SERVICE_ACCOUNT_NAME,
        ).expand(parameters=archive_params)
 
    set_business_date_task >> all_params
    ingest >> archive  # task-level edge -> resolves per-index, not group-to-group
