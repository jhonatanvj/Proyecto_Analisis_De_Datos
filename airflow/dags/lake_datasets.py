"""Airflow Datasets shared by the DAGs (no DAG in this file).

Every DAG that writes Bronze files ends with a task that lists BRONZE_FILES as an outlet, and
silver_processing is scheduled on it, so Silver starts right after any Bronze run (hourly, manual
or a backfill) instead of waiting for a fixed minute of the clock.
"""
from airflow.datasets import Dataset

BRONZE_FILES = Dataset("file:///opt/airflow/datalake_bronze")
