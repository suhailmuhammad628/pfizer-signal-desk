# faers_pipeline_dag.py
# This Airflow DAG runs our FAERS pipeline on the EMR primary node, one step after another:
# check the inputs, load any missing bronze files, check bronze against the manifest,
# rebuild silver_full, tag the 15 study drugs, then register the tables and run the benchmark.
# Every step can be run again safely: the loader skips files already in S3 and the Spark
# jobs overwrite their own output. If bronze does not match the manifest, the run stops there.
# Copy it to /home/hadoop/airflow/dags/ and trigger it from the Airflow UI (see README).

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

FOLDER = "/home/hadoop/faers"

default_args = {
    'owner': 'suhail',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='faers_pipeline',
    default_args=default_args,
    description='FAERS: bronze load and check, silver_full, drug scope, Spark SQL tables',
    schedule='@quarterly',   # openFDA publishes new FAERS data once a quarter
    start_date=datetime(2026, 12, 1),
    catchup=False,
) as dag:

    # Task 1: all scripts and input files are in the folder
    check_inputs = BashOperator(
        task_id='check_inputs',
        bash_command='cd %s && ls faers_manifest.csv scope_drugs.csv download_faers.py '
                     'bronze_check.py silver_flatten.py scope_extract.py tables_benchmark.py' % FOLDER,
    )

    # Task 2: download any openFDA file that is not in bronze yet
    load_bronze = BashOperator(
        task_id='load_bronze',
        bash_command='cd %s && python3 -u download_faers.py' % FOLDER,
    )

    # Task 3: every quarter in bronze must match the manifest, otherwise the run stops
    check_bronze = BashOperator(
        task_id='check_bronze',
        bash_command='cd %s && spark-submit bronze_check.py' % FOLDER,
    )

    # Task 4: rebuild the three silver tables for all 10 years
    build_silver = BashOperator(
        task_id='build_silver',
        bash_command='cd %s && spark-submit silver_flatten.py' % FOLDER,
    )

    # Task 5: tag the 15 study drugs (report_drug_scope)
    tag_study_drugs = BashOperator(
        task_id='tag_study_drugs',
        bash_command='cd %s && aws s3 cp scope_drugs.csv s3://isom671-faers-suhail/config/scope_drugs.csv '
                     '&& spark-submit scope_extract.py' % FOLDER,
    )

    # Task 6: register the tables in Spark SQL and time JSON vs Parquet
    register_tables = BashOperator(
        task_id='register_tables_and_benchmark',
        bash_command='cd %s && spark-submit tables_benchmark.py' % FOLDER,
    )

    check_inputs >> load_bronze >> check_bronze >> build_silver >> tag_study_drugs >> register_tables
