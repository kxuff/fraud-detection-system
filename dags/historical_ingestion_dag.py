"""Manual, bounded historical bootstrap; spark-submit runs synchronously."""

from datetime import datetime, timedelta, timezone
import os

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator


def select_branches(params):
    branches = {"transactions_only": "ingest_bronze",
                "feedback_only": "ingest_historical_feedback_bronze"}
    return list(branches.values()) if params["mode"] == "all" else branches[params["mode"]]


with DAG(
    dag_id="historical_ingestion",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    params={
        "mode": Param("feedback_only", type="string", enum=["feedback_only", "transactions_only", "all"]),
        "delay_days": Param(7, type="integer", minimum=0),
        "cutoff": Param("2018-06-01T00:00:00Z", type="string", format="date-time"),
        "start_date": Param(os.getenv("HISTORY_START_DATE", "2018-04-01"), type="string", format="date"),
        "end_date": Param(os.getenv("HISTORY_END_DATE", "2018-05-31"), type="string", format="date"),
    },
    tags=["bootstrap", "historical"],
) as dag:
    task_options = dict(
        # Dates go through env, never shell interpolation of dag_run.conf.
        env={"HISTORY_START": "{{ params.start_date }}", "HISTORY_END": "{{ params.end_date }}",
             "HISTORY_MODE": "{{ params.mode }}", "DELAY": "{{ params.delay_days }}",
             "CUTOFF": "{{ params.cutoff }}"},
        append_env=True,
        execution_timeout=timedelta(hours=6),
        do_xcom_push=False,
    )
    validate_source_file = BashOperator(
        task_id="validate_source_file",
        bash_command='''exec python /opt/spark-apps/ingest_history.py --stage validate \
          --dataset-path /opt/fdh-history --trusted-pickles \
          --start-date "$HISTORY_START" --end-date "$HISTORY_END" --mode "$HISTORY_MODE"''',
        **task_options,
    )
    spark_command = '''exec /opt/spark/bin/spark-submit \
          --master spark://spark-master:7077 \
          --conf spark.driver.host=airflow \
          --conf spark.driver.bindAddress=0.0.0.0 \
          --conf spark.driver.memory="$SPARK_DRIVER_MEMORY" \
          --conf spark.executor.memory="$SPARK_EXECUTOR_MEMORY" \
          --conf spark.executor.cores="$SPARK_EXECUTOR_CORES" \
          --conf spark.cores.max="$SPARK_CORES_MAX" \
          /opt/spark-apps/ingest_history.py \
          --dataset-path /opt/fdh-history --trusted-pickles \
          --start-date "$HISTORY_START" --end-date "$HISTORY_END" \
          --mode "$HISTORY_MODE" --delay-days "$DELAY" --cutoff "$CUTOFF"'''
    ingest_bronze = BashOperator(
        task_id="ingest_bronze", bash_command=spark_command + " --stage bronze", **task_options,
    )
    transform_silver = BashOperator(
        task_id="transform_silver", bash_command=spark_command + " --stage silver", **task_options,
    )
    branch = BranchPythonOperator(task_id="select_branches", python_callable=select_branches)
    feedback_bronze = BashOperator(
        task_id="ingest_historical_feedback_bronze",
        bash_command=spark_command + " --stage feedback_bronze", **task_options,
    )
    feedback_silver = BashOperator(
        task_id="normalize_historical_feedback_silver",
        bash_command=spark_command + " --stage feedback_silver", **task_options,
    )
    checks = BashOperator(
        task_id="validate_historical_data", bash_command=spark_command + " --stage check",
        trigger_rule="none_failed_min_one_success", **task_options,
    )
    validate_source_file >> branch
    branch >> ingest_bronze >> transform_silver >> checks
    branch >> feedback_bronze >> feedback_silver >> checks
