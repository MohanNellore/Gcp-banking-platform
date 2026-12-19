from datetime import timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sensors.external_task import ExternalTaskSensor
from pendulum import datetime

DEFAULT_ARGS = {
    'owner': 'data-engineering',
    'retries': 0,
    'email_on_failure': True,
    'email_on_success': True,
}


def run_and_wait(name, dag_id, wait_timeout):
    """Start a child DAG, then wait for it with short check-ins.

    The old master held one task open for the whole run (wait_for_completion=True).
    When that task lost its connection to Airflow's database, the master failed
    even though the child DAG was fine. Here the trigger finishes in seconds and
    the sensor checks every minute in "reschedule" mode, so it gives up its slot
    between checks and a lost connection only fails one short check, which is
    retried.
    """
    trigger = TriggerDagRunOperator(
        task_id=f"trigger_{name}_dag",
        trigger_dag_id=dag_id,
        # Same date as this master run, so the sensor below finds the right run.
        logical_date="{{ logical_date }}",
        reset_dag_run=True,
        wait_for_completion=False,
    )

    wait = ExternalTaskSensor(
        task_id=f"wait_for_{name}_dag",
        external_dag_id=dag_id,
        external_task_id=None,  # watch the whole child DAG run
        allowed_states=["success"],
        failed_states=["failed"],
        mode="reschedule",
        poke_interval=60,
        timeout=wait_timeout,
        retries=3,
        retry_delay=timedelta(seconds=30),
    )

    trigger >> wait
    return trigger, wait


with DAG(
    dag_id="banking_master_dag",
    description="Master DAG orchestrating Banking Data Platform",
    start_date=datetime(2026, 12, 19, tz="UTC"),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["banking", "master", "orchestration"],
) as dag:
    start = EmptyOperator(task_id="start")

    trigger_ingestion, wait_ingestion = run_and_wait(
        "ingestion", "banking_ingestion_dag", timedelta(minutes=90))
    trigger_bronze, wait_bronze = run_and_wait(
        "bronze", "banking_bronze_dag", timedelta(hours=2))
    trigger_silver, wait_silver = run_and_wait(
        "silver", "banking_silver_dag", timedelta(hours=1))
    trigger_gold, wait_gold = run_and_wait(
        "gold", "banking_gold_dag", timedelta(hours=1))

    end = EmptyOperator(task_id="end")

    start >> trigger_ingestion
    wait_ingestion >> trigger_bronze
    wait_bronze >> trigger_silver
    wait_silver >> trigger_gold
    wait_gold >> end
