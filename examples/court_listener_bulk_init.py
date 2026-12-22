"""A first load from files: opinions already saved as JSON, one to a file, under one folder.

This makes no requests at all. One task queues the files, and twelve transform
them side by side. It runs when it is triggered, not on a schedule.
"""
from datetime import datetime, timedelta, timezone

from cspipeline._airflow import DAG, PythonOperator
from cspipeline.courtlistener import COURT_LISTENER_KEY_LIST, COURT_LISTENER_MAPPING
from cspipeline.operators import local_batch, local_transform

batch_name = "local_batch_"
max_batch_size = 25
number_of_batches = 12
path = "/opt/airflow/initial-dataset"

TRANSFORM_OP_ID = "transform_op_{}"

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 5,
    "retry_delay": timedelta(seconds=25),
}

with DAG(
    dag_id="CourtListener_BulkInit",
    default_args=default_args,
    start_date=datetime(2021, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
) as dag:

    local_start_op = PythonOperator(
        task_id="batching_op",
        python_callable=local_batch,
        op_args=[batch_name, max_batch_size, number_of_batches, path],
    )

    for batch_number in range(1, number_of_batches + 1):
        local_transform_op = PythonOperator(
            task_id=TRANSFORM_OP_ID.format(batch_number),
            python_callable=local_transform,
            op_args=[
                batch_name + str(batch_number),
                COURT_LISTENER_MAPPING,
                COURT_LISTENER_KEY_LIST,
            ],
        )

        local_start_op >> local_transform_op
