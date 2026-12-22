from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from .._airflow import DAG, PythonOperator
from ..operators import APIPagingOperator, NoDataOperator, extract, transform

apply_default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 5,
    "retry_delay": timedelta(seconds=25),
}

# just some globals to keep around
START_OP_ID = "start_op"
NO_DATA_OP_ID = "no_data"
EXTRACT_OP_ID = "extract_op_{}"
TRANSFORM_OP_ID = "transform_op_{}"

# A fixed date in the past. With catchup off, Airflow does not run the days since.
DEFAULT_START_DATE = datetime(2021, 1, 1, tzinfo=timezone.utc)


def construct_paging_dag(
    dag_id: str,
    paging_kwargs: Dict[str, Any],
    key_map: Dict[str, Any],
    key_list: List[str],
    start_date: Optional[datetime] = None,
    schedule=None,
    number_of_batches: int = 5,
    default_args: Optional[Dict[str, Any]] = None,
    dag_kwargs: Optional[Dict[str, Any]] = None,
    extract_kwargs: Optional[Dict[str, Any]] = None,
    transform_kwargs: Optional[Dict[str, Any]] = None,
):
    """
    Construct a DAG with an endpoint that responds with pages.

    The DAG is one paging task, a check that it found anything, and then one
    extract task and one transform task for each batch, the batches side by side.

    :param dag_id: DAG ID to name the DAG
    :param paging_kwargs: Kwargs for APIPagingOperator
    :param key_map: Map from our Internal Data Model's fields to the API response's fields
    :param key_list: List of API response fields to create the Unique ID from
    :param start_date: Date for DAG to start. Defaults to a fixed date in the past.
    :param schedule: Scheduling for DAG, see Airflow Docs.
    :param number_of_batches: Number of Batches to use in the DAG.
    :param default_args: Default Arguments for every task in the DAG
    :param dag_kwargs: Keyword Arguments to pass to DAG
    :param extract_kwargs: Keyword Arguments to pass to each extract call, such as the endpoint.
                           Keep these to plain data (text, numbers, lists, dictionaries): Airflow
                           stores a copy of them with the DAG.
    :param transform_kwargs: Keyword Arguments to pass to each transform call. Plain data, likewise.
    """
    paging_kwargs = dict(paging_kwargs)
    paging_kwargs.pop("number_of_batches", None)        # the DAG and its first task must agree on this
    paging_kwargs.setdefault("batch_name", dag_id)
    dag_kwargs = {"catchup": False, **(dag_kwargs or {})}

    # The connections named for the first task are the ones the later tasks use too.
    connections = {name: paging_kwargs[name] for name in ("http_conn_id", "mongo_conn_id") if name in paging_kwargs}
    extract_kwargs = {**connections, **(extract_kwargs or {})}
    transform_kwargs = {**{k: v for k, v in connections.items() if k == "mongo_conn_id"}, **(transform_kwargs or {})}

    dag = DAG(
        dag_id=dag_id,
        default_args=dict(apply_default_args) if default_args is None else default_args,
        start_date=start_date or DEFAULT_START_DATE,
        schedule=schedule,
        **dag_kwargs,
    )

    start_op = APIPagingOperator(
        task_id=START_OP_ID,
        number_of_batches=number_of_batches,
        dag=dag,
        **paging_kwargs,
    )

    no_data = NoDataOperator(task_id=NO_DATA_OP_ID, upstream_task_id=START_OP_ID, dag=dag)

    start_op >> no_data

    for batch_number in range(1, number_of_batches + 1):
        batch_id = paging_kwargs["batch_name"] + str(batch_number)

        extract_op = PythonOperator(
            task_id=EXTRACT_OP_ID.format(batch_number),
            python_callable=extract,
            op_args=[batch_id],
            op_kwargs=extract_kwargs,
            dag=dag,
        )

        transform_op = PythonOperator(
            task_id=TRANSFORM_OP_ID.format(batch_number),
            python_callable=transform,
            op_args=[batch_id, key_map, key_list],
            op_kwargs=transform_kwargs,
            dag=dag,
        )

        no_data >> extract_op >> transform_op

    return dag
