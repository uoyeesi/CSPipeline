"""The CourtListener pipeline, written out task by task.

Put this file in Airflow's dags folder. It needs two connections:

    default_api     HTTP, to https://www.courtlistener.com/api/rest/v4, with the
                    extra {"Authorization": "Token <your token>"}
    default_mongo   MongoDB

The settings below fit a free CourtListener account, which allows 5 requests a
minute, 50 an hour and 125 a day: one batch, 13 seconds between requests, and
no more than 40 opinions a run. With a higher allowance, raise the batches and the limit, and lower the pause.
"""
from datetime import datetime, timedelta, timezone

from cspipeline._airflow import DAG, PythonOperator
from cspipeline.courtlistener import (
    COURT_LISTENER_KEY_LIST,
    COURT_LISTENER_MAPPING,
    DETAIL_ENDPOINT,
    ENDPOINT,
    check_more,
    daily_query,
    next_page,
    parser,
    response_count,
    response_valid,
)
from cspipeline.operators import APIPagingOperator, NoDataOperator, extract, transform

# just some globals to keep around
START_OP_ID = "start_op"
EXTRACT_OP_ID = "extract_op_{}"
TRANSFORM_OP_ID = "transform_op_{}"
DAG_ID = "CourtListener_Daily"

NUMBER_OF_BATCHES = 1
REQUEST_PAUSE = 13          # seconds between requests
MAX_ITEMS = 40
RATE_LIMIT_WAIT = 90        # when told to slow down for up to this many seconds, wait and carry on

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 5,
    "retry_delay": timedelta(minutes=15),       # long enough for a rate limit to ease
}

with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    start_date=datetime(2021, 1, 1, tzinfo=timezone.utc),
    schedule="@daily",
    catchup=False,
) as dag:

    start_op = APIPagingOperator(
        task_id=START_OP_ID,
        endpoint=ENDPOINT,
        parser=parser,
        response_count=response_count,
        check_more=check_more,
        next_page=next_page,
        response_valid=response_valid,
        query_builder=daily_query,
        http_conn_id="default_api",
        mongo_conn_id="default_mongo",
        batch_name=DAG_ID,
        number_of_batches=NUMBER_OF_BATCHES,
        request_pause=REQUEST_PAUSE,
        rate_limit_wait=RATE_LIMIT_WAIT,
        max_items=MAX_ITEMS,
        log_response=True,
    )

    no_data = NoDataOperator(task_id="no_data", upstream_task_id=START_OP_ID)

    start_op >> no_data

    for batch_number in range(1, NUMBER_OF_BATCHES + 1):
        extract_op = PythonOperator(
            task_id=EXTRACT_OP_ID.format(batch_number),
            python_callable=extract,
            op_args=[DAG_ID + str(batch_number)],
            op_kwargs={"endpoint": DETAIL_ENDPOINT, "request_pause": REQUEST_PAUSE, "rate_limit_wait": RATE_LIMIT_WAIT},
        )

        transform_op = PythonOperator(
            task_id=TRANSFORM_OP_ID.format(batch_number),
            python_callable=transform,
            op_args=[
                DAG_ID + str(batch_number),
                COURT_LISTENER_MAPPING,
                COURT_LISTENER_KEY_LIST,
            ],
        )

        no_data >> extract_op >> transform_op
