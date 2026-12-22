from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, Optional

from ..courtlistener.defaults import COURT_LISTENER_KEY_LIST, COURT_LISTENER_MAPPING, DETAIL_ENDPOINT, ENDPOINT
from ..courtlistener.functions import check_more, daily_query, next_page, parser, response_count, response_valid
from .generic_dag import construct_paging_dag

# Generic Defaults for DAILY run.
default_paging_args = {
    "parser": parser,
    "check_more": check_more,
    "next_page": next_page,
    "response_count": response_count,
    "response_valid": response_valid,
    "query_builder": daily_query,
    "endpoint": ENDPOINT,
    "http_conn_id": "default_api",
    "mongo_conn_id": "default_mongo",
}


def court_listener_dag(
    paging_args: Optional[Dict[str, Any]] = None,
    start_date: Optional[datetime] = None,
    schedule="@daily",
    number_of_batches: int = 5,
    default_dag_args: Optional[Dict[str, Any]] = None,
    dag_id: str = "CourtListener_Daily",
    max_items: Optional[int] = None,
    request_pause: float = 0.0,
    rate_limit_wait: float = 90.0,
):
    """
    Construct Court Listener DAG.

    :param paging_args: Kwargs for APIPagingOperator, added to or replacing the defaults above
    :param start_date: Date for DAG to start
    :param schedule: Scheduling for DAG, see Airflow Docs.
    :param number_of_batches: Number of Batches to use in the DAG.
    :param default_dag_args: Default Arguments to pass to DAG (and its operators)
    :param dag_id: DAG ID to name the DAG
    :param max_items: Stop after this many opinions in one run. Defaults to no limit.
    :param request_pause: Seconds each task waits between requests. Defaults to none.
    :param rate_limit_wait: When CourtListener says to slow down and for how long, wait up to this
                            many seconds and carry on. Defaults to 90, which covers its per-minute limit.

    A free CourtListener account allows 5 requests a minute, 50 an hour and 125 a
    day. To stay inside that, use one batch, a pause of 13 seconds and a limit
    of 40 opinions: `court_listener_dag(number_of_batches=1, request_pause=13, max_items=40)`.
    """
    paging_kwargs = {**default_paging_args, **(paging_args or {})}
    paging_kwargs.setdefault("max_items", max_items)
    paging_kwargs.setdefault("request_pause", request_pause)
    paging_kwargs.setdefault("rate_limit_wait", rate_limit_wait)

    return construct_paging_dag(
        dag_id=dag_id,
        paging_kwargs=paging_kwargs,
        key_map=COURT_LISTENER_MAPPING,
        key_list=COURT_LISTENER_KEY_LIST,
        start_date=start_date,
        schedule=schedule,
        number_of_batches=number_of_batches,
        default_args=default_dag_args,
        # Only plain data here. Airflow stores a copy of these arguments with the DAG, and a
        # function would be stored as text that differs every time the file is read.
        extract_kwargs={"endpoint": DETAIL_ENDPOINT, "request_pause": request_pause, "rate_limit_wait": rate_limit_wait},
    )
