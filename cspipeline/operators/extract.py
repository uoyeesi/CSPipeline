from __future__ import annotations

import logging
from typing import Any, Callable, Dict, Optional

from ..core.extract import extract_batch
from . import _hooks

log = logging.getLogger(__name__)


def extract(
    batch_id,
    method: str = "GET",
    http_conn_id: str = "default_api",
    mongo_conn_id: str = "default_mongo",
    endpoint: str = "opinions/{api_id}/",
    response_valid: Optional[Callable[[Any], bool]] = None,
    max_attempts: int = 3,
    request_pause: float = 0.0,
    rate_limit_wait: float = 0.0,
    header: Optional[Dict[str, str]] = None,
    options: Optional[Dict[str, Any]] = None,
    database: str = _hooks.DATABASE,
) -> int:
    """
    Fetches every id queued for a batch and queues each response for transforming.
    Wrap it in a PythonOperator. Returns how many were fetched.

    :param batch_id: The DAG id followed by the batch number, i.e. "DAG_ID1".
    :param endpoint: Where one record is fetched from. "{api_id}" is replaced by the id.
    :param max_attempts: How many times a failing id is tried before it is set aside.
    :param request_pause: Seconds to wait between requests.
    :param rate_limit_wait: When the API says to slow down and for how long, wait up to this many
                            seconds and carry on. Defaults to 0: stop, and let Airflow retry the task.
    """
    if method.upper() != "GET":
        raise ValueError(f"Records are only ever fetched with GET, not {method}.")
    fetch = _hooks.http_fetcher(http_conn_id, headers=header, options=options, pause=request_pause, rate_limit_wait=rate_limit_wait)
    store = _hooks.mongo_store(mongo_conn_id, database)
    try:
        result = extract_batch(str(batch_id), fetch, store, endpoint=endpoint, response_valid=response_valid,
                               max_attempts=max_attempts, log=log.info)
    finally:
        store.close()
    return result.done
