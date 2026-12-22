from __future__ import annotations

from typing import Any, Callable, Dict, Optional

from .._airflow import BaseOperator
from ..core.paging import PagingResult
from . import _hooks

SKIP_KEY = "skip"

##########################################################
# Derived classes should implement the _collect function #
##########################################################


class BaseAPIOperator(BaseOperator):
    """
    Base Operator for API requests to a main endpoint that lists ids, each of which is fetched later.

    :param endpoint: The API endpoint to query.
    :param parser: Function that takes the JSON of a response and returns the list of ids in it.
    :param response_count: Function that takes the JSON of a response and returns how many items there
                           are. Only "none" matters: zero means the tasks after this one are skipped.
                           Optional; without it, an empty first page means the same.
    :param number_of_batches: Number of batches the ids are dealt into.
    :param http_conn_id: Airflow Connection id for the base API URL.
    :param mongo_conn_id: Airflow Connection id for the MongoDB.
    :param batch_name: Name the batches are numbered from, normally the DAG id. Defaults to the DAG id.
    :param response_valid: Function that checks if a response is usable. Defaults to status 200 only.
    :param query_builder: Function that returns a dictionary of query parameters.
    :param header: Headers to be added to each request.
    :param options: Optional keyword arguments for the Requests library's get function.
    :param log_response: Flag to allow logging each page as it is read. Defaults to False.
    :param database: Name of the MongoDB database. Defaults to "courts".
    :param max_items: Stop after queueing this many ids. Defaults to no limit.
    :param request_pause: Seconds to wait between requests, for APIs that limit requests per minute.
    :param rate_limit_wait: When the API says to slow down and for how long, wait up to this many
                            seconds and carry on. Defaults to 0: stop, and let Airflow retry the task.
    """

    def __init__(
        self,
        endpoint: str,
        parser: Callable[[Any], list],
        response_count: Optional[Callable[[Any], int]] = None,
        number_of_batches: int = 5,
        http_conn_id: str = "default_api",
        mongo_conn_id: str = "default_mongo",
        batch_name: Optional[str] = None,
        response_valid: Optional[Callable[[Any], bool]] = None,
        query_builder: Optional[Callable[[], Dict[str, str]]] = None,
        header: Optional[Dict[str, str]] = None,
        options: Optional[Dict[str, Any]] = None,
        log_response: bool = False,
        database: str = _hooks.DATABASE,
        max_items: Optional[int] = None,
        request_pause: float = 0.0,
        rate_limit_wait: float = 0.0,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)

        self.endpoint = endpoint
        self.parser = parser
        self.response_count = response_count
        self.number_of_batches = number_of_batches
        self.http_conn_id = http_conn_id
        self.mongo_conn_id = mongo_conn_id
        self.batch_name = batch_name
        self.response_valid = response_valid
        self.query_builder = query_builder
        self.header = header or {}
        self.options = options or {}
        self.log_response = log_response
        self.database = database
        self.max_items = max_items
        self.request_pause = request_pause
        self.rate_limit_wait = rate_limit_wait

    # The setup and the teardown are here. Derived classes say how to read the pages.
    def execute(self, context: Dict[str, Any]) -> int:
        fetch = _hooks.http_fetcher(self.http_conn_id, headers=self.header, options=self.options,
                                    pause=self.request_pause, rate_limit_wait=self.rate_limit_wait)
        store = _hooks.mongo_store(self.mongo_conn_id, self.database)
        self.log.info("Connecting to: %s", self.http_conn_id)
        try:
            result = self._collect(fetch, store)
        finally:
            store.close()

        self.log.info("Read %s pages and queued %s ids: %s", result.pages, result.items, result.per_batch)
        if result.items == 0:
            self.log.info("No results found, skipping downstream")
            context["ti"].xcom_push(key=SKIP_KEY, value=True)
        return result.items

    def _collect(self, fetch, store) -> PagingResult:
        raise NotImplementedError("_collect() needs to be defined for subclasses.")

    def _settings(self) -> Dict[str, Any]:
        """What every kind of API operator passes on to the paging stage."""
        return {
            "batch_name": self.batch_name or self.dag_id,
            "number_of_batches": self.number_of_batches,
            "parser": self.parser,
            "query": self.query_builder() if self.query_builder else None,
            "response_count": self.response_count,
            "response_valid": self.response_valid,
            "max_items": self.max_items,
            "log": self.log.info if self.log_response else None,
        }
