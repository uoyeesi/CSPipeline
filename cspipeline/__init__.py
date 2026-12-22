"""CSPipeline: a small ETL pipeline for moving data from an API into a database.

It pages through an API for what has changed, deals the ids into batches, and
fetches and transforms each batch side by side. It was written to keep a copy of
CourtListener's court opinions up to date, running on Apache Airflow.

    cspipeline.core            the pipeline itself, in plain Python
    cspipeline.courtlistener   what it needs to know about CourtListener
    cspipeline.operators       the Airflow operators and task functions
    cspipeline.dag_creation    functions that build the whole Airflow DAG

The names below can be imported straight from `cspipeline`, as before. Those
that need Airflow are only loaded when they are asked for, so the rest works
where Airflow is not installed.
"""
from .courtlistener import (
    COURT_LISTENER_KEY_LIST,
    COURT_LISTENER_MAPPING,
    check_more,
    daily_query,
    next_page,
    parser,
    response_count,
    response_valid,
)

__version__ = "0.2.0"

_NEEDS_AIRFLOW = {
    "APIPagingOperator": "operators",
    "APISinglePageOperator": "operators",
    "NoDataOperator": "operators",
    "extract": "operators",
    "transform": "operators",
    "local_transform": "operators",
    "local_batch": "operators",
    "construct_paging_dag": "dag_creation",
    "court_listener_dag": "dag_creation",
    "generic_dag": "dag_creation",
}

__all__ = [
    "COURT_LISTENER_KEY_LIST", "COURT_LISTENER_MAPPING",
    "check_more", "daily_query", "next_page", "parser", "response_count", "response_valid",
    *_NEEDS_AIRFLOW,
]


def load_tests(loader, tests, pattern):
    """Tells Python's test runner that there are no tests inside this package.

    Without this, `python -m unittest` imports every part of the package while
    looking for tests, including the parts that need Airflow, and reports an
    error for each where Airflow is not installed. The tests are in `tests/`.
    """
    return tests


def __getattr__(name: str):
    if name in _NEEDS_AIRFLOW:
        import importlib

        return getattr(importlib.import_module(f".{_NEEDS_AIRFLOW[name]}", __name__), name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
