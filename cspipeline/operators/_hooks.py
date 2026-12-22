"""Where the pipeline meets Airflow's connections: one function for HTTP, one for MongoDB.

Only two things are asked of each hook, both of which have stayed the same
across Airflow versions: the HTTP hook's session and base address, and the
Mongo hook's client.
"""
from __future__ import annotations

from typing import Any, Mapping

from ..core.http import SessionFetcher
from ..core.store import MongoStore

DATABASE = "courts"


def http_fetcher(http_conn_id: str, headers: Mapping[str, str] | None = None,
                 options: Mapping[str, Any] | None = None, pause: float = 0.0,
                 rate_limit_wait: float = 0.0) -> SessionFetcher:
    """A fetch function that uses the address, login and headers of an Airflow HTTP connection."""
    from airflow.providers.http.hooks.http import HttpHook

    hook = HttpHook(method="GET", http_conn_id=http_conn_id)
    session = hook.get_conn(dict(headers or {}))
    return SessionFetcher(session, hook.base_url, options=options, pause=pause, rate_limit_wait=rate_limit_wait)


def mongo_store(mongo_conn_id: str, database: str = DATABASE) -> MongoStore:
    """A store in the MongoDB that an Airflow Mongo connection points to."""
    from airflow.providers.mongo.hooks.mongo import MongoHook

    client = MongoHook(mongo_conn_id).get_conn()
    return MongoStore(client[database], client=client)
