# Internal Data Model
# {
#     '_id': '',
#     'metadata': {
#         'api_id': '',
#         'api_resource_url': '',
#         'api_date_modified': '',
#         'court_from': '',
#         'citations': [],
#         'created': '',
#         'retrieved': '',
#         'pages': '',
#         'document_type': '',
#         'case_type': ''
#     },
#     'content': {
#         'document_title': '',
#         'document_text': ''
#     }
# }
from __future__ import annotations

import logging

from ..core import transform as stage
from ..core.mapping import build_data, build_seed, find_by_key, generate_id
from . import _hooks

log = logging.getLogger(__name__)

__all__ = ["transform", "local_transform", "build_data", "build_seed", "find_by_key", "generate_id"]


def transform(batch_id: str, mapping: dict, keys: list, mongo_conn_id: str = "default_mongo",
              max_attempts: int = 3, database: str = _hooks.DATABASE) -> int:
    """
    Turns every response queued for a batch into a document in our own shape, and saves it.
    Wrap it in a PythonOperator. Returns how many were transformed.

    :param batch_id: The DAG id followed by the batch number, i.e. "DAG_ID1".
    :param mapping: Our document's fields, each with the field of the response it comes from.
    :param keys: The fields of a response that identify it. Our own id is worked out from these.
    """
    store = _hooks.mongo_store(mongo_conn_id, database)
    try:
        result = stage.transform_batch(str(batch_id), mapping, keys, store, max_attempts=max_attempts, log=log.info)
    finally:
        store.close()
    return result.done


def local_transform(batch_id: str, mapping: dict, keys: list, mongo_conn_id: str = "default_mongo",
                    max_attempts: int = 3, database: str = _hooks.DATABASE) -> int:
    """The same as transform, for responses saved as files and queued by local_batch."""
    store = _hooks.mongo_store(mongo_conn_id, database)
    try:
        result = stage.local_transform(str(batch_id), mapping, keys, store, max_attempts=max_attempts, log=log.info)
    finally:
        store.close()
    return result.done
