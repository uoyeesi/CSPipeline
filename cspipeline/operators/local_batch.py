from __future__ import annotations

from ..core import transform as stage
from . import _hooks


def local_batch(batch_name: str, max_batch_size: int, number_of_batches: int, root_path: str,
                mongo_conn_id: str = "default_mongo", database: str = _hooks.DATABASE) -> int:
    """
    Queues every file under a folder for local_transform, and returns how many there were.
    Each file is a response saved as JSON. Wrap it in a PythonOperator.
    """
    store = _hooks.mongo_store(mongo_conn_id, database)
    try:
        return stage.local_batch(batch_name, max_batch_size, number_of_batches, root_path, store)
    finally:
        store.close()
