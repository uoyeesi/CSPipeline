"""Where the pipeline keeps its work: three queues and the finished documents.

A store is anything with these five methods. There are two here. MemoryStore
keeps everything in memory, for tests and for the demo. MongoStore keeps it in
MongoDB, as the pipeline does when it runs for real. The same tests hold both to
the same behaviour.

    put(collection, documents)     add documents; one with an "_id" replaces any with that id
    take(collection, batch_id)     remove and return one document of that batch, or None
    count(collection, batch_id)    how many documents, of that batch or of all
    all(collection)                every document
    close()
"""
from __future__ import annotations

import copy
import itertools
from typing import Any, Iterable

# The collections, named as they have been since 2021.
IDS = "ids_to_update"                       # ids found by paging, waiting to be fetched
RESULTS = "results_to_transform"            # fetched responses, waiting to be transformed
DOCUMENTS = "court_documents"               # the finished documents
LOCAL = "local_results_to_transform"        # files on disk, waiting to be transformed
FAILED = "failed"                           # what was given up on, and why


class MemoryStore:
    """A store that lives in memory. Documents are copied in and out, as a database would."""

    def __init__(self) -> None:
        self._collections: dict[str, dict[Any, dict]] = {}
        self._ids = itertools.count(1)

    def put(self, collection: str, documents: Iterable[dict]) -> None:
        held = self._collections.setdefault(collection, {})
        for document in documents:
            document = copy.deepcopy(document)
            if "_id" not in document:
                document["_id"] = f"auto-{next(self._ids)}"
            held[document["_id"]] = document

    def take(self, collection: str, batch_id: str) -> dict | None:
        held = self._collections.get(collection, {})
        for key, document in held.items():
            if document.get("batch_id") == batch_id:
                return held.pop(key)
        return None

    def count(self, collection: str, batch_id: str | None = None) -> int:
        held = self._collections.get(collection, {})
        return sum(1 for document in held.values() if batch_id is None or document.get("batch_id") == batch_id)

    def all(self, collection: str) -> list[dict]:
        return copy.deepcopy(list(self._collections.get(collection, {}).values()))

    def close(self) -> None:
        pass


class MongoStore:
    """A store kept in MongoDB. It is given a pymongo database, and optionally the client to close."""

    def __init__(self, database: Any, client: Any = None) -> None:
        self._database = database
        self._client = client

    def put(self, collection: str, documents: Iterable[dict]) -> None:
        target = self._database[collection]
        new = []
        for document in documents:
            if "_id" in document:
                target.replace_one({"_id": document["_id"]}, dict(document), upsert=True)
            else:
                new.append(dict(document))
        if new:
            target.insert_many(new)

    def take(self, collection: str, batch_id: str) -> dict | None:
        # Finding and removing in one step means two workers can never take the same document.
        return self._database[collection].find_one_and_delete({"batch_id": batch_id})

    def count(self, collection: str, batch_id: str | None = None) -> int:
        return self._database[collection].count_documents({} if batch_id is None else {"batch_id": batch_id})

    def all(self, collection: str) -> list[dict]:
        return list(self._database[collection].find())

    def close(self) -> None:
        if self._client is not None:
            self._client.close()
