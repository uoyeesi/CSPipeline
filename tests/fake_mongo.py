"""A stand-in for the few pymongo calls MongoStore makes, for running its tests
where there is no MongoDB. It keeps documents in memory.

It follows pymongo's behaviour for exactly those calls: documents are copied in
and out, insert_many gives each new document an _id, and replace_one with
upsert adds the document when nothing matches. Where a real MongoDB is
available, the same tests run against it as well (see test_store.py).
"""
from __future__ import annotations

import copy
import itertools


class FakeCollection:
    def __init__(self) -> None:
        self._documents: list[dict] = []
        self._ids = itertools.count(1)

    @staticmethod
    def _matches(document: dict, query: dict) -> bool:
        return all(document.get(key) == value for key, value in query.items())

    def replace_one(self, query: dict, replacement: dict, upsert: bool = False) -> None:
        for index, document in enumerate(self._documents):
            if self._matches(document, query):
                self._documents[index] = {"_id": document["_id"], **copy.deepcopy(replacement)}
                return
        if upsert:
            self._documents.append({**copy.deepcopy(query), **copy.deepcopy(replacement)})

    def insert_many(self, documents: list[dict]) -> None:
        for document in documents:
            document.setdefault("_id", f"ObjectId({next(self._ids)})")      # pymongo adds the id to what it was given
            self._documents.append(copy.deepcopy(document))

    def find_one_and_delete(self, query: dict):
        for index, document in enumerate(self._documents):
            if self._matches(document, query):
                return self._documents.pop(index)
        return None

    def count_documents(self, query: dict) -> int:
        return sum(1 for document in self._documents if self._matches(document, query))

    def find(self, query: dict | None = None):
        return iter(copy.deepcopy([d for d in self._documents if self._matches(d, query or {})]))

    def delete_many(self, query: dict) -> None:
        self._documents = [d for d in self._documents if not self._matches(d, query)]


class FakeDatabase:
    def __init__(self) -> None:
        self._collections: dict[str, FakeCollection] = {}

    def __getitem__(self, name: str) -> FakeCollection:
        return self._collections.setdefault(name, FakeCollection())


class FakeClient:
    def __init__(self) -> None:
        self._databases: dict[str, FakeDatabase] = {}
        self.closed = False

    def __getitem__(self, name: str) -> FakeDatabase:
        return self._databases.setdefault(name, FakeDatabase())

    def close(self) -> None:
        self.closed = True
