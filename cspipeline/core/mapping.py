"""Turning an API's response into the pipeline's own document shape.

A mapping says, for each field of our document, which field of the source to
take it from. It is nested the way the document is:

    {"metadata": {"api_id": "id", "pages": "page_count"},
     "content":  {"document_text": "plain_text"}}

A source field is named by its key, wherever it sits in the response, or by a
dotted path such as "cluster.case_name" when a key appears more than once.
"""
from __future__ import annotations

import json
import uuid
from typing import Any, Mapping, Sequence

# Every document id is made in this namespace, so the ids are this project's own.
NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "https://github.com/uoyeesi/CSPipeline")

_MISSING = object()


def find_by_key(target: str, data: Mapping[str, Any], default: Any = "") -> Any:
    """The value of `target` in a response, however deeply it is nested.

    A dotted target ("cluster.case_name") is followed step by step. A plain one
    is searched for, the shallowest occurrence first: a key at the top of the
    response wins over the same key inside a nested object. The order in which
    an API happens to list its keys never changes the answer.
    """
    found = _follow(target, data) if "." in target else _MISSING
    if found is _MISSING:
        found = _search(target, data)
    return default if found is _MISSING else found


def _follow(path: str, data: Any) -> Any:
    for step in path.split("."):
        if not isinstance(data, Mapping) or step not in data:
            return _MISSING
        data = data[step]
    return data


def _search(target: str, data: Mapping[str, Any]) -> Any:
    # Level by level: everything at one depth is looked at before anything deeper.
    level = [data]
    while level:
        deeper = []
        for mapping in level:
            if target in mapping:
                return mapping[target]
            deeper.extend(value for value in mapping.values() if isinstance(value, Mapping))
        level = deeper
    return _MISSING


def build_data(data: Mapping[str, Any], mapping: Mapping[str, Any]) -> dict:
    """The document a mapping describes, filled in from a response.

    A field mapped to "" has no source and stays an empty string, as does a
    field whose source is not in the response.
    """
    output: dict = {}
    for ours, theirs in mapping.items():
        if isinstance(theirs, Mapping):
            output[ours] = build_data(data, theirs)
        elif theirs == "":
            output[ours] = ""
        else:
            output[ours] = find_by_key(theirs, data)
    return output


def build_seed(data: Mapping[str, Any], keys: Sequence[str]) -> str:
    """The values of the unique keys, written so that no two sets of values look alike.

    They are written as a JSON list, so ("ab", "c") and ("a", "bc") stay different.
    Joined end to end, as they once were, both would read "abc".
    """
    values = [find_by_key(key, data, default=None) for key in keys]
    if all(value is None or value == "" for value in values):
        raise ValueError(f"None of the unique keys ({', '.join(keys)}) were found, so the record has no identity.")
    return json.dumps([None if value is None else str(value) for value in values], separators=(",", ":"))


def generate_id(seed: str) -> str:
    """An id worked out from the seed: the same record always gets the same id."""
    return str(uuid.uuid5(NAMESPACE, seed))


def make_document(data: Mapping[str, Any], mapping: Mapping[str, Any], keys: Sequence[str], retrieved: str) -> dict:
    """One finished document: the mapped fields, its id, and when it was retrieved."""
    if not mapping:
        raise ValueError("The mapping is empty.")
    if not keys:
        raise ValueError("The list of unique keys is empty.")
    document = build_data(data, mapping)
    document["_id"] = generate_id(build_seed(data, keys))
    if isinstance(document.get("metadata"), dict):
        document["metadata"]["retrieved"] = retrieved
    else:
        document["retrieved"] = retrieved
    return document
