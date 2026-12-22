"""The third stage: turn each fetched response into a document, and save it.

Also here: the same step for responses already saved as files, which is how a
large first load is done without asking the API for everything again.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Any, Callable, Mapping, Sequence

from .batching import batch_id as name_batch
from .extract import StageResult, set_aside
from .mapping import make_document
from .store import DOCUMENTS, LOCAL, RESULTS


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def transform_batch(
    batch_id: str,
    mapping: Mapping[str, Any],
    keys: Sequence[str],
    store: Any,
    *,
    max_attempts: int = 3,
    now: Callable[[], str] = _now,
    log: Callable[[str], None] | None = None,
) -> StageResult:
    """Transforms every response queued for this batch.

    A document is saved under an id worked out from its unique keys, so the same
    record transformed twice replaces itself and is never stored twice.
    """
    _check(mapping, keys)
    say = log or (lambda message: None)
    result = StageResult()
    while (entry := store.take(RESULTS, batch_id)) is not None:
        try:
            store.put(DOCUMENTS, [make_document(entry["data"], mapping, keys, now())])
            result.done += 1
        except Exception as problem:
            _retry_or_set_aside(store, RESULTS, "transform", entry, problem, max_attempts, result, say)
    say(f"Batch {batch_id}: {result.done} transformed, {result.set_aside} set aside.")
    return result


def local_batch(batch_name: str, max_batch_size: int, number_of_batches: int, root_path: str, store: Any) -> int:
    """Queues every file under a folder for transforming, and returns how many there were.

    Files are dealt out `max_batch_size` at a time to batch 1, then 2, and so on,
    going back to batch 1 after the last.
    """
    if max_batch_size < 1 or number_of_batches < 1:
        raise ValueError("The batch size and the number of batches must both be at least 1.")
    entries = []
    for folder, _, names in sorted(os.walk(root_path)):
        for name in sorted(names):
            number = (len(entries) // max_batch_size) % number_of_batches + 1
            path = os.path.join(folder, name)
            entries.append({"_id": f"{batch_name}:{path}", "batch_id": name_batch(batch_name, number),
                            "file_path": path, "attempts": 0})
    if entries:
        store.put(LOCAL, entries)
    return len(entries)


def local_transform(
    batch_id: str,
    mapping: Mapping[str, Any],
    keys: Sequence[str],
    store: Any,
    *,
    max_attempts: int = 3,
    now: Callable[[], str] = _now,
    log: Callable[[str], None] | None = None,
) -> StageResult:
    """Transforms every file queued for this batch."""
    _check(mapping, keys)
    say = log or (lambda message: None)
    result = StageResult()
    while (entry := store.take(LOCAL, batch_id)) is not None:
        try:
            with open(entry["file_path"], encoding="utf-8") as file:
                data = json.loads(file.read(), strict=False)
            store.put(DOCUMENTS, [make_document(data, mapping, keys, now())])
            result.done += 1
        except Exception as problem:
            _retry_or_set_aside(store, LOCAL, "transform", entry, problem, max_attempts, result, say)
    say(f"Batch {batch_id}: {result.done} files transformed, {result.set_aside} set aside.")
    return result


def _check(mapping: Mapping[str, Any], keys: Sequence[str]) -> None:
    if not mapping:
        raise ValueError("The mapping is empty.")
    if not keys:
        raise ValueError("The list of unique keys is empty.")


def _retry_or_set_aside(store: Any, queue: str, stage: str, entry: dict, problem: Exception, max_attempts: int,
                        result: StageResult, say: Callable[[str], None]) -> None:
    entry["attempts"] = entry.get("attempts", 0) + 1
    if entry["attempts"] >= max_attempts:
        set_aside(store, stage, entry, f"Failed {entry['attempts']} times; the last time: {problem}")
        result.set_aside += 1
        say(f"Giving up on {entry.get('api_id') or entry.get('file_path')}: {problem}")
    else:
        store.put(queue, [entry])
