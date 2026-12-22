"""The second stage: fetch each queued id, and queue what comes back.

A batch is worked through one id at a time. Each id is taken off the queue
before it is fetched, so if the task stops for any reason, the ids not yet
taken are still there for the next attempt.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable

from .errors import RateLimited, RequestFailed
from .http import Fetch, Reply, default_response_valid
from .store import FAILED, IDS, RESULTS

GONE = (404, 410)       # the record no longer exists: asking again will not help


@dataclass
class StageResult:
    """What one batch of a stage did."""

    done: int = 0           # finished and passed on
    set_aside: int = 0      # given up on, and recorded in the "failed" collection


def set_aside(store: Any, stage: str, entry: dict, reason: str) -> None:
    """Records an item that is being given up on, with the reason, instead of retrying it for ever."""
    store.put(FAILED, [{
        "stage": stage,
        "batch_id": entry.get("batch_id"),
        "api_id": entry.get("api_id"),
        "file_path": entry.get("file_path"),
        "attempts": entry.get("attempts", 0),
        "reason": reason,
        "at": datetime.now(timezone.utc).isoformat(),
    }])


def extract_batch(
    batch_id: str,
    fetch: Fetch,
    store: Any,
    *,
    endpoint: str = "opinions/{api_id}/",
    response_valid: Callable[[Reply], bool] | None = None,
    max_attempts: int = 3,
    log: Callable[[str], None] | None = None,
) -> StageResult:
    """Fetches every id queued for this batch.

    An id that fails is tried again, up to `max_attempts` times in all, and then
    set aside. One that is gone (404 or 410) is set aside at once. If the API
    says to slow down, the id goes back on the queue untouched and RateLimited is
    raised: nothing is lost, and the next attempt carries on from there.
    """
    valid = response_valid or default_response_valid
    say = log or (lambda message: None)
    result = StageResult()

    while (entry := store.take(IDS, batch_id)) is not None:
        api_id = entry["api_id"]
        try:
            reply = fetch(endpoint.format(api_id=api_id), None)
        except RequestFailed as problem:
            reply, trouble = None, str(problem)
        else:
            trouble = ""

        if reply is not None and reply.status == 429:
            store.put(IDS, [entry])
            left = store.count(IDS, batch_id)
            raise RateLimited(f"The API said to slow down. {result.done} done in batch {batch_id}; {left} still queued.",
                              reply.retry_after)
        if reply is not None and reply.status in GONE:
            set_aside(store, "extract", entry, f"The API says it is gone (status {reply.status}).")
            result.set_aside += 1
            continue
        if reply is not None and valid(reply) and isinstance(reply.data, dict):
            store.put(RESULTS, [{"_id": f"{batch_id}:{api_id}", "batch_id": batch_id, "api_id": api_id,
                                 "data": reply.data, "attempts": 0}])
            result.done += 1
            continue

        if not trouble:
            trouble = f"status {reply.status}" if not valid(reply) else "an answer that was not a JSON object"
        entry["attempts"] = entry.get("attempts", 0) + 1
        if entry["attempts"] >= max_attempts:
            set_aside(store, "extract", entry, f"Failed {entry['attempts']} times; the last time: {trouble}")
            result.set_aside += 1
            say(f"Giving up on {api_id} after {entry['attempts']} attempts: {trouble}")
        else:
            store.put(IDS, [entry])
    say(f"Batch {batch_id}: {result.done} fetched, {result.set_aside} set aside.")
    return result
