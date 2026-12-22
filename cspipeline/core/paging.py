"""The first stage: ask the API what has changed, page by page, and queue the ids.

An API rarely answers a search in one go. It sends a page, and says where the
next one is. This stage walks every page, takes the ids out of each, and deals
them to the batches that the later stages work through.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Mapping

from .batching import RoundRobin
from .errors import PipelineError, RateLimited, RequestFailed
from .http import Fetch, Reply, default_response_valid, endpoint_for
from .store import IDS


@dataclass
class PagingResult:
    """What paging found: how many pages it read, and how many ids went to each batch."""

    pages: int = 0
    items: int = 0
    per_batch: dict[str, int] = field(default_factory=dict)


def collect_ids(
    fetch: Fetch,
    endpoint: str,
    store: Any,
    *,
    batch_name: str,
    number_of_batches: int,
    parser: Callable[[Any], list],
    query: Mapping[str, Any] | None = None,
    response_count: Callable[[Any], int] | None = None,
    check_more: Callable[[Any], bool] | None = None,
    next_page: Callable[[Any], str] | None = None,
    response_valid: Callable[[Reply], bool] | None = None,
    base_url: str = "",
    max_pages: int = 10_000,
    max_items: int | None = None,
    log: Callable[[str], None] | None = None,
) -> PagingResult:
    """Reads every page, queues every id, and says what it found.

    Ids are queued under a key made from the pipeline's name and the id, so a
    page read twice, after a retry, queues nothing twice.
    """
    valid = response_valid or default_response_valid
    more = check_more or (lambda data: False)       # with no way to ask, there is one page
    say = log or (lambda message: None)
    deal = RoundRobin(batch_name, number_of_batches)
    result = PagingResult()
    seen = {endpoint}

    data = _page(fetch, endpoint, query, valid, 1, result)
    if response_count is not None and response_count(data) == 0:
        result.pages = 1
        return result

    while True:
        result.pages += 1
        entries = []
        for api_id in parser(data):
            if max_items is not None and result.items >= max_items:
                break
            batch = deal.next()
            entries.append({"_id": f"{batch_name}:{api_id}", "api_id": str(api_id), "batch_id": batch, "attempts": 0})
            result.items += 1
            result.per_batch[batch] = result.per_batch.get(batch, 0) + 1
        if entries:
            store.put(IDS, entries)
        say(f"Page {result.pages}: {len(entries)} ids queued, {result.items} so far.")

        if max_items is not None and result.items >= max_items:
            say(f"Stopping at the limit of {max_items} ids.")
            break
        if not more(data):
            break
        if next_page is None:
            raise PipelineError("The API says there are more pages, but no next_page function was given to find them.")
        endpoint = endpoint_for(next_page(data), base_url)
        if endpoint in seen:
            raise PipelineError(f"The API gave a next page that was already read ({endpoint}), which would loop forever.")
        if result.pages >= max_pages:
            raise PipelineError(f"Stopped after {max_pages} pages, the most allowed in one run.")
        seen.add(endpoint)
        data = _page(fetch, endpoint, None, valid, result.pages + 1, result)
    return result


def _page(fetch: Fetch, endpoint: str, query: Mapping[str, Any] | None, valid: Callable[[Reply], bool],
          number: int, so_far: PagingResult) -> Any:
    reply = fetch(endpoint, query)
    kept = f" The {so_far.items} ids from earlier pages stay queued." if so_far.items else ""
    if reply.status == 429:
        raise RateLimited(f"The API said to slow down on page {number}.{kept}", reply.retry_after)
    if not valid(reply) or reply.data is None:
        why = f"status {reply.status}" if not valid(reply) else "an answer that was not JSON"
        raise RequestFailed(f"Page {number} ({endpoint}) came back with {why}.{kept}", reply.status)
    return reply.data
