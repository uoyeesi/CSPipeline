"""How to read CourtListener's answers: which ids are on a page, and where the next page is."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

__all__ = ["daily_query", "parser", "response_count", "check_more", "next_page", "response_valid"]


def daily_query(now: datetime | None = None) -> dict:
    """The query for opinions changed in the last day.

    Ordering by the date changed is what lets CourtListener page through as many
    results as there are. Asking for only the id keeps each page small.
    """
    since = (now or datetime.now(timezone.utc)) - timedelta(days=1)
    return {"date_modified__gte": since.isoformat(), "order_by": "date_modified", "fields": "id"}


def parser(response: dict) -> list:
    """The ids on one page of results."""
    return [result["id"] for result in response.get("results") or [] if result.get("id") is not None]


def response_count(response: dict) -> int:
    """How many results there are to work through, as far as the page says.

    Version 3 of the API gave the total as a number. Version 4 gives an address
    to ask for it instead, which would cost a request. Only "none at all" matters
    here, so when there is no number, the page's own results are counted.
    """
    count = response.get("count")
    if isinstance(count, int) and not isinstance(count, bool):
        return count
    return len(response.get("results") or [])


def check_more(response: dict) -> bool:
    """True when there is another page."""
    return bool(response.get("next"))


def next_page(response: dict) -> str:
    """The address of the next page."""
    following = response.get("next")
    if not following:
        raise ValueError("The response has no next page.")
    return following


def response_valid(response) -> bool:
    """True for any 2xx status."""
    return 200 <= response.status_code < 300
