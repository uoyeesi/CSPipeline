"""A made-up API, shaped like CourtListener's, for the demo and the tests.

It answers the two requests the pipeline makes, a page of a list and one record,
entirely in memory. Its opinions are invented and say so. It can also be told
to misbehave in the ways a real API does: a record that is gone, one that fails
a few times and then works, one that never works, and a limit on requests.
"""
from __future__ import annotations

from typing import Any, Iterable, Mapping
from urllib.parse import parse_qs, urlencode, urlsplit

from .core.http import Reply


class SampleApi:
    def __init__(self, opinions: int = 47, page_size: int = 10, base_url: str = "https://api.example.test/v4", *,
                 count_as_url: bool = True, gone: Iterable[int] = (), broken: Iterable[int] = (),
                 not_json: Iterable[int] = (), flaky: Mapping[int, int] | None = None,
                 limit: int | None = None) -> None:
        self.base_url = base_url.rstrip("/")
        self.page_size = page_size
        self.count_as_url = count_as_url        # version 4 gives an address for the total, not a number
        self.gone = set(gone)                   # answer 404
        self.broken = set(broken)               # answer 500, every time
        self.not_json = set(not_json)           # answer 200 with a body that is not JSON
        self.flaky = dict(flaky or {})          # id -> how many times to answer 500 before working
        self.limit = limit                      # after this many requests, answer 429
        self.requests = 0
        self.asked: list[str] = []
        self.opinions = {number: self._opinion(number) for number in range(1001, 1001 + opinions)}

    def _opinion(self, number: int) -> dict:
        day = (number - 1001) % 28 + 1
        return {
            "resource_uri": f"{self.base_url}/opinions/{number}/",
            "id": number,
            "absolute_url": f"/opinion/{number}/sample-v-example/",
            "cluster": f"{self.base_url}/clusters/{number + 5000}/",
            "author_id": None,
            "date_created": f"2026-11-{day:02d}T09:00:00-08:00",
            "date_modified": f"2026-12-{day:02d}T14:30:00-08:00",
            "type": "010combined",
            "sha1": f"{number:040x}",
            "page_count": number % 9 + 1,
            "download_url": None,
            "plain_text": f"Sample opinion {number}. This text is made up for testing and is not a court's.",
            "opinions_cited": [f"{self.base_url}/opinions/{number - 1}/"] if number > 1001 else [],
        }

    def reset_limit(self) -> None:
        """Lets requests through again, as a real limit does once time has passed."""
        self.requests = 0

    # As a fetch function: fetch(endpoint, params) -> Reply.
    def __call__(self, endpoint: str, params: Mapping[str, Any] | None = None) -> Reply:
        address = endpoint if "://" in endpoint else f"{self.base_url}/{endpoint.lstrip('/')}"
        if params:
            address += ("&" if "?" in address else "?") + urlencode(params)
        status, body, headers = self.handle(address)
        retry_after = float(headers["Retry-After"]) if "Retry-After" in headers else None
        return Reply(status=status, data=body if isinstance(body, (dict, list)) else None, url=address, retry_after=retry_after)

    # The answer to one address: (status, body, headers). A web server in the tests uses this too.
    def handle(self, address: str) -> tuple[int, Any, dict]:
        self.requests += 1
        self.asked.append(address)
        if self.limit is not None and self.requests > self.limit:
            return 429, {"detail": "Request was throttled."}, {"Retry-After": "60"}
        parts = urlsplit(address)
        base_path = urlsplit(self.base_url).path
        path = parts.path[len(base_path):].strip("/") if parts.path.startswith(base_path) else parts.path.strip("/")
        query = {key: values[-1] for key, values in parse_qs(parts.query).items()}

        if path == "opinions":
            return 200, self._page(query), {}
        if path.startswith("opinions/") and path.split("/")[1].isdigit():
            number = int(path.split("/")[1])
            if number in self.gone or number not in self.opinions:
                return 404, {"detail": "No Opinion matches the given query."}, {}
            if number in self.broken:
                return 500, {"detail": "Server error."}, {}
            if self.flaky.get(number, 0) > 0:
                self.flaky[number] -= 1
                return 500, {"detail": "Server error."}, {}
            if number in self.not_json:
                return 200, "<html>Down for maintenance</html>", {}
            return 200, self.opinions[number], {}
        return 404, {"detail": "Not found."}, {}

    def _page(self, query: dict) -> dict:
        numbers = sorted(self.opinions)
        start = int(query.get("cursor", 0))
        page = numbers[start:start + self.page_size]
        carried = {key: value for key, value in query.items() if key != "cursor"}

        def address(**extra: Any) -> str:
            return f"{self.base_url}/opinions/?{urlencode({**carried, **extra})}"

        results = [self.opinions[number] for number in page]
        if "fields" in query:
            wanted = query["fields"].split(",")
            results = [{field: opinion[field] for field in wanted if field in opinion} for opinion in results]
        return {
            "count": address(count="on") if self.count_as_url else len(numbers),
            "next": address(cursor=start + self.page_size) if start + self.page_size < len(numbers) else None,
            "previous": address(cursor=max(0, start - self.page_size)) if start > 0 else None,
            "results": results,
        }
