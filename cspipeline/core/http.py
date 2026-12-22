"""Making requests, kept behind one small function so the rest never touches HTTP.

Everything else is given a `fetch(endpoint, params)` and gets back a Reply.
SessionFetcher is the real one: it wraps a `requests` session, such as the one
Airflow's HTTP hook hands out. Tests pass in fakes.
"""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Callable, Mapping
from urllib.parse import urlsplit

from .errors import PipelineError, RequestFailed


@dataclass(frozen=True)
class Reply:
    """What came back from one request."""

    status: int
    data: Any = None                    # the JSON in the body, or None if the body was not JSON
    url: str = ""
    retry_after: float | None = None    # how long the API asked us to wait, if it said

    @property
    def status_code(self) -> int:
        """The status under the name `requests` uses, so functions written for a response still work."""
        return self.status


Fetch = Callable[[str, "Mapping[str, Any] | None"], Reply]


def default_response_valid(reply: Reply) -> bool:
    """A reply is usable when its status is 200."""
    return reply.status == 200


def join_url(base_url: str, endpoint: str) -> str:
    """The base URL and an endpoint as one address, with exactly one slash between them."""
    if not base_url:
        return endpoint
    return base_url.rstrip("/") + "/" + endpoint.lstrip("/")


def endpoint_for(next_page: str, base_url: str) -> str:
    """Where to ask for the next page.

    An API may give the next page as a path or as a whole address. A whole
    address is only followed when it leads back to the API we were told to use:
    a response is not allowed to send the pipeline, and its credentials, anywhere else.
    """
    if "://" not in next_page:
        return next_page
    target, base = urlsplit(next_page), urlsplit(base_url)
    if base_url and (target.scheme, target.netloc) != (base.scheme, base.netloc):
        raise PipelineError(
            f"The API at {base.scheme}://{base.netloc} gave a next page on another site, "
            f"{target.scheme}://{target.netloc}, which will not be followed.")
    return next_page


class SessionFetcher:
    """Fetches with a `requests` session. Every request is a GET.

    `pause` is a number of seconds to wait between one request and the next,
    for APIs that allow only so many requests a minute.

    `rate_limit_wait` is how long, in seconds, it is willing to wait when the API
    says to slow down (429) and says for how long. Up to that long, it waits and
    asks again, so the caller never sees the 429 and carries on where it was.
    A longer wait, or a 429 that does not say how long, is handed back as it is.
    """

    def __init__(self, session: Any, base_url: str = "", *, timeout: float = 30.0,
                 options: Mapping[str, Any] | None = None, pause: float = 0.0, rate_limit_wait: float = 0.0,
                 sleep: Callable[[float], None] = time.sleep) -> None:
        self.session = session
        self.base_url = base_url
        self.options = {"timeout": timeout, **(options or {})}
        self.pause = pause
        self.rate_limit_wait = rate_limit_wait
        self._sleep = sleep
        self._asked_before = False

    def __call__(self, endpoint: str, params: Mapping[str, Any] | None = None) -> Reply:
        url = endpoint_for(endpoint, self.base_url)
        if "://" not in url:
            url = join_url(self.base_url, url)
        # Asking again after a wait is limited to a few times, in case an API keeps saying "one second more".
        # There is no wait after the last time: waiting only makes sense if it will ask again.
        asks = 5
        for ask in range(1, asks + 1):
            reply = self._ask(url, params)
            wait = reply.retry_after
            if reply.status != 429 or wait is None or wait > self.rate_limit_wait or ask == asks:
                break
            self._sleep(wait)
        return reply

    def _ask(self, url: str, params: Mapping[str, Any] | None) -> Reply:
        if self._asked_before and self.pause > 0:
            self._sleep(self.pause)
        self._asked_before = True
        try:
            response = self.session.get(url, params=dict(params) if params else None, **self.options)
        except Exception as problem:        # no answer at all: refused, timed out, name not found
            raise RequestFailed(f"No answer from {url}: {problem}") from problem
        try:
            data = response.json()
        except ValueError:
            data = None
        return Reply(status=response.status_code, data=data, url=str(getattr(response, "url", url)),
                     retry_after=_seconds(response.headers.get("Retry-After")))


def _seconds(text: str | None) -> float | None:
    try:
        return float(text) if text is not None else None
    except ValueError:
        return None     # a date instead of a number of seconds: the caller decides how long to wait
