"""What can go wrong while the pipeline runs."""
from __future__ import annotations


class PipelineError(Exception):
    """Something the pipeline could not carry on from."""


class RequestFailed(PipelineError):
    """A request did not come back with a usable answer."""

    def __init__(self, message: str, status: int = 0) -> None:
        super().__init__(message)
        self.status = status


class RateLimited(PipelineError):
    """The API said to slow down (HTTP 429).

    This is not a failure of any one record. The work stops, everything not yet
    done stays queued, and the next run carries on from there.
    """

    def __init__(self, message: str, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after
