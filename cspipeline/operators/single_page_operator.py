from __future__ import annotations

from ..core.paging import PagingResult, collect_ids
from .api_operator import BaseAPIOperator


class APISinglePageOperator(BaseAPIOperator):
    """
    Operator designed to query an endpoint that lists every id in one response.
    Builds on top of BaseAPIOperator.
    """

    def _collect(self, fetch, store) -> PagingResult:
        return collect_ids(fetch, self.endpoint, store, base_url=fetch.base_url, **self._settings())
