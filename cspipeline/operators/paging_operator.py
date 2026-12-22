from __future__ import annotations

from typing import Any, Callable, Optional

from ..core.paging import PagingResult, collect_ids
from .api_operator import BaseAPIOperator

# Much of the design of this Operator is based off Airflow's HTTP operator.
# It's been extended to allow for multiple requests in the event an API has "pages"
# of data.


class APIPagingOperator(BaseAPIOperator):
    """
    Operator designed to query an endpoint that lists ids over several pages.
    Builds on top of BaseAPIOperator.

    :param next_page: Function that takes the JSON of a response and returns where the next page is,
                      as a full URL or as an endpoint.
    :param check_more: Function that takes the JSON of a response and says whether there are more
                       pages. Without it, only the first page is read.
    """

    def __init__(
        self,
        next_page: Optional[Callable[[Any], str]] = None,
        check_more: Optional[Callable[[Any], bool]] = None,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.next_page = next_page
        self.check_more = check_more

    def _collect(self, fetch, store) -> PagingResult:
        return collect_ids(fetch, self.endpoint, store, check_more=self.check_more, next_page=self.next_page,
                           base_url=fetch.base_url, **self._settings())
