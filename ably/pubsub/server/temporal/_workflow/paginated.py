"""Paginated results in workflow code (TMPG2, TMPG4)."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Generic, Literal, TypeVar

from ably.pubsub.server.temporal._workflow.failure import ably_failure

T = TypeVar('T')

PageRelation = Literal['first', 'current', 'next']
PageFetcher = Callable[[dict[str, str], PageRelation], Awaitable[Any]]


def page_summary(summary: str, relation: PageRelation | None) -> str:
    """The summary of the activity for a related page (TMPC4f)."""
    return f'{summary} ({relation} page)' if relation else summary


def _no_link(relation: str, remediation: str) -> Exception:
    return ably_failure(f'No link to the {relation} page of results', 40400, 404, remediation)


class TemporalAblyPaginatedResult(Generic[T]):
    """A page of a paginated result, in workflow code. It mirrors the REST client's ``PaginatedResult``.

    ``items`` is the page's items. ``has_next()`` and ``is_last()`` schedule no activity. ``next()``,
    ``first()`` and ``current()`` each run the query's activity again, with the parameters of the link
    to that page.
    """

    def __init__(self, page: Mapping[str, Any], fetch_page: PageFetcher):
        items = page.get('items') if isinstance(page, Mapping) else None
        links = page.get('links') if isinstance(page, Mapping) else None
        self.__items: list[T] = items if isinstance(items, list) else []
        self.__links: Mapping[str, dict[str, str]] = links if isinstance(links, Mapping) else {}
        self._fetch_page = fetch_page

    @property
    def items(self) -> list[T]:
        return self.__items

    def has_next(self) -> bool:
        return bool(self.__links.get('next'))

    def is_last(self) -> bool:
        return not self.has_next()

    async def next(self) -> Any:
        """Runs the query's activity for the next page, or returns ``None`` if there is none (TMPG2c)."""
        link = self.__links.get('next')
        return await self._fetch_page(link, 'next') if link else None

    async def first(self) -> Any:
        """Runs the query's activity for the first page (TMPG2d)."""
        link = self.__links.get('first')
        if not link:
            raise _no_link(
                'first',
                'first() is only available on results from a paginated REST query, such as channel '
                'history or presence, whose response includes a link to the first page. This result has '
                'no such link.')
        return await self._fetch_page(link, 'first')

    async def current(self) -> Any:
        """Runs the query's activity for the current page again (TMPG2d)."""
        link = self.__links.get('current')
        if not link:
            raise _no_link(
                'current',
                'current() is only available on results from a paginated REST query whose response '
                'includes a link to the current page. This result has no such link. To page through '
                'results, use next() with has_next() or is_last() instead.')
        return await self._fetch_page(link, 'current')


class TemporalAblyHttpPaginatedResponse(TemporalAblyPaginatedResult[T]):
    """A page of the result of ``request()``, in workflow code (TMPG4)."""

    def __init__(self, page: Mapping[str, Any], fetch_page: PageFetcher):
        super().__init__(page, fetch_page)
        self.status_code: int = page.get('statusCode')
        self.success: bool = page.get('success')
        self.error_code: int | None = page.get('errorCode')
        self.error_message: str | None = page.get('errorMessage')
        self.error_detail: dict[str, str] | None = page.get('errorDetail')
        headers = page.get('headers')
        self.headers: dict[str, Any] = headers if isinstance(headers, Mapping) else {}


async def paginate(fetch: Callable[[Any, PageRelation | None], Awaitable[Any]],
                   params: Any) -> TemporalAblyPaginatedResult[Any]:
    """Runs a paginated query's activity for its first page, and returns the page."""
    async def fetch_page(page_params: dict[str, str], relation: PageRelation) -> TemporalAblyPaginatedResult:
        return TemporalAblyPaginatedResult(await fetch(page_params, relation), fetch_page)

    return TemporalAblyPaginatedResult(await fetch(params, None), fetch_page)
