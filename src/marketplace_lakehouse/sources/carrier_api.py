"""Asking the delivery company's API, which wants to be asked slowly and fails now and then."""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from datetime import datetime
from typing import Any

import httpx

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.errors import SourceError

_PASSING = {429, 500, 502, 503, 504}
_LONGEST_WAIT_SECONDS = 60.0


class CarrierApi:
    def __init__(
        self, client: httpx.Client, attempts: int, sleep: Callable[[float], None] = time.sleep
    ) -> None:
        self._client = client
        self._attempts = attempts
        self._sleep = sleep

    @classmethod
    @contextmanager
    def connect(cls, settings: Settings) -> Iterator[CarrierApi]:
        with httpx.Client(
            base_url=settings.carrier_url,
            headers={"X-Api-Key": settings.carrier_api_key.get_secret_value()},
            timeout=httpx.Timeout(30, connect=5),
        ) as client:
            yield cls(client, settings.carrier_attempts)

    def parcels(
        self, updated_from: datetime | None, updated_to: datetime
    ) -> Iterator[Mapping[str, object]]:
        """Parcels as they are now, if their last update is in the half-open window."""
        query = {"updated_to": updated_to.isoformat()}
        if updated_from is not None:
            query["updated_from"] = updated_from.isoformat()
        while True:
            page = self._get("/v1/parcels", query)
            try:
                parcels, next_page = page["parcels"], page["next"]
                yield from (dict(parcel) for parcel in parcels)
            except (KeyError, TypeError, ValueError) as error:
                raise SourceError(
                    f"the carrier's API answered with something else than parcels: {error!r}"
                ) from error
            if next_page is None:
                return
            query["after"] = next_page

    def _get(self, path: str, query: Mapping[str, str]) -> Any:
        """Asks again after errors that pass, waiting as long as the API says or ever longer."""
        for attempt in range(1, self._attempts + 1):
            wait = 0.5 * 2**attempt
            try:
                response = self._client.get(path, params=query)
                if response.status_code not in _PASSING:
                    response.raise_for_status()
                    return response.json()
                problem = f"{response.status_code} {response.reason_phrase}"
                if (told := response.headers.get("Retry-After", "")).isdecimal():
                    wait = float(told)
            except httpx.TransportError as error:
                problem = f"{type(error).__name__} {error}".strip()
            except httpx.HTTPStatusError as error:
                raise SourceError(
                    f"the carrier's API refused GET {path}: {error.response.status_code} "
                    f"{error.response.text}"
                ) from error
            except ValueError as error:
                raise SourceError(f"the carrier's API answered with no JSON: {error}") from error
            if attempt < self._attempts:
                self._sleep(min(wait, _LONGEST_WAIT_SECONDS))
        raise SourceError(
            f"the carrier's API at {self._client.base_url} still fails after {self._attempts} "
            f"attempts: {problem}"
        )
