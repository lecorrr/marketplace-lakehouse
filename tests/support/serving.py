"""The delivery company's API over HTTP, in a thread of the tests' own process."""

from __future__ import annotations

import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager

import uvicorn
from carrier_api.app import CarrierSettings, create_app

from marketplace_lakehouse.config import Settings


def carrier_settings(settings: Settings, database: str) -> CarrierSettings:
    """An API that has the records of one shop, and no bad days."""
    return CarrierSettings(
        api_key=settings.carrier_api_key,
        db_host=settings.shop_host,
        db_port=settings.shop_port,
        db_name=database,
        db_password=settings.carrier_db_password,
        requests_per_second=1000,
        fail_every=0,
    )


@contextmanager
def serving(settings: CarrierSettings) -> Iterator[str]:
    """Yields the address."""
    server = uvicorn.Server(
        uvicorn.Config(create_app(settings), host="127.0.0.1", port=0, log_level="error")
    )
    thread = threading.Thread(target=server.run, name="carrier-api")
    thread.start()
    try:
        deadline = time.monotonic() + 30
        while not server.started:
            assert thread.is_alive(), "the API did not start"
            assert time.monotonic() < deadline, "the API takes too long to start"
            time.sleep(0.01)
        port = server.servers[0].sockets[0].getsockname()[1]
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        thread.join(timeout=30)
