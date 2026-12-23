"""Preparing the lake: the bucket, and a warehouse in the catalog that points at it."""

from __future__ import annotations

from typing import Any

import httpx
from pyarrow.fs import S3FileSystem
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.io import FileIO
from pyiceberg.typedef import EMPTY_DICT, Properties

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.errors import LakeError

_ENDPOINT = "s3.endpoint"


class LakeCatalog(RestCatalog):
    """The catalog says where the store is as it sees it, from inside Compose. PyIceberg would
    take its word for it; this process goes by its own settings."""

    def _load_file_io(
        self, properties: Properties = EMPTY_DICT, location: str | None = None
    ) -> FileIO:
        from_here = {**properties, _ENDPOINT: self.properties[_ENDPOINT]}
        return super()._load_file_io(from_here, location)


def connect(settings: Settings) -> Catalog:
    return LakeCatalog(
        "lake",
        **{
            "uri": f"{settings.catalog_url}/catalog",
            "warehouse": settings.warehouse,
            _ENDPOINT: settings.s3_endpoint,
            "s3.access-key-id": settings.s3_access_key.get_secret_value(),
            "s3.secret-access-key": settings.s3_secret_key.get_secret_value(),
            "s3.region": settings.s3_region,
        },
    )


def prepare_warehouse(settings: Settings) -> None:
    """Safe to repeat."""
    _create_bucket(settings)
    with httpx.Client(base_url=f"{settings.catalog_url}/management/v1", timeout=30) as catalog:
        if not _call(catalog, "GET", "/info")["bootstrapped"]:
            _call(catalog, "POST", "/bootstrap", {"accept-terms-of-use": True})
        known = _call(catalog, "GET", "/warehouse")["warehouses"]
        if all(warehouse["name"] != settings.warehouse for warehouse in known):
            _call(catalog, "POST", "/warehouse", _warehouse(settings))


def drop_tables(catalog: Catalog) -> None:
    """Deletes every table in the warehouse and its files, and the views."""
    for namespace in catalog.list_namespaces():
        for view in catalog.list_views(namespace):
            catalog.drop_view(view)
        for table in catalog.list_tables(namespace):
            catalog.purge_table(table)
        catalog.drop_namespace(namespace)


def _create_bucket(settings: Settings) -> None:
    storage = S3FileSystem(
        access_key=settings.s3_access_key.get_secret_value(),
        secret_key=settings.s3_secret_key.get_secret_value(),
        endpoint_override=settings.s3_endpoint,
        region=settings.s3_region,
        allow_bucket_creation=True,
        connect_timeout=10,
    )
    try:
        storage.create_dir(settings.s3_bucket)
    except OSError as error:
        raise LakeError(f"cannot create the bucket at {settings.s3_endpoint}: {error}") from error


def _warehouse(settings: Settings) -> dict[str, Any]:
    return {
        "warehouse-name": settings.warehouse,
        "storage-profile": {
            "type": "s3",
            "flavor": "s3-compat",
            "bucket": settings.s3_bucket,
            "key-prefix": settings.warehouse,
            "endpoint": settings.catalog_s3_endpoint,
            "region": settings.s3_region,
            "path-style-access": True,
            "sts-enabled": False,
            "remote-signing-enabled": False,
        },
        "storage-credential": {
            "type": "s3",
            "credential-type": "access-key",
            "aws-access-key-id": settings.s3_access_key.get_secret_value(),
            "aws-secret-access-key": settings.s3_secret_key.get_secret_value(),
        },
    }


def _call(catalog: httpx.Client, method: str, path: str, body: dict[str, Any] | None = None) -> Any:
    try:
        response = catalog.request(method, path, json=body)
        response.raise_for_status()
    except httpx.HTTPStatusError as error:
        raise LakeError(f"the catalog refused {method} {path}: {error.response.text}") from error
    except httpx.HTTPError as error:
        raise LakeError(f"the catalog does not answer at {catalog.base_url}: {error}") from error
    return response.json() if response.content else None
