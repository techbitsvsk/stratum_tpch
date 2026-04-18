import os
from functools import lru_cache

from pyiceberg.catalog import load_catalog, Catalog


@lru_cache(maxsize=1)
def get_catalog() -> Catalog:
    """Return a process-wide singleton PyIceberg REST catalog.

    Connects to the Nessie Iceberg REST endpoint (/iceberg/v1/config).
    Nessie 0.82+ bundles the Iceberg REST catalog service natively.

    Environment variables:
        ICEBERG_REST_URI — REST catalog base URL (default: http://nessie:19120/iceberg)
        MINIO_ENDPOINT   — MinIO S3 API URL      (default: http://minio:9000)
        MINIO_ACCESS_KEY — MinIO access key      (default: minioadmin)
        MINIO_SECRET_KEY — MinIO secret key      (default: minioadmin)
    """
    rest_uri   = os.environ.get("ICEBERG_REST_URI",  "http://nessie:19120/iceberg")
    endpoint   = os.environ.get("MINIO_ENDPOINT",   "http://minio:9000")
    access_key = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
    secret_key = os.environ.get("MINIO_SECRET_KEY", "minioadmin")

    return load_catalog(
        "nessie",
        **{
            "type":                 "rest",
            "uri":                  rest_uri,
            "s3.endpoint":          endpoint,
            "s3.access-key-id":     access_key,
            "s3.secret-access-key": secret_key,
            "s3.path-style-access": "true",
        },
    )


def ensure_namespace(namespace: str) -> None:
    from pyiceberg.exceptions import NamespaceAlreadyExistsError
    catalog = get_catalog()
    try:
        catalog.create_namespace(namespace)
    except NamespaceAlreadyExistsError:
        pass
