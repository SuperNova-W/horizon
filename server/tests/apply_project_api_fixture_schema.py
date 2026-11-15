"""Materialize the real schema asset on the guarded API fixture database."""

import os

from dagster import materialize

from pipeline.assets.persistence import feature_store_schema
from pipeline.storage import PostgresResource


url = os.environ["HORIZON_DATABASE_URL"]
result = materialize(
    [feature_store_schema],
    resources={"postgres": PostgresResource(database_url=url)},
)
if not result.success:
    raise RuntimeError("The local Horizon feature_store_schema asset failed.")
