"""Test-wide isolation from the developer's real environment.

``pipeline.config`` resolves its dotenv path once at import, so HORIZON_ENV_FILE has
to be cleared before the module is first imported.

That alone is not enough: Nx's ``run-commands`` executor loads ``horizon/.env``
into the task environment before the command starts, and pydantic reads real
environment variables whether or not dotenv loading is switched off. So the
settings variables are also scrubbed from ``os.environ`` here -- otherwise a
developer's live Gitea URL and API token silently configure the test run, and a
test asserting an unset default passes or fails depending on whose machine it
is.
"""

import os
from urllib.parse import urlsplit

from psycopg.conninfo import conninfo_to_dict


# These are task-owned disposable clusters, never the user's other local stack.
# API fixture clusters have a separate allowlist and are intentionally excluded.
_DISPOSABLE_TARGETS = {
    ("55432", "horizon_debug"), ("55433", "horizon_t1_1_test"),
    ("55434", "horizon_t2_agent"), ("55435", "horizon_verify"),
    ("55436", "horizon_verify"), ("55437", "horizon_verify"),
    ("55442", "horizon_verify"), ("55443", "horizon_final"),
    ("55447", "horizon"), ("55448", "horizon_verify"),
    ("55452", "horizon_ranking_verify"), ("55453", "horizon_t41_boss"),
    ("55454", "horizon_ranking_fixture"),
    ("55455", "horizon_t42_agent"), ("55456", "horizon_t42_boss"),
    ("55457", "horizon_t42_master"), ("55458", "horizon_t42_agent_fixture"),
    ("55459", "horizon_t42_boss_fixture"), ("55460", "horizon_t42_master_fixture"),
    ("55461", "horizon_t45_feature"), ("55462", "horizon_t45_boss"),
    ("55463", "horizon_t45_master"), ("55464", "horizon_t45_feature_fixture"),
    ("55465", "horizon_t45_boss_fixture"), ("55466", "horizon_t45_master_fixture"),
    ("55467", "horizon_t53_feature"), ("55468", "horizon_t53_boss"),
    ("55469", "horizon_t53_master"), ("55470", "horizon_t53_feature_fixture"),
    ("55471", "horizon_t53_boss_fixture"), ("55472", "horizon_t53_master_fixture"),
    ("55473", "horizon_t34_feature"), ("55474", "horizon_t34_boss"),
    ("55475", "horizon_t34_master"), ("55476", "horizon_t34_feature_fixture"),
    ("55477", "horizon_t34_boss_fixture"), ("55478", "horizon_t34_master_fixture"),
}
_ROUTING_ENV = {"PGHOST", "PGHOSTADDR", "PGPORT", "PGDATABASE", "PGUSER",
                "PGSERVICE", "PGSERVICEFILE"}


def validate_local_test_database(value: str) -> None:
    """Reject unsafe effective libpq targets before any test can issue DDL."""
    if _ROUTING_ENV.intersection(os.environ):
        raise ValueError("Pipeline database tests reject libpq routing environment overrides.")
    if not value.startswith(("postgres://", "postgresql://")) or urlsplit(value).scheme not in {"postgres", "postgresql"}:
        raise ValueError("Pipeline database tests require an explicit disposable PostgreSQL URI.")
    try:
        params = conninfo_to_dict(value)
    except Exception:
        raise ValueError("Pipeline database test target is not an accepted disposable database.") from None
    if (set(params) - {"host", "port", "dbname", "user", "password"}
            or params.get("host") not in {"127.0.0.1", "localhost"}
            or (params.get("port"), params.get("dbname")) not in _DISPOSABLE_TARGETS):
        raise ValueError("Pipeline database test target is not an accepted disposable database.")

_LOCAL_TEST_DATABASE_URL = os.environ.get("HORIZON_TEST_DATABASE_URL")

# Unprefixed aliases accepted by pipeline.config.PipelineSettings. The
# PHI_/HORIZON_ forms are covered by the prefix sweep below.
_UNPREFIXED_SETTING_NAMES = frozenset()

for _name in [
    key
    for key in os.environ
    if key.startswith(("PHI_", "HORIZON_")) or key in _UNPREFIXED_SETTING_NAMES
]:
    del os.environ[_name]

os.environ["HORIZON_ENV_FILE"] = ""

# Validation precedes collection, including tests that drop schemas and roles.
if _LOCAL_TEST_DATABASE_URL:
    validate_local_test_database(_LOCAL_TEST_DATABASE_URL)
    os.environ["HORIZON_TEST_DATABASE_URL"] = _LOCAL_TEST_DATABASE_URL
