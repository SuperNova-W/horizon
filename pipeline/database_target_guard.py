"""Validation helpers for isolated local PostgreSQL test and acceptance runs."""

import os
from urllib.parse import urlsplit

from psycopg.conninfo import conninfo_to_dict


# Task-owned disposable clusters; API fixture clusters have a separate guard.
DISPOSABLE_TARGETS = {
    ("55561", "horizon_t73_feature"),
    ("55562", "horizon_t73_boss"),
    ("55563", "horizon_t73_master"),
    ("55564", "horizon_t73_feature_fixture"),
    ("55565", "horizon_t73_boss_fixture"),
    ("55566", "horizon_t73_master_fixture"),

    ("55546", "horizon_t69_feature"),
    ("55547", "horizon_t69_boss"),
    ("55548", "horizon_t69_master"),
    ("55549", "horizon_t69_feature_fixture"),
    ("55550", "horizon_t69_boss_fixture"),
    ("55551", "horizon_t69_master_fixture"),

    ("55537", "horizon_t58_feature"),
    ("55538", "horizon_t58_boss"),
    ("55539", "horizon_t58_master"),
    ("55540", "horizon_t58_feature_fixture"),
    ("55541", "horizon_t58_boss_fixture"),
    ("55542", "horizon_t58_master_fixture"),

    ("55531", "horizon_t59_feature"),
    ("55532", "horizon_t59_boss"),
    ("55533", "horizon_t59_master"),
    ("55534", "horizon_t59_feature_fixture"),
    ("55535", "horizon_t59_boss_fixture"),
    ("55536", "horizon_t59_master_fixture"),

    ("55528", "horizon_t66_feature_fixture"),
    ("55529", "horizon_t66_boss_fixture"),
    ("55530", "horizon_t66_master_fixture"),

    ("55522", "horizon_t46_feature"),
    ("55523", "horizon_t46_boss"),
    ("55524", "horizon_t46_master"),
    ("55525", "horizon_t46_feature_fixture"),
    ("55526", "horizon_t46_boss_fixture"),
    ("55527", "horizon_t46_master_fixture"),
    ("55516", "horizon_t57_feature"),
    ("55517", "horizon_t57_boss"),
    ("55518", "horizon_t57_master"),
    ("55519", "horizon_t57_feature_fixture"),
    ("55520", "horizon_t57_boss_fixture"),
    ("55521", "horizon_t57_master_fixture"),
    ("55492", "horizon_t44_feature"),
    ("55493", "horizon_t44_boss"),
    ("55494", "horizon_t44_master"),
    ("55495", "horizon_t44_feature_fixture"),
    ("55496", "horizon_t44_boss_fixture"),
    ("55497", "horizon_t44_master_fixture"),
    ("55507", "horizon_t56_feature"),
    ("55508", "horizon_t56_boss"),
    ("55509", "horizon_t56_master"),
    ("55510", "horizon_t56_feature_fixture"),
    ("55511", "horizon_t56_boss_fixture"),
    ("55512", "horizon_t56_master_fixture"),
    ("55513", "horizon_t65_feature_fixture"),
    ("55514", "horizon_t65_boss_fixture"),
    ("55515", "horizon_t65_master_fixture"),
    ("55501", "horizon_t55_feature"),
    ("55502", "horizon_t55_boss"),
    ("55503", "horizon_t55_master"),
    ("55504", "horizon_t55_feature_fixture"),
    ("55505", "horizon_t55_boss_fixture"),
    ("55506", "horizon_t55_master_fixture"),
    ("55485", "horizon_t43_feature"),
    ("55486", "horizon_t43_boss"),
    ("55487", "horizon_t43_master"),
    ("55488", "horizon_t43_feature_fixture"),
    ("55489", "horizon_t43_boss_fixture"),
    ("55490", "horizon_t43_master_fixture"),
    ("55491", "horizon_full_integration"),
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
    ("55479", "horizon_t54_feature"),
    ("55480", "horizon_t54_boss"),
    ("55481", "horizon_t54_master"),
    ("55482", "horizon_t54_feature_fixture"),
    ("55483", "horizon_t54_boss_fixture"),
    ("55484", "horizon_t54_master_fixture"),
}
T53_ACCEPTANCE_TARGETS = frozenset({
    ("55467", "horizon_t53_feature"), ("55468", "horizon_t53_boss"),
    ("55469", "horizon_t53_master"), ("55470", "horizon_t53_feature_fixture"),
    ("55471", "horizon_t53_boss_fixture"), ("55472", "horizon_t53_master_fixture"),
})
T54_ACCEPTANCE_TARGETS = frozenset({
    ("55479", "horizon_t54_feature"), ("55480", "horizon_t54_boss"),
    ("55481", "horizon_t54_master"), ("55482", "horizon_t54_feature_fixture"),
    ("55483", "horizon_t54_boss_fixture"), ("55484", "horizon_t54_master_fixture"),
})
T73_ACCEPTANCE_TARGETS = frozenset([('55561', 'horizon_t73_feature'), ('55562', 'horizon_t73_boss'), ('55563', 'horizon_t73_master'), ('55564', 'horizon_t73_feature_fixture'), ('55565', 'horizon_t73_boss_fixture'), ('55566', 'horizon_t73_master_fixture')])
_ROUTING_ENV = {"PGHOST", "PGHOSTADDR", "PGPORT", "PGDATABASE", "PGUSER",
                "PGSERVICE", "PGSERVICEFILE"}


def validate_local_test_database(value: str, *, allowed_targets=None) -> None:
    """Reject unsafe effective libpq targets before a caller can connect."""
    if _ROUTING_ENV.intersection(os.environ):
        raise ValueError("Pipeline database tests reject libpq routing environment overrides.")
    parsed = urlsplit(value)
    if (not value.startswith(("postgres://", "postgresql://"))
            or parsed.scheme not in {"postgres", "postgresql"} or parsed.query or parsed.fragment):
        raise ValueError("Pipeline database tests require an explicit disposable PostgreSQL URI.")
    try:
        params = conninfo_to_dict(value)
    except Exception:
        raise ValueError("Pipeline database test target is not an accepted disposable database.") from None
    target = (params.get("port"), params.get("dbname"))
    if (set(params) - {"host", "port", "dbname", "user", "password"}
            or params.get("host") not in {"127.0.0.1", "localhost"}
            or target not in DISPOSABLE_TARGETS
            or (allowed_targets is not None and target not in allowed_targets)):
        raise ValueError("Pipeline database test target is not an accepted disposable database.")


def validate_t53_acceptance_database(value: str) -> None:
    """Allow only the six explicitly reserved T5.3 acceptance databases."""
    validate_local_test_database(value, allowed_targets=T53_ACCEPTANCE_TARGETS)


def validate_t54_acceptance_database(value: str) -> None:
    """Allow only the six exact, pre-registered T5.4 actor pairs."""
    validate_local_test_database(value, allowed_targets=T54_ACCEPTANCE_TARGETS)


def validate_t73_acceptance_database(value: str) -> None:
    """Allow only the six reserved final weekly-pipeline actor pairs."""
    validate_local_test_database(value, allowed_targets=T73_ACCEPTANCE_TARGETS)
