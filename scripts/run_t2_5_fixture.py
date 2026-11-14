"""Offline T2.5 end-to-end fixture: local Git, fake source APIs, loopback Postgres."""

from __future__ import annotations

import ipaddress
import os
from urllib.parse import urlparse

from psycopg import connect

from pipeline.fixture_t25 import run_t25_blame_fixture


def main() -> int:
    database_url = os.environ.get("HORIZON_TEST_DATABASE_URL", "")
    parsed = urlparse(database_url)
    try:
        loopback = ipaddress.ip_address(parsed.hostname or "").is_loopback
    except ValueError:
        loopback = parsed.hostname == "localhost"
    if not database_url or not loopback:
        raise SystemExit("Set HORIZON_TEST_DATABASE_URL to loopback-only throwaway Postgres.")

    result, organization, repository = run_t25_blame_fixture(
        database_url, persistent_instance=bool(os.environ.get("DAGSTER_HOME"))
    )
    run_id = result.run_id
    checks = {
        event.asset_check_evaluation_data.check_name:
        event.asset_check_evaluation_data.passed
        for event in result.all_events
        if event.event_type_value == "ASSET_CHECK_EVALUATION"
    }
    materializations = {
        tuple(event.asset_key.path): event.event_specific_data.materialization.metadata
        for event in result.all_events
        if event.event_type_value == "ASSET_MATERIALIZATION"
    }
    with connect(database_url) as connection:
        manifest = connection.execute("""
            SELECT status, source_commit_sha, persisted_counts
            FROM horizon_gt_features.pipeline_runs WHERE run_id = %s
        """, (run_id,)).fetchone()
        blame_lines = connection.execute(
            "SELECT count(*) FROM horizon_gt_features.blame_records WHERE run_id = %s", (run_id,)
        ).fetchone()[0]
        summary_rows, summary_lines = connection.execute("""
            SELECT count(*), coalesce(sum(line_count),0)
            FROM horizon_gt_features.blame_commit_summary WHERE run_id = %s
        """, (run_id,)).fetchone()
        unresolved_rows, unresolved_lines = connection.execute("""
            SELECT count(*), coalesce(sum(line_count),0)
            FROM horizon_gt_features.blame_commit_summary
            WHERE run_id = %s AND authentik_user_pk IS NULL
        """, (run_id,)).fetchone()
    if manifest is None or manifest[0] != "complete":
        raise SystemExit(f"fixture manifest did not complete: {manifest}")
    if blame_lines != 1 or summary_rows != 1 or summary_lines != blame_lines:
        raise SystemExit(f"fixture SQL spotcheck failed: blame={blame_lines}, summary={summary_rows}/{summary_lines}")
    if not checks or not all(checks.values()):
        raise SystemExit(f"asset checks did not all pass: {checks}")

    summary_metadata = materializations[("horizon_gt_features", "persist_blame_commit_summary")]
    expected_summary_metadata = {
        "run_id": run_id,
        "summary_rows": summary_rows,
        "summarized_lines": summary_lines,
        "unresolved_identity_rows": unresolved_rows,
        "unresolved_identity_lines": unresolved_lines,
    }
    actual_summary_metadata = {key: summary_metadata[key].value for key in expected_summary_metadata}
    if actual_summary_metadata != expected_summary_metadata:
        raise SystemExit(f"summary materialization metadata mismatch: {actual_summary_metadata}")
    prune_metadata = materializations[("horizon_gt_features", "prune_blame_lines")]
    actual_prune_metadata = {
        key: prune_metadata[key].value for key in ("run_id", "deleted_rows")
    }
    if actual_prune_metadata["run_id"] != run_id or actual_prune_metadata["deleted_rows"] < 0:
        raise SystemExit(f"prune materialization metadata mismatch: {actual_prune_metadata}")

    print(f"dagster_run_id={run_id}")
    print(f"repository={organization}/{repository}")
    print(f"source_commit_sha={manifest[1]}")
    print(f"run_status={manifest[0]}")
    print(f"persisted_counts={manifest[2]}")
    print(f"blame_records_rows={blame_lines}")
    print(f"blame_commit_summary_rows={summary_rows}; summarized_lines={summary_lines}")
    print(f"summary_materialization_metadata={actual_summary_metadata}")
    print(f"prune_materialization_metadata={actual_prune_metadata}")
    print(f"asset_checks={checks}")
    print(f"dagster_instance={'persistent' if os.environ.get('DAGSTER_HOME') else 'ephemeral'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
