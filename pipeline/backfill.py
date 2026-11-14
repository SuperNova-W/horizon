"""Explicit, idempotent T2.5 repair job for already complete historical runs."""

from dagster import job, op


@op(required_resource_keys={"postgres"})
def backfill_blame_commit_summaries_op(context) -> int:
    inserted = context.resources.postgres.backfill_blame_commit_summaries()
    context.log.info("Backfilled %d blame commit summary rows", inserted)
    return inserted


@job(description="Backfill missing blame_commit_summary rows for complete runs (T2.5).")
def backfill_blame_commit_summary():
    backfill_blame_commit_summaries_op()
