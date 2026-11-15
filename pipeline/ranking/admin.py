"""Trusted local administration for immutable ranking finalization and notes."""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg
from psycopg.types.json import Jsonb
from .read_models import validate_file_type_evidence

from ..config import PipelineConfigError, get_pipeline_settings


class AdminError(ValueError):
    """A requested administrative operation violates the ranking contract."""


@dataclass(frozen=True)
class FinalizeResult:
    ranking_run_id: str
    season_type: str
    season_year: int
    finalized_at: Any
    finalized_by: str
    idempotent: bool


def _lock_season(connection, season_type: str, season_year: int) -> None:
    connection.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
        (f"horizon_api.ranking_final:{season_type}:{season_year}",),
    )


def _published_ledger_matches(connection, run_id: str, run_row: tuple) -> None:
    season_type, season_year, as_of, published_at = run_row
    if published_at is None:
        raise AdminError("Published ranking run has no original published_at value.")
    ledger = connection.execute(
        """SELECT season_type,season_year,as_of,published_at FROM horizon_api.publication_runs
           WHERE domain='ranking' AND run_id=%s""",
        (run_id,),
    ).fetchone()
    if ledger is None or ledger != (season_type, season_year, as_of, published_at):
        raise AdminError("Ranking run does not match its immutable published ledger.")
    score_count = connection.execute(
        "SELECT count(*) FROM horizon_ranking.member_scores WHERE ranking_run_id=%s",
        (run_id,),
    ).fetchone()[0]
    if connection.execute(
        "SELECT count(*) FROM horizon_api.ranking_leaderboard WHERE ranking_run_id=%s",
        (run_id,),
    ).fetchone()[0] != score_count or connection.execute(
        "SELECT count(*) FROM horizon_api.ranking_member_detail WHERE ranking_run_id=%s",
        (run_id,),
    ).fetchone()[0] != score_count:
        raise AdminError("Published leaderboard or member documents do not match stored scores.")
    mismatch = connection.execute(
        """SELECT EXISTS (
             (SELECT authentik_user_pk,project_pk FROM horizon_ranking.member_scores WHERE ranking_run_id=%s
              EXCEPT SELECT authentik_user_pk,project_pk FROM horizon_api.ranking_leaderboard WHERE ranking_run_id=%s)
             UNION ALL
             (SELECT authentik_user_pk,project_pk FROM horizon_ranking.member_scores WHERE ranking_run_id=%s
              EXCEPT SELECT authentik_user_pk,project_pk FROM horizon_api.ranking_member_detail WHERE ranking_run_id=%s)
           )""",
        (run_id, run_id, run_id, run_id),
    ).fetchone()[0]
    if mismatch:
        raise AdminError("Published member identities do not match the frozen score rows.")
    private = {(user, project): evidence for user, project, evidence in connection.execute(
        "SELECT authentik_user_pk,project_pk,file_type_evidence FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s",
        (run_id,),
    ).fetchall()}
    serving = {(user, project): evidence for user, project, evidence in connection.execute(
        "SELECT authentik_user_pk,project_pk,file_type_evidence FROM horizon_api.ranking_leaderboard WHERE ranking_run_id=%s",
        (run_id,),
    ).fetchall()}
    try:
        if private.keys() != serving.keys() or any(
            validate_file_type_evidence(private[key]) != validate_file_type_evidence(serving[key])
            for key in private
        ):
            raise AdminError("Published file-type evidence does not match its frozen snapshot.")
    except (TypeError, ValueError) as error:
        raise AdminError("Published file-type evidence is malformed.") from error


def finalize_ranking(connection: psycopg.Connection, ranking_run_id: str, by: str, *, replace: bool = False) -> FinalizeResult:
    actor = by.strip()
    if not actor or len(actor) > 180:
        raise AdminError("--by must be a non-empty Authentik user identifier (at most 180 characters).")
    try:
        run_id = str(ranking_run_id)
        # Validate UUID syntax before it reaches any query.
        from uuid import UUID
        run_id = str(UUID(run_id))
    except (ValueError, TypeError, AttributeError) as error:
        raise AdminError("--ranking-run-id must be a ranking run UUID.") from error

    # A non-locking scope read lets every finalization path acquire the same
    # semester advisory lock before taking any ranking_runs row lock.  Taking
    # the target row first deadlocks when a retry holds it while a replacement
    # holds the advisory lock and then tries to clear that target as current.
    scope = connection.execute(
        "SELECT season_type,season_year FROM horizon_ranking.ranking_runs WHERE ranking_run_id=%s",
        (run_id,),
    ).fetchone()
    if scope is None:
        raise AdminError("Ranking run does not exist.")
    _lock_season(connection, scope[0], scope[1])

    run = connection.execute(
        """SELECT season_type,season_year,as_of,published_at,status,is_final,finalized_at,finalized_by
           FROM horizon_ranking.ranking_runs WHERE ranking_run_id=%s FOR UPDATE""",
        (run_id,),
    ).fetchone()
    if run is None:
        raise AdminError("Ranking run does not exist.")
    season_type, season_year, as_of, published_at, status, is_final, finalized_at, finalized_by = run
    if (season_type, season_year) != scope:
        raise AdminError("Ranking run semester changed while finalization was starting; retry the operation.")
    if status != "published":
        raise AdminError("Only an actually published ranking run can be finalized.")
    _published_ledger_matches(connection, run_id, run[:4])
    pointer = connection.execute(
        """SELECT run_id,as_of,published_at FROM horizon_api.publications
           WHERE domain='ranking_final' AND season_type=%s AND season_year=%s FOR UPDATE""",
        (season_type, season_year),
    ).fetchone()
    current_id = pointer[0] if pointer else None

    if is_final:
        if current_id == run_id and pointer[1:] == (as_of, published_at):
            if finalized_at is None or finalized_by is None:
                raise AdminError("Final ranking metadata is incomplete.")
            return FinalizeResult(run_id, season_type, season_year, finalized_at, finalized_by, True)
        raise AdminError("Run finalization metadata conflicts with the semester final pointer.")

    current_final = connection.execute(
        """SELECT ranking_run_id::text FROM horizon_ranking.ranking_runs
           WHERE season_type=%s AND season_year=%s AND is_final FOR UPDATE""",
        (season_type, season_year),
    ).fetchall()
    if current_id is None and current_final:
        raise AdminError("A final ranking exists without its ranking_final pointer.")
    if current_id is not None:
        if len(current_final) != 1 or current_final[0][0] != current_id:
            raise AdminError("The ranking_final pointer does not resolve to the semester's final run.")
        if current_id != run_id and not replace:
            raise AdminError("Another run is already final for this semester; pass --replace to switch it.")
    elif current_final:
        raise AdminError("A different run is already final for this semester.")

    if current_id is not None and current_id != run_id:
        connection.execute(
            """UPDATE horizon_ranking.ranking_runs SET is_final=false
               WHERE ranking_run_id=%s AND is_final""",
            (current_id,),
        )
    updated = connection.execute(
        """UPDATE horizon_ranking.ranking_runs
           SET is_final=true,finalized_by=%s,finalized_at=now()
           WHERE ranking_run_id=%s AND status='published' AND NOT is_final
           RETURNING finalized_at,finalized_by""",
        (actor, run_id),
    ).fetchone()
    if updated is None:
        raise AdminError("Ranking run changed before it could be finalized.")
    connection.execute(
        """INSERT INTO horizon_api.publications
             (domain,season_type,season_year,run_id,as_of,published_at,previous_run_id)
           VALUES ('ranking_final',%s,%s,%s,%s,%s,%s)
           ON CONFLICT (domain,season_type,season_year) DO UPDATE SET
             run_id=EXCLUDED.run_id,as_of=EXCLUDED.as_of,
             published_at=EXCLUDED.published_at,previous_run_id=EXCLUDED.previous_run_id""",
        (season_type, season_year, run_id, as_of, published_at, current_id),
    )
    return FinalizeResult(run_id, season_type, season_year, updated[0], updated[1], False)


def _read_compare_run(connection, run_id: str) -> tuple[dict, dict[tuple[str, str], dict]]:
    try:
        from uuid import UUID
        run_id = str(UUID(run_id))
    except (ValueError, TypeError, AttributeError) as error:
        raise AdminError(f"Invalid ranking run UUID: {run_id!r}.") from error
    run = connection.execute(
        """SELECT ranking_run_id::text,season_type,season_year,as_of,rubric_version,status
           FROM horizon_ranking.ranking_runs WHERE ranking_run_id=%s""",
        (run_id,),
    ).fetchone()
    if run is None:
        raise AdminError(f"Ranking run {run_id} does not exist.")
    if run[5] not in {"scored", "published"}:
        raise AdminError("Compare requires persisted scored or published ranking runs.")
    rows = connection.execute(
        """SELECT authentik_user_pk,project_pk,status,overall_score,rank_in_group,ranked_in_group
           FROM horizon_ranking.member_scores WHERE ranking_run_id=%s""",
        (run_id,),
    ).fetchall()
    return ({"ranking_run_id": run[0], "season_type": run[1], "season_year": run[2],
             "as_of": run[3], "rubric_version": run[4]},
            {(row[0], row[1]): {"status": row[2], "score": row[3], "rank": row[4], "ranked_in_group": row[5]} for row in rows})


def compare_runs(connection: psycopg.Connection, base_id: str, candidate_id: str) -> dict:
    base, base_rows = _read_compare_run(connection, base_id)
    candidate, candidate_rows = _read_compare_run(connection, candidate_id)
    if (base["season_type"], base["season_year"]) != (candidate["season_type"], candidate["season_year"]):
        raise AdminError("Compare requires runs from the same semester.")
    records = []
    for identity in sorted(set(base_rows) | set(candidate_rows)):
        before = base_rows.get(identity)
        after = candidate_rows.get(identity)
        if before is None:
            change = "added"
        elif after is None:
            change = "removed"
        else:
            change = "present"
        records.append({
            "authentik_user_pk": identity[0],
            "project_pk": identity[1],
            "change": change,
            "base_status": before["status"] if before else "",
            "candidate_status": after["status"] if after else "",
            "base_score": before["score"] if before else None,
            "candidate_score": after["score"] if after else None,
            "score_change": (after["score"] - before["score"] if before and after and before["score"] is not None and after["score"] is not None else None),
            "base_rank": before["rank"] if before else None,
            "candidate_rank": after["rank"] if after else None,
            "rank_change": (after["rank"] - before["rank"] if before and after and before["rank"] is not None and after["rank"] is not None else None),
            "base_ranked_in_group": before["ranked_in_group"] if before else None,
            "candidate_ranked_in_group": after["ranked_in_group"] if after else None,
        })
    return {"base": base, "candidate": candidate, "records": records}


def _csv_safe(value: Any) -> Any:
    if value is None:
        return "Unavailable"
    if isinstance(value, str) and value.startswith(("=", "+", "-", "@", "\t", "\r")):
        return "'" + value
    return value


def _md(value: Any) -> str:
    if value is None:
        return "Unavailable"
    text = str(value).replace("\\", "\\\\").replace("|", "\\|").replace("\n", " ").replace("\r", " ")
    return text.replace("`", "\\`")


_COMPARE_FIELDS = (
    "authentik_user_pk", "project_pk", "change", "base_status", "candidate_status",
    "base_score", "candidate_score", "score_change", "base_rank", "candidate_rank",
    "rank_change", "base_ranked_in_group", "candidate_ranked_in_group",
)
_SAFE_PREFIX = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,80}$")


def write_compare_files(result: dict, output_dir: Path, prefix: str | None = None) -> tuple[Path, Path]:
    base_id = result["base"]["ranking_run_id"]
    candidate_id = result["candidate"]["ranking_run_id"]
    name = prefix or f"ranking-compare-{base_id[:8]}-{candidate_id[:8]}"
    if not _SAFE_PREFIX.fullmatch(name):
        raise AdminError("Output prefix must be a simple filename prefix with letters, digits, dots, underscores or hyphens.")
    if not output_dir.is_dir():
        raise AdminError(f"Output directory does not exist: {output_dir}")
    csv_path = output_dir / f"{name}.csv"
    markdown_path = output_dir / f"{name}.md"
    if csv_path.exists() or markdown_path.exists():
        raise AdminError(f"Compare output already exists; choose another --prefix: {csv_path.name}")

    md_lines = [
        f"# Ranking comparison: `{base_id}` → `{candidate_id}`", "",
        f"Semester: {result['base']['season_type']} {result['base']['season_year']}",
        f"Base rubric: `{result['base']['rubric_version']}`; candidate rubric: `{result['candidate']['rubric_version']}`",
        f"Base as of: `{result['base']['as_of'].isoformat()}`; candidate as of: `{result['candidate']['as_of'].isoformat()}`", "",
        "Scores and ranks are unavailable when stored as NULL; no missing value is treated as zero.", "",
        "| User PK | Project PK | Change | Base status | Candidate status | Base score | Candidate score | Score change (candidate − base) | Base rank | Candidate rank | Rank change (candidate − base) |",
        "|---|---|---|---|---|---:|---:|---:|---:|---:|---:|",
    ]
    for row in result["records"]:
        values = [row[field] for field in _COMPARE_FIELDS[:11]]
        # Rank comparison uses the rank fields included above; render without making nulls numeric.
        md_lines.append("| " + " | ".join(_md(value) for value in values) + " |")
    csv_tmp = md_tmp = None
    csv_created = markdown_created = False
    try:
        with tempfile.NamedTemporaryFile("w", encoding="utf-8", newline="", dir=output_dir, delete=False) as file:
            csv_tmp = Path(file.name)
            writer = csv.DictWriter(file, fieldnames=_COMPARE_FIELDS, extrasaction="raise")
            writer.writeheader()
            for row in result["records"]:
                writer.writerow({field: _csv_safe(row.get(field)) for field in _COMPARE_FIELDS})
        with tempfile.NamedTemporaryFile("w", encoding="utf-8", newline="", dir=output_dir, delete=False) as file:
            md_tmp = Path(file.name)
            file.write("\n".join(md_lines) + "\n")
        # Link is atomic and refuses to replace an existing user file.
        os.link(csv_tmp, csv_path)
        csv_created = True
        os.link(md_tmp, markdown_path)
        markdown_created = True
        return csv_path, markdown_path
    except Exception:
        if csv_created:
            csv_path.unlink(missing_ok=True)
        if markdown_created:
            markdown_path.unlink(missing_ok=True)
        raise
    finally:
        if csv_tmp is not None:
            csv_tmp.unlink(missing_ok=True)
        if md_tmp is not None:
            md_tmp.unlink(missing_ok=True)


def add_calibration_note(
    connection: psycopg.Connection, *, ranking_run_id: str, user_pk: str, project_pk: str,
    reviewer_pk: str, agrees: bool, comment: str, suggested_change: dict | None = None,
) -> str:
    from uuid import UUID
    try:
        run_id = str(UUID(ranking_run_id))
    except (ValueError, TypeError, AttributeError) as error:
        raise AdminError("--ranking-run-id must be a ranking run UUID.") from error
    if not user_pk.strip() or not project_pk.strip() or not reviewer_pk.strip():
        raise AdminError("Member, project and reviewer identifiers must be non-empty.")
    if len(user_pk) > 180 or len(project_pk) > 180 or len(reviewer_pk) > 180:
        raise AdminError("Member, project and reviewer identifiers may not exceed 180 characters.")
    if not isinstance(agrees, bool):
        raise AdminError("--agrees must be true or false.")
    note = comment.strip()
    if not note or len(note) > 4000:
        raise AdminError("--comment must contain 1–4000 characters.")
    if suggested_change is not None and not isinstance(suggested_change, dict):
        raise AdminError("--suggested-change must be a JSON object.")
    if suggested_change is not None and len(json.dumps(suggested_change, ensure_ascii=False)) > 10000:
        raise AdminError("--suggested-change may not exceed 10,000 JSON characters.")
    exists = connection.execute(
        """SELECT 1 FROM horizon_ranking.ranking_runs r
           JOIN horizon_ranking.ranked_members m USING(ranking_run_id)
           JOIN horizon_ranking.member_scores s USING(ranking_run_id,authentik_user_pk,project_pk)
           WHERE r.ranking_run_id=%s AND r.status='published'
             AND m.authentik_user_pk=%s AND m.project_pk=%s""",
        (run_id, user_pk, project_pk),
    ).fetchone()
    if exists is None:
        raise AdminError("Calibration note requires an existing member/project in a published ranking run.")
    row = connection.execute(
        """INSERT INTO horizon_ranking.calibration_notes
             (ranking_run_id,authentik_user_pk,project_pk,reviewer_pk,agrees,comment,suggested_change)
           VALUES (%s,%s,%s,%s,%s,%s,%s) RETURNING note_id::text""",
        (run_id, user_pk, project_pk, reviewer_pk, agrees, note,
         Jsonb(suggested_change) if suggested_change is not None else None),
    ).fetchone()
    return row[0]


def _database_connection():
    settings = get_pipeline_settings()
    return psycopg.connect(settings.require_database_url(), connect_timeout=10, application_name="horizon-ranking-admin")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Finalize published Horizon rankings, compare stored runs, and add private calibration notes.")
    subparsers = parser.add_subparsers(dest="command", required=True)
    finalize = subparsers.add_parser("finalize", help="Set the semester's final pointer to an actually published run.")
    finalize.add_argument("--ranking-run-id", required=True)
    finalize.add_argument("--by", required=True, help="Authentik user PK recorded as the finalizer.")
    finalize.add_argument("--replace", action="store_true", help="Atomically make this run final and retain the prior run's data/provenance.")
    compare = subparsers.add_parser("compare", help="Compare stored scores and ranks for two runs in one semester.")
    compare.add_argument("--base", required=True)
    compare.add_argument("--candidate", required=True)
    compare.add_argument("--output-dir", type=Path, default=Path.cwd(), help="Existing directory; defaults to the current directory.")
    compare.add_argument("--prefix", help="Output filename prefix; defaults to ranking-compare-<base8>-<candidate8>.")
    note = subparsers.add_parser("add-note", help="Add a private calibration note to a published run member.")
    note.add_argument("--ranking-run-id", required=True)
    note.add_argument("--user-pk", required=True)
    note.add_argument("--project-pk", required=True)
    note.add_argument("--reviewer-pk", required=True, help="Canonical Authentik user PK to record as reviewer.")
    note.add_argument("--agrees", choices=("true", "false"), required=True)
    note.add_argument("--comment", required=True)
    note.add_argument("--suggested-change", help="Optional JSON object, stored privately.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        with _database_connection() as connection:
            if args.command == "finalize":
                result = finalize_ranking(connection, args.ranking_run_id, args.by, replace=args.replace)
                print(json.dumps({"ranking_run_id": result.ranking_run_id, "season": f"{result.season_type} {result.season_year}",
                                  "finalized_at": result.finalized_at.isoformat(), "finalized_by": result.finalized_by,
                                  "idempotent": result.idempotent}, sort_keys=True))
            elif args.command == "compare":
                result = compare_runs(connection, args.base, args.candidate)
                csv_path, markdown_path = write_compare_files(result, args.output_dir, args.prefix)
                print(json.dumps({"rows": len(result["records"]), "csv": str(csv_path.resolve()), "markdown": str(markdown_path.resolve())}, sort_keys=True))
            else:
                suggested = json.loads(args.suggested_change) if args.suggested_change else None
                note_id = add_calibration_note(connection, ranking_run_id=args.ranking_run_id,
                    user_pk=args.user_pk, project_pk=args.project_pk, reviewer_pk=args.reviewer_pk,
                    agrees=args.agrees == "true", comment=args.comment, suggested_change=suggested)
                print(json.dumps({"note_id": note_id}, sort_keys=True))
        return 0
    except (AdminError, PipelineConfigError, psycopg.Error, json.JSONDecodeError, OSError) as error:
        print(f"ranking admin error: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
