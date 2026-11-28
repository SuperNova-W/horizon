"""Conservative, immutable language evidence derived from pinned ownership rows."""

from __future__ import annotations

from pathlib import PurePosixPath
from typing import Any
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

# The published file-type evidence contract (T6.9), read by the lead-matching API.
FILE_TYPE_EVIDENCE_SCHEMA_VERSION = "language-extensions-v1"
FILE_TYPE_EVIDENCE_CATEGORIES = {
    ".py", ".ts", ".tsx", ".js", ".mjs", ".cjs", ".jsx", ".java", ".sql", ".html", ".css",
    "unknown", "extensionless",
}


class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True, allow_inf_nan=False)


class FileTypeEvidence(Contract):
    schema_version: Literal["language-extensions-v1"] = Field(alias="schemaVersion")
    status: Literal["available", "unavailable"]
    missing_reason: str | None = Field(alias="missingReason")
    extension_counts: dict[str, Annotated[int, Field(ge=0, strict=True)]] = Field(alias="extensionCounts")
    total_eligible_source_lines: Annotated[int, Field(ge=0, strict=True)] | None = Field(alias="totalEligibleSourceLines")

    @field_validator("extension_counts")
    @classmethod
    def validate_extension_counts(cls, counts):
        if any(
            key not in FILE_TYPE_EVIDENCE_CATEGORIES or isinstance(value, bool)
            or not isinstance(value, int) or value < 0
            for key, value in counts.items()
        ):
            raise ValueError("Invalid file type evidence counts.")
        return counts

    @model_validator(mode="after")
    def validate_availability(self):
        total = self.total_eligible_source_lines
        if self.status == "available":
            if total is None or total < 0 or self.missing_reason is not None or sum(self.extension_counts.values()) != total:
                raise ValueError("Available file type evidence has inconsistent counts.")
        elif total is not None or not self.missing_reason:
            raise ValueError("Unavailable file type evidence must have a safe reason and null total.")
        return self


def validate_file_type_evidence(value: Any) -> dict[str, Any]:
    return FileTypeEvidence.model_validate(value).model_dump(mode="json", by_alias=True)


FILE_TYPE_RULES_VERSION = FILE_TYPE_EVIDENCE_SCHEMA_VERSION
LEGACY_UNAVAILABLE = {
    "schemaVersion": FILE_TYPE_RULES_VERSION,
    "status": "unavailable",
    "missingReason": "legacy_snapshot",
    "extensionCounts": {},
    "totalEligibleSourceLines": None,
}

EXTENSIONS = {
    ".py": "python", ".ts": "typescript", ".tsx": "typescript",
    ".js": "javascript", ".mjs": "javascript", ".cjs": "javascript", ".jsx": "javascript",
    ".java": "java", ".sql": "sql", ".html": "html", ".css": "css",
}


def _extension(path: str) -> str:
    ext = PurePosixPath(path).suffix.casefold()
    return ext if ext in EXTENSIONS else ("extensionless" if not ext else "unknown")


def collect_members_file_type_evidence(connection, run, members) -> list[dict[str, Any]]:
    """Batch-reconcile the pinned producers and ownership rows before snapshot completion."""
    pins = run.source_runs
    unavailable = {**LEGACY_UNAVAILABLE, "missingReason": "source_pins_missing"}
    if not pins:
        return [dict(unavailable) for _ in members]
    project_pks = sorted({member.project_pk for member in members})
    repo_rows = connection.execute(
        """SELECT project_pk,organization,repository FROM horizon_gt_features.project_repositories
           WHERE project_pk=ANY(%s) ORDER BY project_pk,organization,repository""", (project_pks,)
    ).fetchall() if project_pks else []
    repos_by_project: dict[str, list[tuple[str, str]]] = {}
    for project, org, repo in repo_rows:
        repos_by_project.setdefault(project, []).append((org, repo))
    if not repo_rows:
        return [dict(unavailable, missingReason="project_repository_mapping_missing") for _ in members]
    pinned = sorted({(org, repo, pins[f"{org}/{repo}"]) for _project, org, repo in repo_rows if f"{org}/{repo}" in pins})
    if not pinned:
        return [dict(unavailable, missingReason="source_pin_missing") for _ in members]
    run_ids = sorted({item[2] for item in pinned})
    producer_rows = connection.execute(
        """SELECT run_id,organization,repository,status,completed_at,
                  persisted_counts->'eligible_file_ownership'
           FROM horizon_gt_features.pipeline_runs WHERE run_id=ANY(%s)""", (run_ids,)
    ).fetchall()
    producers = {(row[0], row[1], row[2]): row for row in producer_rows}
    actual_rows = connection.execute(
        """SELECT run_id,organization,repository,count(*) FROM horizon_gt_features.eligible_file_ownership
           WHERE run_id=ANY(%s) GROUP BY run_id,organization,repository""", (run_ids,)
    ).fetchall()
    actual_counts = {(row[0], row[1], row[2]): row[3] for row in actual_rows}
    valid: set[tuple[str, str, str]] = set()
    invalid_reason: dict[tuple[str, str, str], str] = {}
    for org, repo, source_run in pinned:
        pin = (source_run, org, repo)
        producer = producers.get(pin)
        if producer is None or producer[3] != "complete" or producer[4] is None:
            invalid_reason[pin] = "source_unavailable"
            continue
        expected = producer[5]
        if isinstance(expected, bool) or not isinstance(expected, int) or expected < 0:
            invalid_reason[pin] = "source_count_unavailable"
        elif actual_counts.get(pin, 0) != expected:
            invalid_reason[pin] = "source_count_mismatch"
        else:
            valid.add(pin)
    users = sorted({member.authentik_user_pk for member in members})
    owned_rows = connection.execute(
        """SELECT run_id,organization,repository,authentik_user_pk,file_path,eligible_source_lines
           FROM horizon_gt_features.eligible_file_ownership WHERE run_id=ANY(%s)
             AND authentik_user_pk=ANY(%s) AND identity_resolution='directory_email'""",
        (run_ids, users),
    ).fetchall() if users else []
    ownership: dict[tuple[str, str, str, str], list[tuple[str, int]]] = {}
    for source_run, org, repo, user, path, lines in owned_rows:
        ownership.setdefault((source_run, org, repo, user), []).append((path, lines))
    results = []
    for member in members:
        if not repos_by_project.get(member.project_pk):
            results.append(dict(unavailable, missingReason="project_repository_mapping_missing"))
            continue
        member_pins = []
        missing_pin = False
        for org, repo in repos_by_project.get(member.project_pk, []):
            source_run = pins.get(f"{org}/{repo}")
            if not source_run:
                missing_pin = True
                break
            member_pins.append((source_run, org, repo))
        if missing_pin:
            results.append(dict(unavailable, missingReason="source_pin_missing"))
            continue
        bad_pin = next((pin for pin in member_pins if pin not in valid), None)
        if bad_pin:
            results.append(dict(unavailable, missingReason=invalid_reason.get(bad_pin, "source_unavailable")))
            continue
        counts: dict[str, int] = {}
        total = 0
        for source_run, org, repo in member_pins:
            for path, lines in ownership.get((source_run, org, repo, member.authentik_user_pk), []):
                extension = _extension(path)
                counts[extension] = counts.get(extension, 0) + lines
                total += lines
        results.append({"schemaVersion": FILE_TYPE_RULES_VERSION, "status": "available", "missingReason": None,
                        "extensionCounts": counts, "totalEligibleSourceLines": total})
    return results


