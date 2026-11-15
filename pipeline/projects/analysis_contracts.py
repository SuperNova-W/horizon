"""Private, canonical snapshot contracts shared by project analysis stages.

T5.9 owns these contracts first.  T5.8 must produce a ``ProjectRiskSnapshot``
from its real persisted risk stage; this module never calculates risk or
publishes health.  Hashes cover canonical JSON, not Python reprs or unordered
database cursor results.
"""
from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any, Mapping
from uuid import UUID


CONTRACT_VERSION = "sow-findings-v1"


def _json_value(value: Any) -> Any:
    """Return JSON primitives with stable UTC/date/number representations."""
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("canonical snapshots cannot contain non-finite numbers")
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("canonical snapshots cannot contain non-finite numbers")
        return format(value, "f")
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("canonical timestamps must include a UTC offset")
        return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, Mapping):
        if any(not isinstance(key, str) for key in value):
            raise ValueError("canonical JSON object keys must be strings")
        return {key: _json_value(value[key]) for key in sorted(value)}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    raise ValueError(f"unsupported value in canonical snapshot: {type(value).__name__}")


def canonical_json(value: Any) -> str:
    """Serialize with sorted object keys, preserved array order, and explicit NULLs."""
    return json.dumps(_json_value(value), sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, allow_nan=False)


def canonical_sha256(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def _scope(*, run_id: Any, season_type: Any, season_year: Any, as_of: Any,
           source_runs: Any, input_sha256: Any, project_pks: Any) -> tuple:
    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("snapshot run_id is required")
    if season_type not in {"FALL", "SPRING"} or type(season_year) is not int or not 2000 <= season_year <= 2200:
        raise ValueError("snapshot season is invalid")
    if not isinstance(as_of, datetime) or as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("snapshot as_of must be timezone-aware")
    if not isinstance(source_runs, Mapping) or any(
        not isinstance(key, str) or not key or not isinstance(value, str) or not value
        for key, value in source_runs.items()
    ):
        raise ValueError("snapshot source_runs must be a string-to-string map")
    if not isinstance(input_sha256, str) or len(input_sha256) != 64 or any(
        ch not in "0123456789abcdef" for ch in input_sha256
    ):
        raise ValueError("snapshot input_sha256 must be lowercase SHA-256")
    if not isinstance(project_pks, (list, tuple)) or any(
        not isinstance(pk, str) or not pk for pk in project_pks
    ):
        raise ValueError("snapshot project_pks must be non-empty strings")
    projects = tuple(sorted(project_pks))
    if len(projects) != len(set(projects)):
        raise ValueError("snapshot project_pks must be unique")
    return (run_id, season_type, season_year, as_of.astimezone(timezone.utc),
            tuple(sorted(source_runs.items())), input_sha256, projects)


@dataclass(frozen=True)
class ProjectRiskSnapshot:
    """Proves one real T5.8 risk result and its exact persisted SQL rows."""

    run_id: str
    season_type: str
    season_year: int
    as_of: datetime
    source_runs: dict[str, str]
    input_sha256: str
    project_pks: tuple[str, ...]
    risk_rows_sha256: str

    def __post_init__(self) -> None:
        values = _scope(run_id=self.run_id, season_type=self.season_type,
                        season_year=self.season_year, as_of=self.as_of,
                        source_runs=self.source_runs, input_sha256=self.input_sha256,
                        project_pks=self.project_pks)
        if not isinstance(self.risk_rows_sha256, str) or len(self.risk_rows_sha256) != 64 or any(
            ch not in "0123456789abcdef" for ch in self.risk_rows_sha256
        ):
            raise ValueError("risk_rows_sha256 must be lowercase SHA-256")
        object.__setattr__(self, "as_of", values[3])
        object.__setattr__(self, "source_runs", dict(values[4]))
        object.__setattr__(self, "project_pks", values[6])

    @classmethod
    def from_mapping(cls, value: Any) -> "ProjectRiskSnapshot":
        if isinstance(value, cls):
            return value
        if not isinstance(value, Mapping) or set(value) != {
            "run_id", "season_type", "season_year", "as_of", "source_runs",
            "input_sha256", "project_pks", "risk_rows_sha256",
        }:
            raise ValueError("risk snapshot does not match the exact T5.8 boundary")
        as_of = value["as_of"]
        if isinstance(as_of, str):
            as_of = datetime.fromisoformat(as_of.replace("Z", "+00:00"))
        return cls(value["run_id"], value["season_type"], value["season_year"], as_of,
                   dict(value["source_runs"]), value["input_sha256"],
                   tuple(value["project_pks"]), value["risk_rows_sha256"])


@dataclass(frozen=True)
class SowFindingsSnapshot:
    """Immutable result metadata for actual findings execution, including zero rows."""

    run_id: str
    season_type: str
    season_year: int
    as_of: datetime
    source_runs: dict[str, str]
    input_sha256: str
    findings_rows_sha256: str
    project_counts: dict[str, int]
    project_states: dict[str, str]

    def __post_init__(self) -> None:
        values = _scope(run_id=self.run_id, season_type=self.season_type,
                        season_year=self.season_year, as_of=self.as_of,
                        source_runs=self.source_runs, input_sha256=self.input_sha256,
                        project_pks=tuple(self.project_counts))
        if not isinstance(self.findings_rows_sha256, str) or len(self.findings_rows_sha256) != 64 or any(
            ch not in "0123456789abcdef" for ch in self.findings_rows_sha256
        ):
            raise ValueError("findings_rows_sha256 must be lowercase SHA-256")
        projects = set(values[6])
        if set(self.project_states) != projects or any(
            type(count) is not int or count < 0 for count in self.project_counts.values()
        ):
            raise ValueError("findings snapshot project counts/states do not reconcile")
        if any(state not in {"complete", "no_sow"} for state in self.project_states.values()):
            raise ValueError("findings snapshot has an unsupported project state")
        if any(state == "no_sow" and self.project_counts[pk] != 0
               for pk, state in self.project_states.items()):
            raise ValueError("no_sow project snapshots cannot contain findings")
        object.__setattr__(self, "as_of", values[3])
        object.__setattr__(self, "source_runs", dict(values[4]))
        object.__setattr__(self, "project_counts", dict(sorted(self.project_counts.items())))
        object.__setattr__(self, "project_states", dict(sorted(self.project_states.items())))


def risk_rows_digest(rows: list[dict[str, Any]]) -> str:
    """Digest sorted T5.8 rows (run ID may be included or omitted by producer)."""
    canonical = []
    for row in rows:
        canonical.append({
            "project_pk": row["project_pk"],
            "flag_key": row["flag_key"],
            "severity": row["severity"],
            "message": row["message"],
            "evidence": row["evidence"],
        })
    canonical.sort(key=lambda row: (row["project_pk"], row["flag_key"]))
    return canonical_sha256(canonical)


def findings_rows_digest(rows: list[dict[str, Any]]) -> str:
    """Digest committed private finding SQL rows, including UUID/review fields."""
    canonical = []
    for row in rows:
        canonical.append({
            "finding_id": row["finding_id"],
            "run_id": row["run_id"],
            "project_pk": row["project_pk"],
            "finding_type": row["finding_type"],
            "severity": row["severity"],
            "summary": row["summary"],
            "task_ids": list(row["task_ids"] or []),
            "pr_refs": row["pr_refs"],
            "model": row["model"],
            "prompt_version": row["prompt_version"],
            "review_status": row["review_status"],
            "reviewed_by": row["reviewed_by"],
            "reviewed_at": row["reviewed_at"],
        })
    canonical.sort(key=lambda row: (row["project_pk"], row["finding_id"]))
    return canonical_sha256(canonical)
