"""Deterministic T5.7 project ownership and contributor metrics."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from math import isfinite
from typing import Any

from .metrics_flow import NEW_YORK, _aware

OWNERSHIP_METRIC_KEYS = (
    "bus_factor_50",
    "top_owner_share",
    "ownership_hhi",
    "active_contributors",
    "team_size_engineering",
    "unresolved_identity_share",
    "former_member_line_share",
    "active_engineers",
)
SOURCE_METRIC_KEYS = frozenset(OWNERSHIP_METRIC_KEYS) - {"team_size_engineering"}
COUNT_KEYS = frozenset({"bus_factor_50", "active_contributors", "team_size_engineering", "active_engineers"})
SHARE_KEYS = frozenset({"top_owner_share", "ownership_hhi", "unresolved_identity_share", "former_member_line_share"})


@dataclass(frozen=True)
class OwnershipMetric:
    project_pk: str
    week_start: date
    metric_key: str
    value: float | None
    missing_reason: str | None
    evidence: dict[str, Any]


def _week_start(as_of: datetime) -> date:
    local = _aware(as_of, "as_of").astimezone(NEW_YORK)
    return local.date() - timedelta(days=local.weekday())


def _project_rows(
    *, project: dict[str, Any], repositories: list[dict[str, Any]], members: list[dict[str, Any]],
    summaries: list[dict[str, Any]], activities: list[dict[str, Any]], source_runs: dict[str, str],
    complete_pins: dict[str, dict[str, Any]], as_of: datetime,
) -> list[OwnershipMetric]:
    project_pk = str(project["project_pk"])
    as_of_utc = _aware(as_of, "as_of")
    project_repos = [r for r in repositories if str(r["project_pk"]) == project_pk]
    repo_pairs: set[tuple[str, str]] = set()
    pinned: dict[str, str] = {}
    missing: list[str] = []
    for repo in project_repos:
        org, name = str(repo["organization"]), str(repo["repository"])
        pair = (org, name)
        if pair in repo_pairs:
            raise ValueError(f"duplicate project repository identity: {org}/{name}")
        repo_pairs.add(pair)
        slug = f"{org}/{name}"
        run_id = source_runs.get(slug)
        if run_id is None:
            missing.append(slug)
            continue
        proof = complete_pins.get(run_id)
        if (proof is None or proof.get("organization") != org or proof.get("repository") != name
                or proof.get("status") != "complete"):
            raise ValueError(f"invalid pinned source run for {slug}")
        completed_at = _aware(proof.get("completed_at"), "source completed_at")
        if completed_at is None or completed_at > as_of_utc:
            raise ValueError(f"pinned source run for {slug} completed after as_of")
        pinned[slug] = run_id

    roster: set[str] = set()
    engineers: set[str] = set()
    for member in members:
        if str(member["project_pk"]) != project_pk:
            continue
        pk = member.get("authentik_user_pk")
        if pk is None:
            raise ValueError(f"project {project_pk} has a roster member without a canonical PK")
        pk = str(pk)
        if pk in roster:
            raise ValueError(f"duplicate roster identity for project {project_pk}")
        roster.add(pk)
        roles = member.get("roles") or []
        if not isinstance(roles, (list, tuple, set)):
            raise ValueError(f"project {project_pk} member roles must be an array")
        if {str(role).casefold() for role in roles} & {"engineer", "tech_lead"}:
            engineers.add(pk)

    team_size = len(engineers)
    week = _week_start(as_of_utc)
    evidence_common = {
        "as_of": as_of_utc.isoformat(),
        "week_start": week.isoformat(),
        "source_runs": pinned,
        "source_repositories": sorted(pinned),
        "missing_source_repositories": sorted(missing),
        "source_snapshot_policy": (
            "T2.5 summaries are pinned to ProjectRun.source_runs. T2.6 member activity and the "
            "current roster are latest-state inputs; repository eligibility and UTC event-time "
            "cutoff are enforced, but historical table content is not reconstructed."
        ),
        "team_size_engineering": team_size,
    }

    def make(key: str, value: float | None, reason: str | None, detail: dict[str, Any] | None = None):
        evidence = {**evidence_common, **(detail or {})}
        if value is not None and (not isfinite(value) or value < 0):
            raise ValueError(f"invalid computed value for {key}")
        if key in SHARE_KEYS and value is not None and value > 1:
            raise ValueError(f"share outside [0,1] for {key}")
        return OwnershipMetric(project_pk, week, key, value, reason, evidence)

    if missing:
        source_rows = [make(key, None, "source_unavailable") for key in SOURCE_METRIC_KEYS]
        return sorted([*source_rows, make("team_size_engineering", float(team_size), None)],
                      key=lambda row: OWNERSHIP_METRIC_KEYS.index(row.metric_key))

    pinned_pairs = {(slug.split("/", 1)[0], slug.split("/", 1)[1], run_id)
                    for slug, run_id in pinned.items()}
    lines: dict[str, int] = {}
    unresolved = 0
    eligible_summary_rows = 0
    for row in summaries:
        identity = (str(row["organization"]), str(row["repository"]), str(row["run_id"]))
        if identity not in pinned_pairs:
            continue
        if row.get("eligible") is not True:
            continue
        eligible_summary_rows += 1
        count = row.get("line_count")
        if isinstance(count, bool) or not isinstance(count, int) or count <= 0:
            raise ValueError("eligible blame summary line_count must be a positive integer")
        pk = row.get("authentik_user_pk")
        if pk is None:
            unresolved += count
        else:
            key = str(pk)
            lines[key] = lines.get(key, 0) + count
    total_resolved = sum(lines.values())
    total = total_resolved + unresolved
    former = sum(count for pk, count in lines.items() if pk not in roster)

    active: set[str] = set()
    lower = as_of_utc - timedelta(days=14)
    for row in activities:
        if (str(row["organization"]), str(row["repository"])) not in repo_pairs:
            continue
        pk = row.get("authentik_user_pk")
        if pk is None:
            continue
        event_at = _aware(row.get("activity_at"), "activity_at")
        if event_at is None or not lower < event_at <= as_of_utc:
            continue
        source = row.get("source")
        delta = row.get("eligible_lines_changed")
        if source == "pr_branch" or (source == "default_branch" and isinstance(delta, int)
                                      and not isinstance(delta, bool) and delta > 0):
            member_pk = str(pk)
            if member_pk in roster:
                active.add(member_pk)
    active_engineers = len(active & engineers)

    detail = {
        "eligible_summary_rows": eligible_summary_rows,
        "resolved_people": len(lines),
        "eligible_resolved_lines": total_resolved,
        "eligible_unresolved_lines": unresolved,
        "eligible_total_lines": total,
        "activity_window_start_exclusive": lower.isoformat(),
        "activity_window_end_inclusive": as_of_utc.isoformat(),
        "active_roster_members": len(active),
        "active_engineering_members": active_engineers,
        "current_roster_size": len(roster),
    }
    if total == 0:
        bus, bus_reason = None, "no_eligible_lines"
        top, top_reason = None, "no_eligible_lines"
        unresolved_share, unresolved_reason = None, "no_eligible_lines"
        former_share, former_reason = None, "no_eligible_lines"
    else:
        ranked = sorted(lines.values(), reverse=True)
        cumulative = 0
        bus = None
        for index, count in enumerate(ranked, start=1):
            cumulative += count
            if 2 * cumulative > total:
                bus = float(index)
                break
        bus_reason = None if bus is not None else "too_many_unresolved"
        top = max(lines.values(), default=0) / total
        top_reason = None
        unresolved_share = unresolved / total
        unresolved_reason = None
        former_share = former / total
        former_reason = None
    if total_resolved == 0:
        hhi, hhi_reason = None, "no_resolved_lines"
    else:
        hhi = sum((count / total_resolved) ** 2 for count in lines.values())
        hhi_reason = None

    values = {
        "bus_factor_50": (bus, bus_reason),
        "top_owner_share": (top, top_reason),
        "ownership_hhi": (hhi, hhi_reason),
        "active_contributors": (float(len(active)), None),
        "team_size_engineering": (float(team_size), None),
        "unresolved_identity_share": (unresolved_share, unresolved_reason),
        "former_member_line_share": (former_share, former_reason),
        "active_engineers": (float(active_engineers), None),
    }
    if total == 0:
        detail["bus_factor_resolution"] = "no_eligible_lines"
    elif bus is None:
        detail["bus_factor_resolution"] = "resolved_lines_do_not_exceed_half_of_all_lines"
    else:
        detail["bus_factor_resolution"] = "strictly_over_half_threshold"
    return [make(key, *values[key], detail) for key in OWNERSHIP_METRIC_KEYS]


def compute_project_ownership_metrics(
    *, projects: list[dict[str, Any]], repositories: list[dict[str, Any]],
    members: list[dict[str, Any]], summaries: list[dict[str, Any]], activities: list[dict[str, Any]],
    source_runs: dict[str, str], complete_pins: dict[str, dict[str, Any]], as_of: datetime,
) -> list[OwnershipMetric]:
    """Return exactly eight rows per project, for its current New York Monday week."""
    as_of_utc = _aware(as_of, "as_of")
    for slug, run_id in source_runs.items():
        if not isinstance(slug, str) or slug.count("/") != 1:
            raise ValueError(f"invalid repository identity in ProjectRun pins: {slug}")
        proof = complete_pins.get(run_id)
        if (proof is None or proof.get("status") != "complete"
                or slug != f"{proof.get('organization')}/{proof.get('repository')}"):
            raise ValueError(f"invalid pinned source run for {slug}")
        completed_at = _aware(proof.get("completed_at"), "source completed_at")
        if completed_at is None or completed_at > as_of_utc:
            raise ValueError(f"pinned source run for {slug} completed after as_of")
    rows: list[OwnershipMetric] = []
    seen: set[str] = set()
    for project in projects:
        pk = str(project["project_pk"])
        if pk in seen:
            raise ValueError(f"duplicate project {pk}")
        seen.add(pk)
        rows.extend(_project_rows(project=project, repositories=repositories, members=members,
                                  summaries=summaries, activities=activities,
                                  source_runs=source_runs, complete_pins=complete_pins,
                                  as_of=as_of_utc))
    return rows
