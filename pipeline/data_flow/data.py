"""What the data flow page shows: the pipeline map from the asset graph, and recorded runs from Dagster."""

from __future__ import annotations

import re
import time
from collections import Counter

from dagster import DagsterEventType, DagsterInstance, RunsFilter

from .stages import HANDOFFS, OUTPUTS, PHASES, SOURCES, STAGES, STEPS

JOBS = ("weekly_sources", "blame_ownership", "weekly_projects", "weekly_ranking")
# A run that is still "started" after this long was stopped from outside and never got to say so.
STALE_SECONDS = 3 * 3600
# Automation starts the next run within this time, so a pause this short is still the same work.
BETWEEN_RUNS_SECONDS = 90
EVENTS = {DagsterEventType.STEP_START, DagsterEventType.STEP_SUCCESS, DagsterEventType.STEP_FAILURE,
          DagsterEventType.ASSET_MATERIALIZATION, DagsterEventType.ASSET_CHECK_EVALUATION}


def build_graph(definitions) -> dict:
    """Stages, steps and every link between them, read from the real asset graph."""
    repository = definitions.get_repository_def()
    checks: dict[str, list[dict]] = {}
    for key, definition in repository.asset_checks_defs_by_key.items():
        checks.setdefault(key.asset_key.path[-1], []).append(
            {"name": key.name, "description": re.sub(r"^T[\d.]+: ", "", definition.get_spec_for_check_key(key).description or "")})
    steps, stage_of = {}, {}
    for key, definition in repository.assets_defs_by_key.items():
        spec = definition.get_asset_spec(key)
        name = key.path[-1]
        title, purpose = STEPS[name]
        stage_of[name] = spec.group_name
        steps[name] = {"title": title, "purpose": purpose, "stage": spec.group_name, "path": list(key.path),
                       "kinds": sorted(spec.kinds - {"python"}), "reads": sorted({d.asset_key.path[-1] for d in spec.deps}),
                       "checks": sorted(checks.get(name, []), key=lambda check: check["name"])}
    links = {(stage_of[source], step["stage"]) for step in steps.values() for source in step["reads"]}
    links = {link for link in links if link[0] != link[1]} | set(HANDOFFS)
    stages = [{"id": stage, "phase": phase, "title": title, "purpose": purpose, "number": number,
               "steps": _in_order([name for name in steps if stage_of[name] == stage], steps),
               "wires": sorted(essential_links({(source, name) for name in steps for source in steps[name]["reads"]
                                                if stage_of[name] == stage == stage_of[source]})),
               "headline": {"step": step, "number": key, "label": label} if step else None}
              for number, (stage, (phase, title, purpose, step, key, label)) in enumerate(STAGES.items())]
    return {"phases": [{"id": phase, "title": title, "repeat": repeat} for phase, (title, repeat) in PHASES.items()],
            "stages": stages, "steps": steps, "links": sorted(links), "shown": sorted(essential_links(links)),
            "sources": [_end(row, stage_of) for row in SOURCES], "outputs": [_end(row, stage_of) for row in OUTPUTS]}


def _end(row, stage_of) -> dict:
    name, purpose, steps = row
    return {"name": name, "purpose": purpose, "steps": steps, "stages": sorted({stage_of[step] for step in steps})}


def _in_order(names, steps) -> list[str]:
    """Each step after the steps it reads from."""
    ordered: list[str] = []
    while len(ordered) < len(names):
        ready = sorted(name for name in names if name not in ordered
                       and not [r for r in steps[name]["reads"] if r in names and r not in ordered])
        if not ready:
            raise ValueError("The pipeline steps form a loop.")
        ordered += ready
    return ordered


def essential_links(links) -> set[tuple[str, str]]:
    """Drop a link when a longer way round already shows it, so the map stays readable."""
    after: dict[str, set[str]] = {}
    for source, target in links:
        after.setdefault(source, set()).add(target)

    def reaches(start, goal):
        seen, todo = set(), [start]
        while todo:
            for following in after.get(todo.pop(), ()):
                if following == goal:
                    return True
                if following not in seen:
                    seen.add(following)
                    todo.append(following)
        return False

    return {(source, target) for source, target in links
            if not any(reaches(other, target) for other in after[source] if other != target)}


class RunHistory:
    """Recorded runs, grouped the way automation starts them: one pool and the signals made from it."""

    def __init__(self, instance: DagsterInstance, step_names: dict[str, str] | None = None, now=time.time):
        self._instance = instance
        self._step_names = step_names or {}
        self._now = now
        self._finished: dict[str, dict] = {}

    def _groups(self, limit: int = 2000) -> dict[str, list]:
        groups: dict[str, dict] = {}
        for record in self._instance.get_run_records(limit=limit):
            run = record.dagster_run
            if run.job_name in JOBS:
                # Newest first, so a run that was tried again counts once, with its latest result.
                part = (run.job_name, run.tags.get("horizon/repository"))
                groups.setdefault(run.tags.get("horizon/source_run_id", run.run_id), {}).setdefault(part, record)
        return {key: list(parts.values()) for key, parts in groups.items()}

    def list(self, limit: int = 30) -> list[dict]:
        cycles = [self._summary(key, records) for key, records in self._groups().items()]
        return sorted(cycles, key=lambda cycle: cycle["started"] or 0, reverse=True)[:limit]

    def get(self, cycle_id: str) -> dict | None:
        records = self._groups().get(cycle_id)
        if not records:
            return None
        steps: dict[str, dict] = {}
        repositories = []
        for record in sorted(records, key=lambda record: record.start_time or 0):
            run = record.dagster_run
            detail = self._run_steps(record)
            repository = run.tags.get("horizon/repository")
            for name, seen in detail.items():
                _add(steps.setdefault(name, _empty()), seen, repository, run.run_id)
            if repository:
                failed = next((seen for seen in detail.values() if seen["error"]), None)
                repositories.append({
                    "name": repository, "run_id": run.run_id, "status": self._status(record),
                    "seconds": self._seconds(record), "error": failed["error"] if failed else None,
                    "lines": detail.get("blame_records", _empty())["numbers"].get("records"),
                    "commits": detail.get("git_commit_history", _empty())["numbers"].get("parsed_records")})
        for step in steps.values():
            step["status"] = _step_status(step)
        phases = {}
        for phase, job in zip(PHASES, JOBS):
            mine = [record for record in records if record.dagster_run.job_name == job]
            if mine:
                states = Counter(self._status(record) for record in mine)
                phases[phase] = {"runs": len(mine), "status": _worst(states), "seconds": self._span(mine),
                                 "run_ids": [record.dagster_run.run_id for record in mine][:1]}
        return {**self._summary(cycle_id, records), "phases": phases, "steps": steps,
                "repositories": sorted(repositories, key=lambda row: -(row["seconds"] or 0))}

    def _summary(self, cycle_id, records) -> dict:
        states = Counter(self._status(record) for record in records)
        status = _worst(states)
        if status == "ok" and not any(r.dagster_run.job_name == "weekly_ranking" for r in records):
            latest = max((r.end_time or 0 for r in records), default=0)
            status = "running" if self._now() - latest < BETWEEN_RUNS_SECONDS else "partial"
        started = [record.start_time for record in records if record.start_time]
        ended = [record.end_time for record in records if record.end_time]
        return {"id": cycle_id, "status": status, "started": min(started, default=None),
                "ended": None if status == "running" else max(ended, default=None),
                "seconds": self._span(records)}

    def _status(self, record) -> str:
        status = record.dagster_run.status.value
        if status == "SUCCESS":
            return "ok"
        if status in {"FAILURE", "CANCELED"}:
            return "failed"
        began = record.start_time or record.create_timestamp.timestamp()
        return "stopped" if self._now() - began > STALE_SECONDS else "running"

    def _seconds(self, record) -> float | None:
        if not record.start_time:
            return None
        if record.end_time:
            return record.end_time - record.start_time
        return self._now() - record.start_time if self._status(record) == "running" else None

    def _span(self, records) -> float:
        """Time at work. The two stages can start hours apart, and that gap is not work."""
        return sum(self._seconds(record) or 0 for record in records)

    def _run_steps(self, record) -> dict[str, dict]:
        run_id = record.dagster_run.run_id
        if run_id in self._finished:
            return self._finished[run_id]
        steps: dict[str, dict] = {}
        for entry in self._instance.all_logs(run_id, of_type=EVENTS):
            event = entry.dagster_event
            kind = event.event_type
            name = self._step_names.get(event.step_key, event.step_key)
            if kind is DagsterEventType.ASSET_MATERIALIZATION:
                materialization = event.event_specific_data.materialization
                step = steps.setdefault(materialization.asset_key.path[-1], _empty_run())
                step["numbers"].update(_numbers(materialization.metadata))
            elif kind is DagsterEventType.ASSET_CHECK_EVALUATION:
                check = event.event_specific_data
                steps.setdefault(check.asset_key.path[-1], _empty_run())["checks"].append(
                    {"name": check.check_name, "passed": bool(check.passed), "severity": check.severity.value,
                     "numbers": _numbers(check.metadata)})
            elif kind is DagsterEventType.STEP_START:
                if name in STEPS:
                    steps.setdefault(name, _empty_run()).update(state="running", began=entry.timestamp)
            elif name in STEPS:
                step = steps.setdefault(name, _empty_run())
                step["seconds"] = entry.timestamp - step["began"] if step["began"] else None
                step["state"] = "ok" if kind is DagsterEventType.STEP_SUCCESS else "failed"
                if step["state"] == "failed":
                    step["error"] = _first_cause(event.event_specific_data.error)
        if self._status(record) == "running":
            for step in steps.values():
                if step["state"] == "running":
                    step["seconds"] = max(0.0, self._now() - step["began"])
        else:
            for step in steps.values():
                if step["state"] == "running":
                    step["state"] = "stopped"
            self._finished[run_id] = steps
        return steps


def _empty_run() -> dict:
    return {"state": None, "began": None, "seconds": None, "numbers": {}, "checks": [], "error": None}


def _empty() -> dict:
    return {"runs": 0, "states": {}, "seconds": 0.0, "numbers": {}, "checks": {}, "errors": []}


def _add(total: dict, seen: dict, repository: str | None, run_id: str) -> None:
    if seen["state"]:
        total["runs"] += 1
        total["states"][seen["state"]] = total["states"].get(seen["state"], 0) + 1
    total["seconds"] += seen["seconds"] or 0
    for key, value in seen["numbers"].items():
        total["numbers"][key] = total["numbers"].get(key, 0) + value
    for check in seen["checks"]:
        row = total["checks"].setdefault(check["name"], {"passed": 0, "missed": [], "severity": check["severity"]})
        if check["passed"]:
            row["passed"] += 1
        else:
            row["missed"].append({"repository": repository, "run_id": run_id, "numbers": check["numbers"]})
            row["severity"] = check["severity"]
    if seen["error"]:
        total["errors"].append({"repository": repository, "run_id": run_id, "message": seen["error"]})


def _worst(states) -> str:
    return next((state for state in ("failed", "running", "stopped") if states.get(state)), "ok")


def _step_status(step: dict) -> str:
    status = _worst(step["states"])
    return "warning" if status == "ok" and any(row["missed"] for row in step["checks"].values()) else status


def _numbers(metadata) -> dict[str, int]:
    """Whole numbers only: they can be added up over repositories, and none of them names a person."""
    return {key: value.value for key, value in metadata.items()
            if isinstance(getattr(value, "value", None), int) and not isinstance(value.value, bool)}


def _first_cause(error) -> str:
    while error is not None and error.cause is not None:
        error = error.cause
    return "The step failed without a message." if error is None else error.message.strip()[:600]


def step_names(definitions) -> dict[str, str]:
    """Dagster's step key for each asset."""
    return {definition.node_def.name: key.path[-1]
            for key, definition in definitions.get_repository_def().assets_defs_by_key.items()}


def delete_old_runs(instance: DagsterInstance, days: int, now=time.time) -> int:
    """Keep the history from growing for ever."""
    from datetime import datetime, timezone

    before = datetime.fromtimestamp(now() - days * 86400, tz=timezone.utc)
    runs = instance.get_runs(filters=RunsFilter(created_before=before))
    for run in runs:
        instance.delete_run(run.run_id)
    return len(runs)
