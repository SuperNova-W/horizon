"""Per-project switches: leaving a project out, and projects without a progress list."""
from datetime import date, datetime, timezone
from types import SimpleNamespace

import pytest

from pipeline import project_settings
from pipeline.assets.project_sources import ProjectSourcesConfig, peopleportal_projects, project_repositories
from pipeline.health_rubric import compute_delivery, compute_risk
from pipeline.project_settings import ProjectSettings, leave_out, load_project_settings
from pipeline.project_sources import ProjectRow, ProjectSources

CONTEXT = SimpleNamespace(run=SimpleNamespace(run_id="r"), run_id="r", add_output_metadata=lambda m: None,
                          log=SimpleNamespace(warning=lambda m: None, info=lambda m: None))


def _project(name, archived=False):
    return ProjectRow(project_pk=f"pk-{name}", season_type="FALL", season_year=2026, name=name, gitea_org=name,
                      friendly_name=name, window_start=date(2026, 9, 8), window_end=date(2026, 12, 11),
                      archived=archived)


def _settings(tmp_path, content):
    path = tmp_path / "project_settings.yaml"
    path.write_text(content)
    return load_project_settings(path)


def test_an_unlisted_project_has_every_switch_on(tmp_path):
    settings = _settings(tmp_path, "projects:\n  Out:\n    in_horizon: false\n  Research:\n    progress_list: false\n")
    assert settings.in_horizon("New") and settings.has_progress_list("New")
    assert not settings.in_horizon("OUT") and settings.in_horizon("Research")
    assert not settings.has_progress_list("research")
    back_on = _settings(tmp_path, "projects:\n  Out:\n    in_horizon: true\n")
    assert back_on.in_horizon("Out")


@pytest.mark.parametrize("content, message", [
    ("projects:\n  A:\n    in_horizn: false\n", "unknown switch"),
    ("projects:\n  A:\n    in_horizon: 'no'\n", "true or false"),
    ("projects:\n  A: false\n", "at least one switch"),
    ("A:\n  in_horizon: false\n", "only have a 'projects' section"),
])
def test_a_typo_fails_instead_of_keeping_the_project_in(tmp_path, content, message):
    with pytest.raises(ValueError, match=message):
        _settings(tmp_path, content)


def test_checked_in_settings_are_valid():
    settings = load_project_settings()
    assert not settings.in_horizon("EnosysFALL2026") and not settings.in_horizon("StructoraFALL2026")
    assert settings.in_horizon("IonQFALL2026") and not settings.has_progress_list("IonQFALL2026")


def test_leaving_out_keeps_archived_projects_archived():
    rows = leave_out([_project("A"), _project("B"), _project("C", archived=True)],
                     ProjectSettings(left_out=frozenset({"b"})))
    assert [(row.name, row.archived) for row in rows] == [("A", False), ("B", True), ("C", True)]


def test_gitea_is_never_asked_about_a_project_left_out(monkeypatch):
    monkeypatch.setattr("pipeline.assets.project_sources.load_project_settings",
                        lambda: ProjectSettings(left_out=frozenset({"out"})))
    portal = SimpleNamespace(get_projects=lambda *_: ProjectSources(
        season_type="FALL", season_year=2026, role_mapping_version="v", projects=[_project("In"), _project("Out")],
        members=[], retrieved_at=datetime(2026, 12, 1, tzinfo=timezone.utc)))
    sources = peopleportal_projects.op.compute_fn.decorated_fn(
        CONTEXT, ProjectSourcesConfig(season_type="FALL", season_year=2026), portal)
    asked = []
    gitea = SimpleNamespace(list_org_repositories=lambda org: asked.append(org) or [],
                            list_organization_names=lambda: set(), list_all_repositories=lambda: [])
    project_repositories.op.compute_fn.decorated_fn(CONTEXT, sources, gitea)
    assert asked == ["In"]


def test_the_progress_list_switch_is_matched_to_project_keys():
    connection = SimpleNamespace(execute=lambda *_: SimpleNamespace(
        fetchall=lambda: [("pk1", "ResearchFALL2026"), ("pk2", "OtherFALL2026")]))
    settings = ProjectSettings(no_progress_list=frozenset({"researchfall2026"}))
    assert project_settings.projects_without_progress_list(connection, "FALL", 2026, settings) == {"pk1"}


def test_health_says_there_is_no_progress_list_instead_of_asking_for_a_sow():
    delivery = compute_delivery(tasks=[], has_sow=False, no_sow_reason="no_progress_list")
    risk = compute_risk(delta=None, current_finding_rows_exist=False, previous_published_count_exists=True,
                        current_finding_state="no_sow", no_sow_reason="no_progress_list")
    assert delivery["missingReason"] == risk["missingReason"] == "no_progress_list"
    assert delivery["score"] is None and risk["score"] is None
