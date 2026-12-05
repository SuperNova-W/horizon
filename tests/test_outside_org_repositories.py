"""Repositories outside a project's Gitea org: automatic discovery and manual overrides."""
from datetime import date, datetime, timezone
from types import SimpleNamespace

import pytest

from pipeline.assets.project_sources import project_repositories
from pipeline.project_sources import (ProjectMemberRow, ProjectRow, RepositoryOverrides,
                                      load_repository_overrides)
from pipeline.repository_discovery import OutsideCandidate, decide, roster_logins
from pipeline.resources import GiteaError, GiteaRepositoryListing, OrgRepository, Repository

NOV = datetime(2026, 11, 30, tzinfo=timezone.utc)


def _project(name, archived=False, start=date(2026, 9, 8)):
    return ProjectRow(project_pk=f"pk-{name}", season_type="FALL", season_year=2026, name=name, gitea_org=name,
                      friendly_name=name, window_start=start, window_end=date(2026, 12, 11), archived=archived)


def _members(name, *logins):
    return [ProjectMemberRow(f"pk-{name}", f"u-{login}", login, f"{login}@x", login, ("engineer",), {}, 1, "v1")
            for login in logins]


def _listing(owner, name, *, fork=False, empty=False, updated=NOV):
    return GiteaRepositoryListing(owner, name, "main", fork, empty, False, updated)


class FakeGitea:
    def __init__(self, orgs=None, listings=(), collaborators=None, repos=None, org_names=()):
        self.orgs, self.listings = orgs or {}, list(listings)
        self.collaborators, self.repos = collaborators or {}, repos or {}
        self.org_names = {o.casefold() for o in org_names} | {o.casefold() for o in self.orgs}
        self.collaborator_calls = []

    def list_org_repositories(self, org):
        return self.orgs.get(org, [])

    def list_organization_names(self):
        return self.org_names

    def list_all_repositories(self):
        return self.listings

    def list_repository_collaborators(self, owner, name):
        self.collaborator_calls.append(f"{owner}/{name}")
        return self.collaborators.get(f"{owner}/{name}", [])

    def get_repository(self, owner, name):
        key = f"{owner}/{name}".casefold()
        if key not in self.repos:
            raise GiteaError(f"404 for {owner}/{name}")
        return self.repos[key]


def _run(projects, members, gitea, monkeypatch, overrides=RepositoryOverrides()):
    monkeypatch.setattr("pipeline.assets.project_sources.load_repository_overrides", lambda: overrides)
    log = SimpleNamespace(warning=lambda m: None, info=lambda m: None)
    context = SimpleNamespace(run=SimpleNamespace(run_id="r"), run_id="r", add_output_metadata=lambda m: None, log=log)
    rows = project_repositories.op.compute_fn.decorated_fn(
        context, SimpleNamespace(projects=projects, members=members), gitea)
    return [(r.project_pk, f"{r.organization}/{r.repository}", r.source) for r in rows]


AGRO, CNH = _project("Agro"), _project("CNH")
ROSTER = _members("Agro", "rparikh6", "gvenu", "eshi123", "amehan") + _members("CNH", "eriedy", "akinare", "nthiru")


def test_team_repository_outside_the_org_is_discovered(monkeypatch):
    gitea = FakeGitea(
        orgs={"Agro": [], "CNH": [OrgRepository("CNH", "app", "main", False, False)]},
        listings=[_listing("rparikh6", "OARS"), _listing("eriedy", "TackleVision"),
                  _listing("eshi123", "test"),  # personal sandbox: one person
                  _listing("ljun", "app", fork=True), _listing("CNH", "app")],
        collaborators={"rparikh6/OARS": ["gvenu", "eshi123", "amehan"], "eriedy/TackleVision": ["akinare", "nthiru"]})
    rows = _run([AGRO, CNH], ROSTER, gitea, monkeypatch)
    assert rows == [("pk-CNH", "CNH/app", "org"), ("pk-Agro", "rparikh6/OARS", "discovered"),
                    ("pk-CNH", "eriedy/TackleVision", "discovered")]
    assert "ljun/app" not in gitea.collaborator_calls and "CNH/app" not in gitea.collaborator_calls


def test_excluded_repository_is_not_discovered_and_included_one_is_added(monkeypatch):
    gitea = FakeGitea(orgs={"Agro": [], "CNH": []},
                      listings=[_listing("rparikh6", "OARS")], collaborators={"rparikh6/OARS": ["gvenu"]},
                      repos={"someone/cnh-ml": Repository("someone", "CNH-ML", "ssh://x", "main")})
    overrides = RepositoryOverrides(include={"CNH": (("SOMEONE", "cnh-ml"),)}, exclude=frozenset({"rparikh6/oars"}))
    assert _run([AGRO, CNH], ROSTER, gitea, monkeypatch, overrides) == [("pk-CNH", "someone/CNH-ML", "configured")]


def test_missing_included_repository_fails_instead_of_publishing_no_code(monkeypatch):
    overrides = RepositoryOverrides(include={"Agro": (("rparikh6", "gone"),)})
    with pytest.raises(GiteaError):
        _run([AGRO], ROSTER, FakeGitea(orgs={"Agro": []}), monkeypatch, overrides)


def test_archived_projects_are_ignored(monkeypatch):
    gitea = FakeGitea(listings=[_listing("rparikh6", "OARS")], collaborators={"rparikh6/OARS": ["gvenu"]})
    assert _run([_project("Agro", archived=True)], ROSTER, gitea, monkeypatch) == []


def _decide(owner, people, projects=(AGRO, CNH), updated=NOV, members=ROSTER):
    candidate = OutsideCandidate(owner, "repo", "main", updated, frozenset({owner, *people}))
    return decide(candidate, list(projects), roster_logins(members))


def test_rule_needs_owner_two_members_and_a_majority():
    assert _decide("rparikh6", ["gvenu"]).reason == "attached"
    assert _decide("rparikh6", []) is None  # personal repository
    assert _decide("stranger", ["gvenu", "amehan"]).reason == "owner_not_member"
    assert _decide("rparikh6", ["gvenu", "x1", "x2", "x3"]).reason == "minority"
    assert _decide("rparikh6", ["gvenu", "eriedy", "akinare"]).reason == "tie"


def test_repository_untouched_since_before_the_project_started_is_not_attached():
    assert _decide("rparikh6", ["gvenu"], updated=datetime(2026, 3, 1, tzinfo=timezone.utc)) is None


def test_checked_in_override_file_is_valid():
    assert isinstance(load_repository_overrides(), RepositoryOverrides)


@pytest.mark.parametrize("content, message", [
    ("include:\n  Agro: [justaname]\n", "not owner/repository"),
    ("include:\n  Agro: o/r\n", "must map to a list"),
    ("include:\n  A: [o/r]\n  B: [O/R]\n", "listed for both"),
    ("include:\n  A: [o/r]\nexclude: [O/r]\n", "both included and excluded"),
    ("Agro: [o/r]\n", "only have 'include' and 'exclude'"),
])
def test_bad_override_file_fails_loudly(tmp_path, content, message):
    path = tmp_path / "repos.yaml"
    path.write_text(content)
    with pytest.raises(ValueError, match=message):
        load_repository_overrides(path)
