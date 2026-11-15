"""T1.1: People Portal payload, semester windows, login resolution, Gitea PR sources."""

from datetime import date, datetime, timezone

import httpx
import pytest
from dagster import AssetCheckSeverity

from pipeline import resources as resources_module
from pipeline.assets.project_sources import blame_run_requests
from pipeline.checks import (
    project_orgs_have_repositories,
    projects_are_non_empty,
    pull_request_pages_are_complete,
)
from pipeline.identity import resolve_gitea_login
from pipeline.project_sources import (
    PeoplePortalPayloadError,
    ProjectMemberRow,
    ProjectRow,
    ProjectSources,
    parse_project_sources,
    semester_window,
)
from pipeline.resources import (
    AuthentikRoster,
    AuthentikUser,
    GiteaClient,
    GiteaError,
    PeoplePortalClient,
    PeoplePortalError,
)
from pipeline.config import PipelineConfigError

NOW = datetime(2026, 11, 14, tzinfo=timezone.utc)


def member(**overrides):
    value = {
        "userPk": "123",
        "username": "jdoe",
        "email": "j@x.edu",
        "name": "Jane Doe",
        "roles": ["tech_lead"],
        "roleTitles": {"g1": "Tech Lead"},
        "tenureSemesters": 3,
    }
    value.update(overrides)
    return value


def payload(projects=None, **overrides):
    value = {
        "seasonType": "FALL",
        "seasonYear": 2026,
        "generatedAt": "2026-11-14T05:00:00Z",
        "roleMappingVersion": "2026-11-v1",
        "projects": projects
        if projects is not None
        else [
            {
                "projectPk": "p1",
                "name": "Atlas",
                "friendlyName": "Atlas App",
                "teamStartDate": "2026-09-08",
                "teamEndDate": None,
                "archived": False,
                "members": [member(), member(userPk="7", username="Eng1", roles=["engineer"])],
            }
        ],
    }
    value.update(overrides)
    return value


# --- payload validation -------------------------------------------------------


def test_valid_payload_flattens_to_rows():
    sources = parse_project_sources(payload(), "FALL", 2026, NOW)
    [project] = sources.projects
    assert project.gitea_org == "Atlas" and project.friendly_name == "Atlas App"
    assert [m.authentik_user_pk for m in sources.members] == ["123", "7"]
    assert sources.members[0].roles == ("tech_lead",)
    assert sources.members[0].role_mapping_version == "2026-11-v1"
    assert sources.retrieved_at == NOW


@pytest.mark.parametrize(
    "bad_member",
    [
        member(userPk=""),
        member(tenureSemesters="3"),
        member(tenureSemesters=-1),
        member(roles="tech_lead"),
        {k: v for k, v in member().items() if k != "email"},
        member(roleTitles=["Tech Lead"]),
    ],
)
def test_any_malformed_member_fails_the_payload(bad_member):
    project = payload()["projects"][0] | {"members": [member(), bad_member]}
    with pytest.raises(PeoplePortalPayloadError, match="malformed"):
        parse_project_sources(payload([project]), "FALL", 2026, NOW)


def test_malformed_payload_error_does_not_echo_member_values():
    project = payload()["projects"][0] | {"members": [member(email=None, name="Secret Person")]}
    with pytest.raises(PeoplePortalPayloadError) as error:
        parse_project_sources(payload([project]), "FALL", 2026, NOW)
    assert "Secret Person" not in str(error.value)


def test_wrong_season_duplicate_project_and_duplicate_member_fail():
    with pytest.raises(PeoplePortalPayloadError, match="expected FALL 2026"):
        parse_project_sources(payload(seasonYear=2025), "FALL", 2026, NOW)
    project = payload()["projects"][0]
    with pytest.raises(PeoplePortalPayloadError, match="twice"):
        parse_project_sources(payload([project, project]), "FALL", 2026, NOW)
    with pytest.raises(PeoplePortalPayloadError, match="twice"):
        parse_project_sources(
            payload([project | {"members": [member(), member()]}]), "FALL", 2026, NOW
        )


# --- semester windows ---------------------------------------------------------


def test_window_falls_back_to_semester_defaults_per_side():
    assert semester_window("FALL", 2026) == (date(2026, 8, 31), date(2026, 12, 11))
    project = payload()["projects"][0]
    both_null = project | {"teamStartDate": None, "teamEndDate": None}
    [row] = parse_project_sources(payload([both_null]), "FALL", 2026, NOW).projects
    assert (row.window_start, row.window_end) == (date(2026, 8, 31), date(2026, 12, 11))
    [row] = parse_project_sources(payload(), "FALL", 2026, NOW).projects
    assert (row.window_start, row.window_end) == (date(2026, 9, 8), date(2026, 12, 11))


def test_window_errors():
    with pytest.raises(PeoplePortalPayloadError, match="No default window"):
        semester_window("SPRING", 2031)
    project = payload()["projects"][0] | {"teamStartDate": "2026-12-20", "teamEndDate": "2026-12-01"}
    with pytest.raises(PeoplePortalPayloadError, match="before it starts"):
        parse_project_sources(payload([project]), "FALL", 2026, NOW)


# --- login resolution ---------------------------------------------------------


def roster_member(pk, username):
    return ProjectMemberRow("p1", pk, username, "", "", (), {}, 0, "v1")


def test_gitea_login_resolves_case_insensitively_and_never_guesses():
    roster = [roster_member("1", "JDoe"), roster_member("2", "amy"), roster_member("2", "amy")]
    assert resolve_gitea_login("jdoe", roster) == "1"
    assert resolve_gitea_login(" JDOE ", roster) == "1"
    assert resolve_gitea_login("amy", roster) == "2"  # same person on two projects
    assert resolve_gitea_login("nobody", roster) is None
    assert resolve_gitea_login("", roster) is None
    assert resolve_gitea_login(None, roster) is None
    ambiguous = roster + [roster_member("3", "AMY")]
    assert resolve_gitea_login("amy", ambiguous) is None


def test_gitea_login_accepts_an_authentik_roster():
    user = AuthentikUser("9", "Zed", "z@x.edu", "Zed", True, NOW)
    assert resolve_gitea_login("zed", AuthentikRoster([user], NOW)) == "9"


# --- Gitea sources -------------------------------------------------------------


def page(items, total, page_number, next_page=None):
    headers = {"X-Total-Count": str(total), "X-Page": str(page_number)}
    if next_page:
        headers["Link"] = f'<https://git.example/api/v1/x?page={next_page}>; rel="next"'
    return httpx.Response(200, json=items, headers=headers)


def use_transport(monkeypatch, handler):
    real_client = httpx.Client

    def client(**kwargs):
        return real_client(transport=httpx.MockTransport(handler), **kwargs)

    monkeypatch.setattr(resources_module.httpx, "Client", client)


PR = {
    "number": 4,
    "title": "Add login",
    "body": None,
    "user": {"login": "JDoe"},
    "state": "closed",
    "merged": True,
    "created_at": "2026-10-01T10:00:00Z",
    "merged_at": "2026-10-02T10:00:00-04:00",
    "closed_at": "2026-10-02T14:00:00Z",
    "base": {"ref": "main"},
    "head": {"ref": "feat/login"},
    "html_url": "https://git.example/Atlas/app/pulls/4",
}


def test_timeline_review_requests_are_paginated_and_filtered(monkeypatch):
    def request_event(event_id, login, **extra):
        return {"id": event_id, "type": "review_request", "created_at": "2026-10-01T12:00:00Z",
                "assignee": {"login": login} if login else None, **extra}

    def handler(request):
        path, number = request.url.path, request.url.params["page"]
        if path.endswith("/pulls"):
            return page([PR], 1, 1)
        if path.endswith("/reviews"):
            return page([{"id": 11, "state": "APPROVED", "user": {"login": "amy"},
                          "submitted_at": "2026-10-02T09:00:00Z"}], 1, 1)
        if path.endswith("/timeline"):
            if number == "1":
                return page([{"id": 1, "type": "comment"}, request_event(2, "amy")], 4, 1, next_page=2)
            return page([request_event(3, None), request_event(5, "bo", removed_assignee=True)], 4, 2)
        raise AssertionError(path)

    use_transport(monkeypatch, handler)
    result = GiteaClient(base_url="https://git.example").get_repository_pull_requests("Atlas", "app")
    [pull] = result.pull_requests
    assert (pull.number, pull.author_login, pull.merged, pull.body) == (4, "JDoe", True, "")
    assert pull.merged_at == datetime(2026, 10, 2, 14, 0, tzinfo=timezone.utc)
    assert (pull.base_branch, pull.head_branch) == ("main", "feat/login")
    assert [(r.review_id, r.reviewer_login) for r in result.reviews] == [(11, "amy")]
    # Second timeline page was read; team (no assignee) and removed requests skipped.
    assert [(r.event_id, r.requested_login) for r in result.review_requests] == [(2, "amy")]
    assert result.pull_request_total == 1


def test_truncated_timeline_fails(monkeypatch):
    def handler(request):
        if request.url.path.endswith("/pulls"):
            return page([PR], 1, 1)
        if request.url.path.endswith("/reviews"):
            return page([], 0, 1)
        return page([{"id": 1, "type": "comment"}], 3, 1)

    use_transport(monkeypatch, handler)
    with pytest.raises(GiteaError, match="ended after 1 of 3"):
        GiteaClient(base_url="https://git.example").get_repository_pull_requests("Atlas", "app")


def test_pr_count_check_detects_reported_vs_fetched_mismatch():
    from pipeline.project_sources import PullRequestSources

    result = PullRequestSources([], [], [], {"Atlas/app": (2, 1)}, NOW)
    check = pull_request_pages_are_complete(result)
    assert not check.passed
    assert "Atlas/app" in str(check.metadata["mismatched"])


def test_active_org_without_members_still_fails_when_it_has_no_repositories():
    project = ProjectRow(
        "empty-roster", "FALL", 2026, "Empty", "EmptyOrg", "Empty Org",
        date(2026, 8, 31), date(2026, 12, 11), False,
    )
    sources = ProjectSources("FALL", 2026, "fixture-v1", [project], [], NOW)
    check = project_orgs_have_repositories([], sources)
    assert not check.passed
    assert check.metadata["orgs_without_repositories"].value == ["EmptyOrg"]
    # Reported, but it must not stop the week for every other project.
    assert check.severity == AssetCheckSeverity.WARN


def test_zero_projects_fail_the_blocking_source_check():
    sources = ProjectSources("FALL", 2026, "fixture-v1", [], [], NOW)
    assert not projects_are_non_empty(sources).passed


def test_malformed_pull_request_fails(monkeypatch):
    use_transport(monkeypatch, lambda request: page([PR | {"merged_at": None}], 1, 1))
    with pytest.raises(GiteaError, match="merged but has no merged_at"):
        GiteaClient(base_url="https://git.example").get_repository_pull_requests("Atlas", "app")


def test_org_repositories_are_listed_across_pages(monkeypatch):
    def handler(request):
        if request.url.params["page"] == "1":
            return page([{"name": "app", "default_branch": "main", "owner": {"login": "Atlas"}}],
                        2, 1, next_page=2)
        return page([{"name": "old", "default_branch": "main", "archived": True}], 2, 2)

    use_transport(monkeypatch, handler)
    repos = GiteaClient(base_url="https://git.example").list_org_repositories("atlas")
    assert [(r.org, r.name, r.archived) for r in repos] == [("Atlas", "app", False), ("atlas", "old", True)]


def test_people_portal_client_sends_bearer_token_and_validates(monkeypatch):
    seen = {}

    def handler(request):
        seen["auth"] = request.headers["authorization"]
        seen["params"] = dict(request.url.params)
        return httpx.Response(200, json=payload())

    use_transport(monkeypatch, handler)
    client = PeoplePortalClient(base_url="https://pp.example/", service_token="s3cret")
    sources = client.get_projects("FALL", 2026)
    assert seen == {"auth": "Bearer s3cret", "params": {"seasonType": "FALL", "seasonYear": "2026"}}
    assert len(sources.members) == 2
    with pytest.raises(PipelineConfigError, match="SERVICE_TOKEN"):
        PeoplePortalClient(base_url="https://pp.example").get_projects("FALL", 2026)


def test_people_portal_survey_client_validates_full_export_and_preserves_na(monkeypatch):
    response = {
        "surveyVersion": "2026-11-v1",
        "rounds": [{"roundId": "round-1", "month": "2026-11", "opensAt": "2026-11-01T00:00:00Z",
                    "closesAt": "2026-11-30T23:59:00Z", "status": "closed"}],
        "responses": [{"responseId": "text-id", "roundId": "round-1", "projectPk": "p", "respondentPk": "a",
                       "respondentRole": "engineer", "rateePk": "b", "rateeRole": "tech_lead",
                       "questionKey": "lead_design", "value": None, "submittedAt": "2026-11-20T12:00:00Z"}],
    }
    use_transport(monkeypatch, lambda _request: httpx.Response(200, json=response))
    client = PeoplePortalClient(base_url="https://pp.example", service_token="token")
    result = client.get_survey_responses("FALL", 2026)
    assert result["responses"][0]["value"] is None
    assert result["responses"][0]["respondentRole"] == "engineer"


MISSING_WIRE_VALUE = object()


@pytest.mark.parametrize("change", [
    {"value": 4},
    {"value": True},
    {"value": "2"},
    {"value": 2.5},
    {"value": MISSING_WIRE_VALUE},
    {"respondentPk": "b"},
    {"roundId": "unknown"},
    {"submittedAt": "2026-11-20T12:00:00"},
])
def test_people_portal_survey_client_rejects_invalid_exports_before_persistence(monkeypatch, change):
    response = {
        "surveyVersion": "2026-11-v1",
        "rounds": [{"roundId": "round-1", "month": "2026-11", "opensAt": "2026-11-01T00:00:00Z",
                    "closesAt": "2026-11-30T23:59:00Z", "status": "closed"}],
        "responses": [{"responseId": "text-id", "roundId": "round-1", "projectPk": "p", "respondentPk": "a",
                       "respondentRole": "engineer", "rateePk": "b", "rateeRole": "tech_lead",
                       "questionKey": "lead_design", "value": None, "submittedAt": "2026-11-20T12:00:00Z"}],
    }
    if change.get("value") is MISSING_WIRE_VALUE:
        del response["responses"][0]["value"]
    else:
        response["responses"][0].update(change)
    use_transport(monkeypatch, lambda _request: httpx.Response(200, json=response))
    with pytest.raises(PeoplePortalError, match="Invalid People Portal survey export"):
        PeoplePortalClient(base_url="https://pp.example", service_token="token").get_survey_responses("FALL", 2026)


def test_blame_run_requests_one_per_repository():
    requests = list(blame_run_requests([("Atlas", "app"), ("Beacon", "api")]))
    assert [r.run_key for r in requests] == ["Atlas/app", "Beacon/api"]
    assert requests[0].job_name == "blame_ownership"
    assert requests[1].run_config == {
        "ops": {"gitea_repository": {"config": {"org": "Beacon", "repo": "api"}}}
    }


def test_team_review_request_without_user_is_skipped_but_userless_review_still_fails(monkeypatch):
    # Real Gitea data (IonQ, review 412): a review requested from a team is listed
    # among reviews with state REQUEST_REVIEW and user null.
    reviews = [{"id": 11, "state": "APPROVED", "user": {"login": "amy"}, "submitted_at": "2026-10-02T09:00:00Z"},
               {"id": 12, "state": "REQUEST_REVIEW", "user": None, "submitted_at": "2026-10-02T09:00:00Z"}]

    def handler(request):
        path = request.url.path
        if path.endswith("/pulls"):
            return page([PR], 1, 1)
        if path.endswith("/reviews"):
            return page(reviews, len(reviews), 1)
        return page([], 0, 1)

    use_transport(monkeypatch, handler)
    result = GiteaClient(base_url="https://git.example").get_repository_pull_requests("Atlas", "app")
    assert [r.review_id for r in result.reviews] == [11]
    reviews[1] = {"id": 13, "state": "APPROVED", "user": None, "submitted_at": "2026-10-02T09:00:00Z"}
    with pytest.raises(GiteaError, match="no reviewer object"):
        GiteaClient(base_url="https://git.example").get_repository_pull_requests("Atlas", "app")


def _commit_handler(state, commits_status):
    def handler(request):
        path = request.url.path
        if path.endswith("/pulls"):
            return page([PR | {"state": state}], 1, 1)
        if path.endswith("/commits"):
            if commits_status == 500:
                return httpx.Response(500, json={"message": "exit status 128: Stderr: fatal: bad revision 'gone...refs/pull/4/head'"})
            return page([], 0, 1)
        raise AssertionError(path)
    return handler


def test_closed_pr_whose_branch_is_gone_skips_only_its_commit_messages(monkeypatch):
    # Real Gitea data (Booz Allen PR #4): Gitea answers 500 "bad revision" because
    # the PR's source branch was deleted after merge.
    from pipeline.resources import Repository
    repo = Repository(org="Atlas", name="app", ssh_url="git@git.example:Atlas/app.git", default_branch="main")
    use_transport(monkeypatch, _commit_handler("closed", 500))
    assert GiteaClient(base_url="https://git.example").get_pull_request_commits(repo) == []


def test_open_pr_with_unresolvable_revision_still_fails(monkeypatch):
    from pipeline.resources import Repository
    repo = Repository(org="Atlas", name="app", ssh_url="git@git.example:Atlas/app.git", default_branch="main")
    use_transport(monkeypatch, _commit_handler("open", 500))
    with pytest.raises(GiteaError, match="cannot resolve the revision range"):
        GiteaClient(base_url="https://git.example").get_pull_request_commits(repo)
