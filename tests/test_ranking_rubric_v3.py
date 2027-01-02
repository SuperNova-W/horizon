from datetime import date, datetime, timezone

import pytest

from pipeline.assets.ranking import RankingRun, RankingRunConfig
from pipeline.assets.ranking_scores import _score_run
from pipeline.ranking import score_store, store
from pipeline.ranking.metrics_code import BlameCommitRow, GitCommitRow, MetricValue, ProjectContext, semester_code
from pipeline.ranking.metrics_delivery import TaskOverrideRow, TaskStatusRow, compute_run_delivery_metrics
from pipeline.ranking.rubric import RoleRubric, load_rubric
from pipeline.ranking.scoring import scored_metric_keys, score_group

from ranking_db import FakeContext, _member, needs_postgres

V2 = load_rubric("v2").rubric
LOADED = load_rubric("v3")
V3 = LOADED.rubric
ENGINEER, TECH_LEAD = V3.roles["engineer"], V3.roles["tech_lead"]
API = ("SpaceApp", "api")
START, END = date(2026, 9, 8), date(2026, 12, 11)
PROJECT = ProjectContext("p1", (API,), {"SpaceApp/api": "run"}, END, frozenset("abc"))
AS_OF = datetime(2027, 1, 2, tzinfo=timezone.utc)


def test_v3_is_the_default_and_changes_only_the_tech_lead_weights():
    assert RankingRunConfig(season_type="FALL", season_year=2026).rubric_version == "v3"
    assert [(b.key, b.weight) for b in ENGINEER.buckets] == [(b.key, b.weight) for b in V2.roles["engineer"].buckets]
    assert [b.key for b in TECH_LEAD.buckets] == [b.key for b in V2.roles["tech_lead"].buckets]
    assert [b.weight for b in TECH_LEAD.buckets] == [60, 20, 10, 5, 5]
    assert V3.rules.zero_scores_zero and V3.rules.rank_everyone


# This semester's code.


def _day(text):
    return datetime.fromisoformat(f"{text}T12:00:00-05:00")


def _commit(sha, pk, day, lines, **extra):
    return GitCommitRow(*API, sha, pk, _day(day), lines, True, **extra)


def _blame(path, sha, pk, lines, day, boundary=False):
    return BlameCommitRow("run", *API, path, sha, pk, True, lines, _day(day), boundary)


def _measured(commits, blame, metric, pk):
    return semester_code(PROJECT, START, commits, blame).measure(metric, pk).raw_value


def test_only_code_authored_this_semester_counts():
    commits = [
        _commit("spring", "a", "2026-03-01", 900),
        _commit("import", "a", "2026-10-01", 5000, is_root=True),
        _commit("fall", "a", "2026-10-02", 40),
        _commit("winter", "a", "2026-12-20", 70),
    ]
    blame = [
        _blame("old.py", "spring", "a", 900, "2026-03-01"),
        _blame("copied.py", "import", "a", 5000, "2026-10-01", boundary=True),
        _blame("new.py", "fall", "a", 30, "2026-10-02"),
        _blame("late.py", "winter", "a", 70, "2026-12-20"),
    ]
    values = {key: _measured(commits, blame, key, "a") for key in
              ("lines_written", "lines_kept", "files_led", "commits_kept")}
    assert values == {"lines_written": 40, "lines_kept": 30, "files_led": 1, "commits_kept": 1}
    assert _measured(commits, blame, "lines_written", "b") == 0


def test_a_shared_commit_is_split_over_its_writers():
    commits = [_commit("pair", "a", "2026-10-02", 90, co_author_pks=("b", "c"))]
    blame = [_blame("new.py", "pair", "a", 60, "2026-10-02")]
    for pk in "abc":
        assert _measured(commits, blame, "lines_written", pk) == pytest.approx(30)
        assert _measured(commits, blame, "lines_kept", pk) == pytest.approx(20)
        assert _measured(commits, blame, "files_led", pk) == pytest.approx(1 / 3)


def test_a_merge_commit_counts_neither_as_written_nor_as_still_there():
    commits = [_commit("fall", "a", "2026-10-02", 40)]  # commit history has no merge commits
    blame = [_blame("new.py", "fall", "a", 10, "2026-10-02"), _blame("new.py", "merge", "b", 30, "2026-10-03")]
    for metric in ("lines_written", "lines_kept", "files_led", "commits_kept"):
        assert _measured(commits, blame, metric, "b") == 0
    assert _measured(commits, blame, "lines_kept", "a") == 10
    assert _measured(commits, blame, "files_led", "a") == 0  # the merged lines are still part of the file


def test_a_small_edit_to_an_older_file_does_not_lead_it():
    blame = [
        _blame("old.py", "spring", None, 500, "2026-03-01"),  # its author is unknown, its lines still count
        _blame("old.py", "fix", "a", 1, "2026-10-02"),
    ]
    assert _measured([_commit("fix", "a", "2026-10-02", 1)], blame, "files_led", "a") == 0


# Finished SOW tasks.


def _status(key, completion, owners):
    value = {"done": 1.0, "partial": 0.5, "not_done": 0.0}[completion]
    return TaskStatusRow(f"id-{key}", "proj-x", key, None, completion, value, owners)


def _credit(statuses, overrides=(), without_code=()):
    values = compute_run_delivery_metrics(
        [_member("A"), _member("B")], V3, AS_OF, "run", {"proj-x": END}, statuses, overrides, [], without_code
    )
    return {value.authentik_user_pk: (value.raw_value, value.missing_reason) for value in values}


def test_a_finished_task_is_one_point_split_over_the_people_who_did_it():
    statuses = [_status("T1", "done", ["A"]), _status("T2", "done", ["A", "lead"]),
                _status("T3", "partial", ["A"]), _status("T4", "not_done", ["B"])]
    assert _credit(statuses) == {"A": (2.0, None), "B": (0.0, None)}


def test_without_a_repository_delivery_is_missing_unless_set_by_hand():
    statuses = [_status("T1", "not_done", [])]
    missing = (None, "no_project_repositories")
    assert _credit(statuses, without_code={"proj-x"}) == {"A": missing, "B": missing}
    by_hand = [TaskOverrideRow("1", "id-T1", "done", ["A"], datetime(2026, 12, 1, tzinfo=timezone.utc))]
    assert _credit(statuses, by_hand, {"proj-x"}) == {"A": (1.0, None), "B": (0.0, None)}


# Scoring when data is missing.


def _group(role, base, **members):
    """Every metric of the role set to ``base`` unless the member overrides it; a string is a missing reason."""

    def row(key, value):
        missing = isinstance(value, str)
        return MetricValue("u", "p", "b", key, None if missing else value, value if missing else None, {})

    keys = scored_metric_keys(role)
    return {name: {key: row(key, {**dict.fromkeys(keys, base), **values}[key]) for key in keys}
            for name, values in members.items()}


NO_REVIEWS = {"prs_reviewed": 0, "review_turnaround_hours": "no_review_requests"}


def test_reviews_nobody_recorded_count_for_nobody():
    rows = _group(ENGINEER, 1, a={**NO_REVIEWS, "collaborative_prs": 4}, b={**NO_REVIEWS, "lines_written": 9},
                  c={"prs_reviewed": 0, "review_turnaround_hours": 2})
    scores = score_group(rows, ENGINEER, V3.rules)
    for score in scores.values():
        assert score.status == "ranked" and score.coverage > 0.83
        assert score.weights["review_collaboration"] == 0
        # The other parts grow in proportion: 33 of the 83 points left.
        assert score.weights["code_ownership"] == pytest.approx(33 / 83)
        assert score.buckets["review_collaboration"].score is None
    assert scores["a"].metrics["collaborative_prs"].missing_reason == "no_team_data"
    assert scores["a"].metrics["review_turnaround_hours"].missing_reason == "no_review_requests"


def test_reviews_count_once_the_team_records_them():
    rows = _group(ENGINEER, 1, a={**NO_REVIEWS, "prs_reviewed": 5, "collaborative_prs": 2},
                  b={**NO_REVIEWS, "prs_reviewed": 1}, c={"prs_reviewed": 0, "review_turnaround_hours": 2})
    scores = score_group(rows, ENGINEER, V3.rules)
    assert scores["a"].weights["review_collaboration"] == pytest.approx(0.17)
    assert scores["a"].buckets["review_collaboration"].score == 100
    # One person's review time has nobody to compare with, so it is not scored.
    assert scores["c"].metrics["review_turnaround_hours"].percentile is None


def _all_missing(role, reason, **values):
    return {**dict.fromkeys(scored_metric_keys(role), reason), **values}


def test_an_engineer_without_linked_commits_is_ranked_last():
    unlinked = _all_missing(ENGINEER, "no_resolved_git_identity", task_credit=0, tenure_semesters=1)
    scores = score_group(_group(ENGINEER, 1, a={"lines_written": 9}, b={}, c=unlinked), ENGINEER, V3.rules)
    assert [(scores[name].status, scores[name].rank_in_group) for name in "abc"] == [
        ("ranked", 1), ("ranked", 2), ("ranked", 3)]
    assert scores["c"].buckets["code_ownership"].score == 0
    assert scores["c"].coverage == pytest.approx(0.33)  # delivery and club engagement


def test_a_project_without_a_repository_is_ranked_on_what_it_has():
    rows = _group(ENGINEER, 1, **{name: _all_missing(ENGINEER, "no_project_repositories", tenure_semesters=semesters)
                                  for name, semesters in {"a": 1, "b": 2, "c": 1}.items()})
    scores = score_group(rows, ENGINEER, V3.rules)
    assert [scores[name].rank_in_group for name in "abc"] == [2, 1, 2]
    assert scores["a"].weights["club_engagement"] == 1 and scores["a"].coverage == pytest.approx(0.11)
    assert scores["a"].buckets["code_ownership"].score is None  # nobody has it, so nobody scores 0


@pytest.mark.parametrize("values", [{}, _all_missing(ENGINEER, "no_project_repositories")])
def test_even_a_lone_member_or_one_without_any_data_is_ranked(values):
    score = score_group(_group(ENGINEER, 1, a=values), ENGINEER, V3.rules)["a"]
    assert (score.status, score.rank_in_group) == ("ranked", 1)
    assert score.overall_score == (0 if values else 100)


def test_a_tie_at_zero_scores_zero():
    rows = _group(ENGINEER, 1, a={}, b={"task_credit": 0}, c={"task_credit": 0})
    scores = score_group(rows, ENGINEER, V3.rules)
    assert [scores[name].buckets["delivery"].score for name in "abc"] == [100, 0, 0]
    assert score_group(rows, ENGINEER, V2.rules)["b"].buckets["delivery"].score == 25


def test_people_with_the_same_whole_scores_share_a_rank():
    # b and c differ only in a detail too small to show: 9 and 8 lines written, in a large group.
    others = {f"m{n:03}": {"lines_written": n, "tenure_semesters": 0} for n in range(10, 400)}
    rows = _group(ENGINEER, 1, a={"lines_written": 999, "task_credit": 5}, b={"lines_written": 9},
                  c={"lines_written": 8}, d={"lines_written": 7, "tenure_semesters": 0}, **others)
    scores = score_group(rows, ENGINEER, V3.rules)
    exact = score_group(rows, ENGINEER, V3.rules.model_copy(update={"rank_whole_scores": False}))
    assert exact["b"].rank_in_group < exact["c"].rank_in_group
    assert scores["b"].rank_in_group == scores["c"].rank_in_group
    assert all(score.overall_score == int(score.overall_score) for score in scores.values())
    for score in scores.values():  # the ranks a tie uses up are skipped: 1, 2, 2, 4
        assert score.rank_in_group == 1 + sum(s.overall_score > score.overall_score for s in scores.values())


def test_a_tech_lead_without_a_sow_scores_zero_for_delivery():
    rows = _group(TECH_LEAD, 1, a={}, b={}, c={"team_verified_completion": "no_sow", "team_prs_reviewed": 9},
                  d=_all_missing(TECH_LEAD, "no_project_repositories"))
    scores = score_group(rows, TECH_LEAD, V3.rules)
    assert scores["c"].buckets["team_delivery"].score == 0
    assert scores["c"].weights["team_delivery"] == pytest.approx(0.6)
    assert [scores[name].rank_in_group for name in "abcd"] == [1, 1, 3, 4]


@pytest.mark.parametrize("change", [
    {"buckets": [{**bucket.model_dump(), "optional": True} for bucket in ENGINEER.buckets]},
    {"buckets": [{**bucket.model_dump(), "weight": 50} for bucket in ENGINEER.buckets]},
])
def test_rubric_mistakes_are_rejected(change):
    with pytest.raises(ValueError):
        RoleRubric.model_validate({**ENGINEER.model_dump(), **change})


# In the database.


def test_projects_run_to_the_end_of_classes():
    class Connection:
        def execute(self, *_):
            return self

        def fetchall(self):
            return [("p1", "FALL", 2026, "P1FALL2026", "P1", START, date(2026, 9, 11), False)]

    assert [p.window_end for p in store.read_season_projects(Connection(), "FALL", 2026)] == [END]


@needs_postgres
def test_weights_are_stored_with_the_scores(ranking_postgres):
    bucket_of = {metric.key: bucket.key for bucket in ENGINEER.buckets for metric in bucket.metrics}
    people = {"A": {}, "B": {"lines_written": 3}, "C": {"lines_written": 0, "task_credit": 0}}
    with ranking_postgres.connect() as connection:
        store.upsert_rubric(connection, LOADED)
        run_id = store.start_ranking_run(
            connection, dagster_run_id="v3", season_type="FALL", season_year=2026, as_of=AS_OF, rubric_version="v3",
            role_mapping_version="fixture", project_run_id=None, source_runs={"org/api": "run-1"},
        )
        store.replace_ranked_members(connection, run_id, [_member(pk) for pk in "ABC"])
        store.replace_metric_values(connection, run_id, list(bucket_of), [
            MetricValue(pk, "proj-x", bucket_of[key], key, values.get(key, 1), None, {})
            for pk, values in people.items() for key in bucket_of
        ])
    _score_run(FakeContext(), RankingRun(run_id, "FALL", 2026, AS_OF, "v3", LOADED.sha256), ranking_postgres)
    with ranking_postgres.connect() as connection:
        scores = score_store.read_scores(connection, run_id)
        assert store.read_git_commits(connection, [API], START) == []  # the query itself is valid
    assert scores["A", "proj-x"].weight("review_collaboration", 0.17) == 0
    assert [scores[pk, "proj-x"].rank_in_group for pk in "ABC"] == [2, 1, 3]
