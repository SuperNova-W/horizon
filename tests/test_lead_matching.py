from datetime import datetime, timezone
from types import SimpleNamespace

from pipeline.ranking.lead_matching import calculate_fit, canonical_skills
from pipeline.ranking.file_type_evidence import collect_members_file_type_evidence


def test_aliases_deduplicate_before_equal_weight_fit_and_unknown_remains_denominator():
    skills, aliases = canonical_skills(["Python", "py", "typescript", "future framework"])
    assert skills == ["python", "typescript", "future framework"]
    assert aliases["py"] == "python"
    result = calculate_fit(["Python", "py", "typescript", "future framework"], {
        "status": "available", "extensionCounts": {".py": 2, ".tsx": 1},
    })
    assert result["fit"] == 66.7
    assert result["matchedSkills"] == ["python", "typescript"]
    assert result["unverifiedSkills"] == ["future framework"]


def test_zero_unavailable_and_empty_are_distinct():
    zero = calculate_fit(["sql"], {"status": "available", "extensionCounts": {}})
    unavailable = calculate_fit(["sql"], {"status": "unavailable", "extensionCounts": {}})
    empty = calculate_fit([], {"status": "available", "extensionCounts": {".sql": 2}})
    assert zero["fit"] == 0
    assert unavailable["fit"] is None
    assert unavailable["unverifiedSkills"] == ["sql"]
    assert unavailable["noObservedSkills"] == []
    assert empty["fit"] is None


def test_one_decimal_uses_half_up():
    result = calculate_fit(["python", "typescript", "javascript", "sql", "java", "css"], {
        "status": "available", "extensionCounts": {".py": 1},
    })
    assert result["fit"] == 16.7


def test_missing_project_repository_mapping_is_not_observed_zero():
    class Result:
        def __init__(self, rows):
            self.rows = rows

        def fetchall(self):
            return self.rows

    class Connection:
        def execute(self, query, _params):
            if "FROM horizon_gt_features.project_repositories" in query:
                return Result([("mapped-project", "org", "repo")])
            if "FROM horizon_gt_features.pipeline_runs" in query:
                return Result([("source", "org", "repo", "complete", datetime.now(timezone.utc), 0)])
            return Result([])

    run = SimpleNamespace(source_runs={"org/repo": "source"})
    mapped = SimpleNamespace(project_pk="mapped-project", authentik_user_pk="user")
    unmapped = SimpleNamespace(project_pk="unmapped-project", authentik_user_pk="user")
    result = collect_members_file_type_evidence(Connection(), run, [mapped, unmapped])
    assert result[0]["status"] == "available" and result[0]["totalEligibleSourceLines"] == 0
    assert result[1]["status"] == "unavailable"
    assert result[1]["missingReason"] == "project_repository_mapping_missing"
