import pytest
from pydantic import ValidationError

from pipeline.ranking.read_models import RankingDocument


def document():
    return {
        "rankingRunId": "00000000-0000-0000-0000-000000000001",
        "asOf": "2026-11-06T00:00:00Z",
        "rubricVersion": "v1",
        "member": {
            "userPk": "person-text-pk",
            "name": "Member",
            "role": "engineer",
            "roleTitle": None,
            "projectPk": "project-text-pk",
            "projectName": "Project",
        },
        "overall": {
            "status": "ranked",
            "score": 80,
            "coverage": 0.8,
            "rankInGroup": 1,
            "rankedInGroup": 2,
            "comparisonGroup": "group",
            "comparisonGroupLabel": "Group",
        },
        "buckets": [
            {
                "key": "delivery",
                "label": "Delivery",
                "weight": 1,
                "score": 80,
                "metricCoverage": 1,
                "note": None,
                "metrics": [
                    {
                        "key": "metric",
                        "label": "Metric",
                        "unit": "count",
                        "direction": "higher_is_better",
                        "share": 1,
                        "rawValue": 1,
                        "percentile": 80,
                        "groupSize": 0,
                        "missingReason": None,
                        "evidence": {},
                    }
                ],
            }
        ],
        "explanation": None,
        "history": [],
    }


def test_shared_document_accepts_full_contract_and_empty_group_size():
    parsed = RankingDocument.model_validate(document())
    assert parsed.ranking_run_id == "00000000-0000-0000-0000-000000000001"
    assert parsed.buckets[0].metrics[0].group_size == 0


@pytest.mark.parametrize(
    "mutation", ["missing_top_field", "extra_field", "non_finite_number"]
)
def test_shared_document_rejects_contract_drift_and_non_finite_values(mutation):
    value = document()
    if mutation == "missing_top_field":
        del value["rankingRunId"]
    elif mutation == "extra_field":
        value["privateContact"] = "not-public"
    else:
        value["buckets"][0]["metrics"][0]["rawValue"] = float("nan")
    with pytest.raises(ValidationError):
        RankingDocument.model_validate(value)
