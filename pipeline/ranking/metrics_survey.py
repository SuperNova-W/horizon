"""T4.3 survey metric adapter over the canonical T3.4 semester mean."""
from __future__ import annotations

from ..survey import RatingMean, semester_rating_means
from .metrics_code import MetricValue

ENGINEER_RATING_KEYS = ("eng_timeliness", "eng_proactiveness", "eng_design", "eng_collaboration")
LEAD_RATING_KEYS = ("lead_proactiveness", "lead_design", "lead_stakeholder", "lead_guidance")


def compute_survey_metrics(*, member: dict, answers: list[dict]) -> list[MetricValue]:
    """Adapt T3.4 means to role-applicable T4.3 keys without re-averaging."""
    role = member["role"]
    keys = ENGINEER_RATING_KEYS if role == "engineer" else LEAD_RATING_KEYS if role == "tech_lead" else ()
    if not keys:
        raise ValueError(f"unsupported ranked role: {role}")
    means = semester_rating_means(answers)
    output = []
    for key in keys:
        mean = means.get((str(member["project_pk"]), str(member["authentik_user_pk"]), key))
        answer_count = sum(
            row.get("value") is not None
            and str(row["project_pk"]) == str(member["project_pk"])
            and str(row["ratee_pk"]) == str(member["authentik_user_pk"])
            and row["question_key"] == key
            for row in answers
        )
        if mean is None:
            reason = "too_few_respondents" if role == "tech_lead" else "no_ratings"
            output.append(MetricValue(key, None, reason, {"round_ids": [], "respondent_count": 0, "rounds_counted": 0, "answer_count": answer_count}))
        elif role == "tech_lead" and mean.respondent_count < 2:
            output.append(MetricValue(key, None, "too_few_respondents", {"round_ids": list(mean.round_ids), "respondent_count": mean.respondent_count, "rounds_counted": mean.rounds_counted, "answer_count": answer_count}))
        else:
            output.append(MetricValue(key, mean.mean, None, {"round_ids": list(mean.round_ids), "respondent_count": mean.respondent_count, "rounds_counted": mean.rounds_counted, "answer_count": answer_count}))
    return output
