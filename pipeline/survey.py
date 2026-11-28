"""Pure semester-level survey rating aggregation shared with Track 4."""

from collections import defaultdict
from dataclasses import dataclass
import hashlib
import json
from statistics import mean
from typing import Iterable, Mapping


@dataclass(frozen=True)
class RatingMean:
    mean: float
    respondent_count: int
    rounds_counted: int
    round_ids: tuple[str, ...]


def survey_export_source_version(survey_version: str, rounds, responses) -> str:
    """Fingerprint a validated export without storing its private source payload."""
    canonical = {
        "surveyVersion": survey_version,
        "rounds": sorted(rounds, key=lambda row: row["roundId"]),
        "responses": sorted(responses, key=lambda row: (row["roundId"], row["responseId"], row["questionKey"])),
    }
    digest = hashlib.sha256(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
    return f"{survey_version};sha256={digest}"


def immutable_survey_retry_counts(prior, expected_counts, source_version) -> dict[str, int]:
    """Allow only an identical completed retry and return its original proof counts."""
    if prior.row_counts != expected_counts or prior.source_version != source_version:
        raise ValueError("Completed survey fetch conflicts with its immutable export proof.")
    return prior.row_counts


def semester_rating_means(answers: Iterable[Mapping]) -> dict[tuple[str, str, str], RatingMean]:
    """Average within each round, then equally across rounds; omit all-N/A keys."""
    values: dict[tuple[str, str, str], dict[str, list[tuple[str, float]]]] = defaultdict(lambda: defaultdict(list))
    for row in answers:
        value = row.get("value")
        if value is None:
            continue
        if value not in (1, 2, 3) or isinstance(value, bool):
            raise ValueError("Survey rating values must be 1, 2, 3, or None.")
        key = (str(row["project_pk"]), str(row["ratee_pk"]), str(row["question_key"]))
        values[key][str(row["round_id"])].append((str(row["respondent_pk"]), float(value)))
    output = {}
    for key, by_round in values.items():
        rounds = tuple(sorted(by_round))
        round_means = [mean(value for _, value in by_round[round_id]) for round_id in rounds]
        respondents = {respondent for rows in by_round.values() for respondent, _ in rows}
        output[key] = RatingMean(mean(round_means), len(respondents), len(rounds), rounds)
    return output
