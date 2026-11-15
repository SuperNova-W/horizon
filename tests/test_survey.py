from pipeline.survey import RatingMean, semester_rating_means
from pipeline.survey import immutable_survey_retry_counts, survey_export_source_version
from types import SimpleNamespace
import pytest
from pipeline.assets.project_sources import ProjectSourcesConfig
from pipeline.assets.survey import survey_responses


def test_semester_rating_means_ignores_na_and_weights_round_means_equally():
    rows = [
        {"project_pk": "p", "ratee_pk": "r", "question_key": "eng_design", "round_id": "2026-09", "respondent_pk": "a", "value": 3},
        {"project_pk": "p", "ratee_pk": "r", "question_key": "eng_design", "round_id": "2026-09", "respondent_pk": "b", "value": 1},
        {"project_pk": "p", "ratee_pk": "r", "question_key": "eng_design", "round_id": "2026-10", "respondent_pk": "a", "value": 2},
        {"project_pk": "p", "ratee_pk": "r", "question_key": "eng_design", "round_id": "2026-11", "respondent_pk": "c", "value": None},
    ]
    assert semester_rating_means(rows) == {
        ("p", "r", "eng_design"): RatingMean(2.0, 2, 2, ("2026-09", "2026-10"))
    }


def test_semester_mean_weights_rounds_equally_not_by_response_count():
    rows = [
        {"project_pk": "p", "ratee_pk": "r", "question_key": "q", "round_id": "a", "respondent_pk": "one", "value": 1},
        *[{"project_pk": "p", "ratee_pk": "r", "question_key": "q", "round_id": "b", "respondent_pk": f"many-{i}", "value": 3} for i in range(3)],
        {"project_pk": "p", "ratee_pk": "r", "question_key": "all_na", "round_id": "c", "respondent_pk": "na", "value": None},
    ]
    result = semester_rating_means(rows)
    assert result[("p", "r", "q")] == RatingMean(2.0, 4, 2, ("a", "b"))
    assert result == {("p", "r", "q"): result[("p", "r", "q")]}


def test_semester_rating_means_omits_all_na():
    row = {"project_pk": "p", "ratee_pk": "r", "question_key": "q", "round_id": "round", "respondent_pk": "a", "value": None}
    assert semester_rating_means([row]) == {}


def test_survey_export_fingerprint_is_order_independent_and_retries_reject_conflicts():
    rounds = [{"roundId": "2026-11", "month": "2026-11"}]
    answers = [{"roundId": "2026-11", "responseId": "r", "questionKey": "q", "value": 2}]
    fingerprint = survey_export_source_version("v1", rounds, answers)
    assert survey_export_source_version("v1", list(reversed(rounds)), list(reversed(answers))) == fingerprint
    proof = SimpleNamespace(row_counts={"survey_rounds": 1, "survey_answers": 1}, source_version=fingerprint)
    assert immutable_survey_retry_counts(proof, proof.row_counts, fingerprint) == proof.row_counts
    with pytest.raises(ValueError, match="immutable export proof"):
        immutable_survey_retry_counts(proof, {"survey_rounds": 0, "survey_answers": 0}, fingerprint)
    with pytest.raises(ValueError, match="immutable export proof"):
        immutable_survey_retry_counts(proof, proof.row_counts, "different-version")


def test_survey_source_metadata_counts_na_without_answer_attribution():
    class Context:
        run_id = "metadata-test"
        def __init__(self):
            self.metadata = None
        def add_output_metadata(self, metadata):
            self.metadata = metadata

    class Client:
        def __init__(self, responses):
            self.responses = responses
        def get_survey_responses(self, *_):
            rounds = [] if not self.responses else [{"roundId": "r"}]
            return {"surveyVersion": "v1", "rounds": rounds, "responses": self.responses}

    # A truly empty successful export reports zero; no answer IDs or values enter metadata.
    for responses, expected in [([], 0), ([{"roundId": "r", "value": None}, {"roundId": "r", "value": 2}], 1)]:
        context = Context()
        survey_responses.op.compute_fn.decorated_fn(
            context, ProjectSourcesConfig(season_type="FALL", season_year=2026),
            Client(responses))
        assert context.metadata["answers"] == len(responses)
        assert context.metadata["na_answers"] == expected
        assert "responses" not in context.metadata
