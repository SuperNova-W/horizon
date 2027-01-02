"""Retrieval for SOW matching: ranking, background, past corrections, and running without embeddings."""
import json

import httpx
import pytest

from matching_fakes import Client, Postgres, commit, install, links, pr, run, task
from pipeline.assets.capture import read_documents
from pipeline.llm import GeminiClient, RateLimitError
from pipeline.projects import assets, retrieval


def _task(key, title, description="", **extra):
    return {**task("p", key), "title": title, "description": description, **extra}


def _vectors(**texts):
    return {retrieval.text_key(text): vector for text, vector in texts.values()}


def test_keywords_find_the_right_part_of_a_large_pull_request():
    big = {"kind": "pull_request", "title": "Replace main with v2", "description": "Merge.",
           "commit_messages": [f"style: tidy button {i}" for i in range(20)] + ["feat: add the chat agent for troubleshooting"]}
    other = {"kind": "commit", "subject": "Add parcel map"}
    index = retrieval.Index([retrieval.evidence_pieces(i) for i in (other, big)], {})
    assert index.rank(retrieval.query_text(_task("T1", "Troubleshooting chat agent"))) == [1]


def test_meaning_finds_evidence_that_shares_no_words():
    chatbot = _task("T1", "Troubleshooting chatbot")
    items = [{"kind": "commit", "subject": "tidy buttons"}, {"kind": "commit", "subject": "assistant on Bedrock"}]
    pieces = [retrieval.evidence_pieces(i) for i in items]
    vectors = _vectors(q=(retrieval.query_text(chatbot), [1, 0]), a=(pieces[0][0], [0, 1]), b=(pieces[1][0], [0.9, 0.1]))
    assert retrieval.Index(pieces, {}).rank(retrieval.query_text(chatbot)) == []
    assert retrieval.Index(pieces, vectors).rank(retrieval.query_text(chatbot))[0] == 1


def test_first_pass_links_are_always_shown_even_when_retrieval_ranks_them_last():
    items = [{"kind": "commit", "subject": f"parcel map part {i}"} for i in range(40)] + [{"kind": "commit", "subject": "zzz"}]
    seen = retrieval.Retriever(items, {"T1": [40]}, [], {})
    mapping = _task("T1", "Parcel map")
    assert 40 in seen.evidence([mapping]) and len(seen.evidence([mapping])) == retrieval.EVIDENCE_PER_TASK + 1
    assert seen.leads(mapping)[0] == 40


def test_background_opens_with_the_readme_and_is_labelled_as_no_evidence():
    chunks = [*retrieval.document_chunks("docs/z.md", "# Parcels\n" + "Parcel map notes. " * 5),
              *retrieval.document_chunks("README.md", "# OARS\n" + "A platform for farmland. " * 5)]
    text = retrieval.background(chunks, [_task("T1", "Parcel map")], {})
    assert "never evidence" in text and "OARS" in text and "Parcel map notes" in text
    assert retrieval.background([], [], {}) == ""


def _lesson(task_id, title, completion="not_done"):
    return {"task_id": task_id, "title": title, "description": "", "acceptance_criteria": "c", "completion": completion,
            "reason": "Automated tests are not user testing."}


def test_a_correction_teaches_similar_tasks_but_never_its_own():
    lessons = [_lesson("p-T1", "User Testing and Feedback"), _lesson("old", "User Testing Sessions"),
               _lesson("far", "Design the database schema")]
    shown = retrieval.lessons_for([_task("T1", "User Testing and Feedback Collection")], lessons, {})
    assert [(s["task"], s["answer"]) for s in shown] == [("User Testing Sessions", "none")]


def _with_context(monkeypatch, lessons=(), documents=()):
    monkeypatch.setattr(assets.retrieval, "load_lessons", lambda connection, as_of: list(lessons))
    monkeypatch.setattr(assets.retrieval, "load_documents", lambda connection, pk, as_of: list(documents))


def test_corrections_and_documents_reach_the_model_without_touching_stored_judgments(monkeypatch):
    install(monkeypatch, [_task("T1", "User Testing and Feedback")], {"p": [pr("a", 1)]})
    postgres, first, later = Postgres(), Client(), Client()
    before = run(first, postgres)[0]
    assert "reviewed_examples" not in first.proof_calls[0]
    _with_context(monkeypatch, [_lesson("old", "User Testing Sessions")], ["title: README.md | text: Farmland platform"])
    assert links(run(later, postgres)[0]) == links(before) and later.calls == [] and later.proof_calls == []
    fresh = Client()
    run(fresh, Postgres())
    assert fresh.proof_calls[0]["reviewed_examples"][0]["why"] == "Automated tests are not user testing."


def test_a_failing_embedding_model_never_fails_the_run(monkeypatch):
    class Broken(Client):
        embedding_model = "embedder"

        def embed(self, model, texts, *, on_batch):
            raise RateLimitError("spent", daily_quota=True)
    install(monkeypatch, [task("p", "T1")], {"p": [pr("a", 1)]}, {"p": [commit("a", "s1")]})
    result, metadata = run(Broken(), Postgres())
    assert links(result) and any("embeddings unavailable (RateLimitError)" in w for w in metadata["model_warnings"])


def _embedder(handler):
    slept = []
    return GeminiClient("k", transport=httpx.MockTransport(handler), sleep=slept.append), slept


def test_embedding_waits_out_a_minute_limit_and_keeps_finished_batches():
    calls = []

    def answer(request):
        size = len(json.loads(request.content)["requests"])
        calls.append(size)
        if len(calls) == 2:
            return httpx.Response(429, json={"error": {"message": "slow down", "details": [
                {"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "50s"}]}})
        return httpx.Response(200, json={"embeddings": [{"values": [1.0]}] * size})
    client, slept = _embedder(answer)
    done = []
    client.embed("m", ["x"] * 150, on_batch=lambda batch, vectors: done.extend(batch))
    assert calls == [100, 50, 50] and done == list(range(150)) and 50 <= slept[0] < 52


def test_embedding_stops_at_the_daily_limit():
    client, slept = _embedder(lambda request: httpx.Response(429, json={"error": {"details": [
        {"@type": "type.googleapis.com/google.rpc.QuotaFailure", "violations": [{"quotaId": "EmbedPerDay"}]}]}}))
    with pytest.raises(RateLimitError):
        client.embed("m", ["x"], on_batch=lambda *_: None)
    assert slept == []


def test_only_prose_documents_inside_the_clone_are_read(tmp_path):
    secret = tmp_path / "outside.md"
    secret.write_text("outside")
    clone = tmp_path / "clone"
    for path, text in {"README.md": "hello", "docs/guide.md": "guide", "node_modules/x/README.md": "no", "LICENSE.md": "no",
                       ".github/notes.md": "no", "app.py": "no", "empty.md": " "}.items():
        (clone / path).parent.mkdir(parents=True, exist_ok=True)
        (clone / path).write_text(text)
    (clone / "link.md").symlink_to(secret)
    paths = [str(p.relative_to(clone)) for p in clone.rglob("*") if p.is_file()]
    assert read_documents(clone, paths) == (("README.md", "hello"), ("docs/guide.md", "guide"))


def test_the_score_separates_generous_from_missed():
    from scripts.corrections import score
    row = {"project": "A", "task_key": "t", "title": "T"}
    lines = score([{**row, "horizon": "done", "person": "not_done"}, {**row, "horizon": "partial", "person": "done"},
                   {**row, "horizon": "done", "person": "done"}, {**row, "horizon": "done", "person": None}])
    assert lines[0] == "A: 1 of 3 right" and "too generous" in lines[1] and "missed" in lines[2]
    assert "Nobody" in score([{**row, "horizon": "done", "person": None}])[0]
