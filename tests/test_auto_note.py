"""The background note Horizon drafts for a project that has no hand-written one."""
import json
from types import SimpleNamespace

import pytest
from matching_fakes import Client, Postgres, commit, install, pr, run, task
from pipeline.projects import auto_note

NOTE = {"product": "The team built a parcel viewer.", "practice": "Work lands through pull requests.",
        "outside": "Sponsor meetings.", "terms": [{"term": "OARS", "meaning": "the scorecard the plan calls assessment"}]}


class Noting(Client):
    """Also answers the note call, and keeps the system prompts of the calls that follow it."""

    def __init__(self, note=NOTE, **kwargs):
        super().__init__(**kwargs)
        self.note, self.note_calls, self.systems = note, [], []

    def create(self, **kwargs):
        if kwargs["tools"][0]["name"] != "project_note":
            self.systems.append(kwargs["system"])
            return super().create(**kwargs)
        self.note_calls.append(json.loads(kwargs["messages"][0]["content"]))
        return SimpleNamespace(stop_reason="tool_use", model="m",
                               content=[SimpleNamespace(type="tool_use", name="project_note", input=self.note)])


PRS = [pr("a", n, title=f"Add OARS page {n}") for n in (1, 2, 3)]


def test_a_new_project_gets_a_note_and_a_cached_run_drafts_nothing(monkeypatch):
    install(monkeypatch, [task("p", "T1")], {"p": PRS}, {"p": []})
    postgres, client = Postgres(), Noting()
    run(client, postgres)
    assert len(client.note_calls) == 1 and client.note_calls[0]["pull_request_titles"] == [p["title"] for p in PRS]
    assert client.systems and all("OARS: the scorecard the plan calls assessment" in system for system in client.systems)
    again = Noting()
    run(again, postgres)
    assert again.note_calls == [] and again.calls == []


def test_a_hand_written_note_replaces_the_draft(monkeypatch):
    install(monkeypatch, [task("p", "T1")], {"p": PRS}, {"p": []})
    monkeypatch.setattr("pipeline.projects.assets.load_project_prompts", lambda *_: {"p": "Written by a person."})
    client = Noting()
    run(client, Postgres())
    assert client.note_calls == [] and all("Written by a person." in system for system in client.systems)


def test_a_term_must_occur_in_the_repository():
    terms = [{"term": "OARS", "meaning": "the scorecard"}, {"term": "Zephyr", "meaning": "invented"}]
    text = auto_note.render({**NOTE, "terms": terms}, "Add OARS page")
    assert "OARS" in text and "Zephyr" not in text and "never evidence" in text


@pytest.mark.parametrize("claim", ["PR #39 carries the whole product", "the handoff is done", "added in 9bfb0df",
                                   "merged on 2026-10-02", "proves the design task"])
def test_verdicts_and_references_are_dropped(claim):
    # A hand-written note that named a pull request once made the model credit another project's (2026-12-30).
    text = auto_note.render({**NOTE, "practice": claim, "terms": [*NOTE["terms"], {"term": "page", "meaning": claim}]},
                            "Add OARS page")
    assert claim not in text and "OARS" in text


def test_an_unusable_answer_or_an_empty_repository_means_no_note():
    assert auto_note.render({"terms": "nope"}, "x") == auto_note.render(None, "x") == ""
    assert auto_note.render({**NOTE, "terms": []}, "x") == ""
    client = Noting()
    assert auto_note.draft(client, "m", [task("p", "T1")], [], PRS[:1], [commit("a", "s1")]) == ("", 0)
    assert client.note_calls == []

