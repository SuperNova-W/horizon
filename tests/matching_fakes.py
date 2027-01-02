"""In-memory fakes for the T5.4 ``sow_task_matches`` asset: Postgres, judgment cache and model."""
import json
from datetime import datetime, timezone
from types import SimpleNamespace

from pipeline.projects import assets

AS_OF = datetime(2026, 12, 14, tzinfo=timezone.utc)
RUN = assets.ProjectRun("run-1", "FALL", 2026, AS_OF, {"org/a": "src-a", "org/b": "src-b"}, "running")


def task(pk, key, **extra):
    return {"task_id": f"{pk}-{key}", "project_pk": pk, "task_key": key, "title": key, "description": "d",
            "acceptance_criteria": "c", "due_date": None, "assignee_pks": [], "breakdown_id": f"b-{pk}", **extra}


def pr(repo, number, *, merged=True, **extra):
    return {"organization": "org", "repository": repo, "number": number, "title": f"PR {number}", "body": "",
            "state": "closed" if merged else "open", "merged": merged, "merged_at": AS_OF if merged else None,
            "created_at": AS_OF, "author_pk": None, "url": "", "as_of": AS_OF, "commit_messages": [], **extra}


class _Connection:
    def __init__(self, db): self.db = db
    def __enter__(self): return self
    def __exit__(self, *exc): return False

    def execute(self, sql, params=None):
        text = sql.lstrip()
        if text.startswith("DELETE FROM horizon_projects.sow_task_matches"):
            self.db.matches = []
        elif text.startswith("INSERT INTO horizon_projects.sow_task_matches"):
            self.db.matches.append(params)
        rows = self.db.matches
        return SimpleNamespace(fetchone=lambda: (len(rows), len({r[1] for r in rows})), fetchall=lambda: [])


class Postgres:
    """Match rows (replaced per run) and a judgment cache that persists across runs."""

    def __init__(self):
        self.matches, self.judgments = [], {}
    def connect(self): return _Connection(self)


def commit(repo, sha, *, subject=None, author_pk=None):
    return {"organization": "org", "repository": repo, "sha": sha, "subject": subject or f"commit {sha}",
            "author_pk": author_pk, "committed_at": AS_OF, "files_changed": 1, "lines_added": 120, "lines_deleted": 0}


def install(monkeypatch, tasks, prs, commits=None):
    """Route the asset's SQL reads to ``tasks``/``prs``/``commits`` (mutable) and its cache to
    ``Postgres.judgments``."""
    commits = {} if commits is None else commits
    monkeypatch.setattr(assets, "_selected_tasks", lambda connection, run: list(tasks))
    monkeypatch.setattr(assets, "_candidate_prs", lambda connection, run, pk: list(prs.get(pk, [])))
    monkeypatch.setattr(assets, "_candidate_commits", lambda connection, run, pk: list(commits.get(pk, [])))
    monkeypatch.setattr(assets, "_lock_project_run", lambda connection, run: None)

    def load(connection, version, evidence):
        return {key[2:]: dict(value) for key, value in connection.db.judgments.items()
                if key[:2] == version and (key[2], key[3]) in evidence}

    def store(connection, version, judgments, *, requested_model, run_id):
        for key, value in judgments.items():
            connection.db.judgments.setdefault((*version, *key), {**value, "requested_model": requested_model,
                                                                  "judged_run_id": run_id})
    monkeypatch.setattr(assets, "_load_judgments", load)
    monkeypatch.setattr(assets, "_store_judgments", store)
    sleeps = []
    monkeypatch.setattr(assets, "_sleep", sleeps.append)
    return sleeps


class Client:
    """Answers ``messages.create`` from a script: an exception, "truncate", "malformed", or an answer.

    An answer links every (task, PR) pair for which ``rule(task, pr)`` returns a confidence.
    """

    def __init__(self, script=(), *, rule=None, commit_rule=None, answered_model=None, proof=None):
        self.script, self.calls, self.proof_calls, self.proof = list(script), [], [], proof
        self.rule = rule or (lambda task, pr: "high")
        self.commit_rule = commit_rule or (lambda task, commit: None)
        self.answered_model = answered_model
    @property
    def messages(self): return self
    def require_model(self): return "m"
    def client(self): return self

    def create(self, **kwargs):
        payload = json.loads(kwargs["messages"][0]["content"])
        if kwargs["tools"][0]["name"] == "sow_proof":
            return self._prove(payload)
        if kwargs["tools"][0]["name"] == "project_note":  # no note: these tests are about matching
            return SimpleNamespace(stop_reason="tool_use", content=[], model=self.answered_model)
        self.calls.append(payload)
        step = self.script.pop(0) if self.script else "answer"
        if isinstance(step, Exception):
            raise step
        if step == "truncate":
            return SimpleNamespace(stop_reason="max_tokens", content=[], model=self.answered_model)
        tool = kwargs["tools"][0]["name"]
        if step == "malformed":
            block = SimpleNamespace(type="tool_use", name=tool, input={"matches": "nope"})
            return SimpleNamespace(stop_reason="tool_use", content=[block], model=self.answered_model)
        if tool == "sow_commit_match":
            matches = [{"task_key": t["task_key"], "commit_id": c["commit_id"], "confidence": confidence,
                        "reason": f"{t['task_key']} fits {c['subject']}"}
                       for t in payload["tasks"] for c in payload["commits"]
                       for confidence in [self.commit_rule(t, c)] if confidence]
            block = SimpleNamespace(type="tool_use", name=tool, input={"matches": matches})
            return SimpleNamespace(stop_reason="tool_use", content=[block], model=self.answered_model)
        matches = [{"task_key": t["task_key"], "pr_number": p["number"], "repository": p["repository"],
                    "confidence": confidence, "reason": f"{t['task_key']} fits PR {p['number']}"}
                   for t in payload["tasks"] for p in payload["pull_requests"]
                   for confidence in [self.rule(t, p)] if confidence]
        completion = [{"task_key": t["task_key"], "completion": "done", "rationale": "model says done"}
                      for t in payload["tasks"]]
        block = SimpleNamespace(type="tool_use", name="sow_match", input={"matches": matches, "completion": completion})
        return SimpleNamespace(stop_reason="tool_use", content=[block], model=self.answered_model)

    def _prove(self, payload):
        """The task-by-task check. By default it agrees with ``rule``/``commit_rule`` and quotes the title."""
        self.proof_calls.append(payload)
        verdicts = []
        for t in payload["tasks"]:
            found = {e["item"]: self.commit_rule(t, e) if e["kind"] == "commit" else self.rule(t, e)
                     for e in payload["evidence"]}
            proofs = [{"item": e["item"], "quote": e.get("title") or e["subject"],
                       "reason": f"{t['task_key']} fits " + (e["subject"] if e["kind"] == "commit" else f"PR {e['number']}")}
                      for e in payload["evidence"] if found[e["item"]] == "high"]
            verdicts.append({"task_key": t["task_key"], "proofs": proofs,
                             "verdict": "proven" if proofs else "partly" if any(found.values()) else "none"})
        answer = {"verdicts": verdicts} if self.proof is None else self.proof(payload)
        block = SimpleNamespace(type="tool_use", name="sow_proof", input=answer)
        return SimpleNamespace(stop_reason="tool_use", content=[block], model=self.answered_model)

    def judged(self, index=-1):
        """(task keys, PR numbers) sent in one call."""
        call = self.calls[index]
        return [t["task_key"] for t in call["tasks"]], [p["number"] for p in call.get("pull_requests", [])]


def run(client, postgres, project_run=RUN):
    metadata = {}
    context = SimpleNamespace(run=SimpleNamespace(run_id=project_run.run_id), add_output_metadata=metadata.update,
                              log=SimpleNamespace(warning=lambda message: None))
    result = assets.sow_task_matches.op.compute_fn.decorated_fn(context, project_run, {}, client, postgres)
    return result, {key: getattr(value, "value", value) for key, value in metadata.items()}


def links(result):
    return sorted((m["task_id"], m["organization"], m["repository"], m["pr_number"], m["confidence"], m["reason"])
                  for m in result["validated_matches"])
