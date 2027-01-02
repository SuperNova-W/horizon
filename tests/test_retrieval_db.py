"""Stored embeddings and repository documents."""
import os
from uuid import uuid4

import pytest

from pipeline.database_target_guard import validate_local_test_database
from pipeline.projects import retrieval
from pipeline.storage import PostgresResource

pytestmark = pytest.mark.skipif(not os.environ.get("HORIZON_TEST_DATABASE_URL"), reason="needs a disposable Postgres")


@pytest.fixture
def store():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    validate_local_test_database(url)
    resource = PostgresResource(database_url=url)
    resource.ensure_schema()
    return resource


class _Embedder:
    def __init__(self, fail_after=None):
        self.sent, self.fail_after = [], fail_after

    def embed(self, model, texts, *, on_batch):
        for index, text in enumerate(texts):
            if self.fail_after == index:
                raise RuntimeError("spent")
            self.sent.append(text)
            on_batch([index], [[0.5, float(len(text))]])


def test_only_new_text_is_embedded_and_finished_batches_survive_a_failure(store):
    texts = [f"{uuid4()} {i}" for i in range(3)]
    found, warning = retrieval.embed(store.connect, _Embedder(fail_after=1), "m", texts)
    assert len(found) == 1 and "2 texts wanted" in warning
    second = _Embedder()
    found, warning = retrieval.embed(store.connect, second, "m", texts)
    assert len(found) == 3 and len(second.sent) == 2 and warning == ""
    assert found[retrieval.text_key(texts[0])] == [0.5, float(len(texts[0]))]
    other = _Embedder()
    retrieval.embed(store.connect, other, "another-model", texts)
    assert len(other.sent) == 3


def test_documents_follow_the_repository(store):
    org = f"org-{uuid4()}"

    def rows():
        with store.connect() as connection:
            return {r[0]: r[1:] for r in connection.execute("""SELECT path,content,retrieved_at
                FROM horizon_gt_features.repository_documents WHERE organization=%s""", (org,)).fetchall()}
    store.write_repository_documents("r1", org, "app", [("README.md", "one"), ("old.md", "x")])
    first = rows()
    store.write_repository_documents("r2", org, "app", [("README.md", "one"), ("new.md", "y")])
    second = rows()
    assert set(second) == {"README.md", "new.md"} and second["README.md"] == first["README.md"]
    store.write_repository_documents("r3", org, "app", [("README.md", "two")])
    assert rows()["README.md"][0] == "two" and rows()["README.md"][1] > first["README.md"][1]
