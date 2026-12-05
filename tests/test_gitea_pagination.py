import httpx
import pytest

from pipeline.resources import GiteaClient, GiteaError


def test_paginated_gitea_list_requires_and_reads_every_page():
    def handler(request: httpx.Request) -> httpx.Response:
        page = request.url.params["page"]
        if page == "1":
            return httpx.Response(
                200,
                json=[{"id": 1}, {"id": 2}],
                headers={
                    "X-Total-Count": "3",
                    "X-Page": "1",
                    "Link": '<https://git.example/api/v1/items?page=2>; rel="next"',
                },
            )
        return httpx.Response(
            200,
            json=[{"id": 3}],
            headers={"X-Total-Count": "3", "X-Page": "2"},
        )

    client = GiteaClient(base_url="https://git.example")
    with httpx.Client(transport=httpx.MockTransport(handler)) as http_client:
        rows = client._get_paginated_list(http_client, "https://git.example/api/v1", "/items")

    assert [row["id"] for row in rows] == [1, 2, 3]


def test_paginated_gitea_list_rejects_a_truncated_snapshot():
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[{"id": 1}], headers={"X-Total-Count": "2"})

    client = GiteaClient(base_url="https://git.example")
    with httpx.Client(transport=httpx.MockTransport(handler)) as http_client:
        with pytest.raises(GiteaError, match="ended after 1 of 2"):
            client._get_paginated_list(
                http_client, "https://git.example/api/v1", "/items"
            )


def test_shared_pagination_uses_safe_http_and_discards_failed_partial_listing(monkeypatch):
    from contextlib import contextmanager
    from pipeline import resources

    calls = []
    class Response:
        status_code = 200
        headers = {"X-Total-Count": "2", "X-Page": "1"}
        def json(self): return [{"id": 1}]

    class Client:
        def get(self, *_args, **_kwargs):
            calls.append("request")
            return Response()

    @contextmanager
    def fake_safe_client(target, **_kwargs):
        calls.append(target)
        yield Client()

    monkeypatch.setattr(resources, "safe_client", fake_safe_client)
    client = GiteaClient(base_url="https://git.example")
    with pytest.raises(GiteaError, match="ended after 1 of 2"):
        client._paginated("/orgs", "organization list")
    assert calls == ["gitea", "request"]
