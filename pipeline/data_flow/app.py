"""The data flow page: ``python -m pipeline.data_flow.app``. It only reads Dagster's run history.

The page shows repository names and error messages, so serve it on a private address (docs/data-flow.md).
"""

from __future__ import annotations

import os
from pathlib import Path
from threading import Lock

from starlette.applications import Starlette
from starlette.responses import HTMLResponse, JSONResponse, PlainTextResponse
from starlette.routing import Route

from .data import RunHistory, build_graph, step_names

PAGE = Path(__file__).with_name("page.html")
HEADERS = {"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff", "Referrer-Policy": "no-referrer",
           "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; "
                                      "connect-src 'self'; img-src data:; base-uri 'none'; frame-ancestors 'none'"}


def create_app(definitions, instance, dagster_url: str = "") -> Starlette:
    graph = {**build_graph(definitions), "dagster_url": dagster_url.rstrip("/")}
    history, lock = RunHistory(instance, step_names(definitions)), Lock()

    def page(_request):
        return HTMLResponse(PAGE.read_text(encoding="utf-8"), headers=HEADERS)

    def get_graph(_request):
        return JSONResponse(graph, headers=HEADERS)

    def list_runs(_request):
        with lock:
            return JSONResponse(history.list(), headers=HEADERS)

    def get_run(request):
        with lock:
            run = history.get(request.path_params["run_id"])
        return JSONResponse(run or {"error": "No such run."}, status_code=200 if run else 404, headers=HEADERS)

    return Starlette(routes=[Route("/", page), Route("/api/graph", get_graph), Route("/api/runs", list_runs),
                             Route("/api/runs/{run_id}", get_run),
                             Route("/healthz", lambda _request: PlainTextResponse("ok"))])


def main() -> None:
    import uvicorn
    from dagster import DagsterInstance

    from ..definitions import defs

    with DagsterInstance.get() as instance:
        app = create_app(defs, instance, os.environ.get("HORIZON_DAGSTER_URL", ""))
        uvicorn.run(app, host=os.environ.get("HORIZON_DATA_FLOW_HOST", "127.0.0.1"),
                    port=int(os.environ.get("HORIZON_DATA_FLOW_PORT", "8062")), log_level="warning")


if __name__ == "__main__":
    main()
