import json
import os

from pipeline.fixture_t26 import run_t26_history_fixture

url = os.environ.get("HORIZON_TEST_DATABASE_URL")
if not url:
    raise SystemExit("Set HORIZON_TEST_DATABASE_URL to the local disposable Postgres URL.")
print(json.dumps(run_t26_history_fixture(url), indent=2))
