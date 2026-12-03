"""A private local Postgres for trying Horizon on a laptop, optionally loaded with a snapshot.

    python scripts/local_stack.py up [SNAPSHOT_DIR]   start it, apply schema.sql, load once; prints the URL
    python scripts/local_stack.py down                stop it

Uses pgserver (Postgres in a pip wheel), so nothing is installed system-wide. Data lives
in ~/.horizon-local/pg (HORIZON_LOCAL_PGDATA overrides it); delete that folder to start over.
A snapshot is a folder of <NN>_<schema>.<table>.csv.gz files plus manifest.json, as written by
an export of a pipeline run. It is loaded into an empty database; a different snapshot than the
one loaded last replaces the local database. Snapshots hold real
member data: keep them outside the repository.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import sys
from pathlib import Path

import pgserver
import psycopg

ROOT = Path(__file__).resolve().parents[1]
PGDATA = Path(os.environ.get("HORIZON_LOCAL_PGDATA", Path.home() / ".horizon-local" / "pg"))
DATABASE = "horizon_local"


def _server(cleanup_mode: str | None = None):
    PGDATA.parent.mkdir(parents=True, exist_ok=True)
    return pgserver.get_server(PGDATA, cleanup_mode=cleanup_mode)


def _load(url: str, snapshot: Path) -> int:
    manifest = json.loads((snapshot / "manifest.json").read_text())
    total = 0
    with psycopg.connect(url) as connection, connection.transaction():
        for item in manifest:
            if not item["rows"]:
                continue
            columns = ", ".join(f'"{column}"' for column in item["columns"])
            with connection.cursor().copy(f"COPY {item['table']} ({columns}) FROM STDIN WITH (FORMAT csv)") as copy, \
                    gzip.open(snapshot / item["file"], "rb") as handle:
                while chunk := handle.read(1 << 20):
                    copy.write(chunk)
            total += item["rows"]
    return total


def _snapshot_id(snapshot: Path | None) -> str | None:
    manifest = snapshot / "manifest.json" if snapshot else None
    return hashlib.sha256(manifest.read_bytes()).hexdigest() if manifest and manifest.is_file() else None


def up(snapshot: Path | None) -> str:
    server = _server()
    marker = PGDATA.parent / "loaded-snapshot.sha256"
    wanted = _snapshot_id(snapshot)
    loaded = marker.read_text().strip() if marker.is_file() else None
    with psycopg.connect(server.get_uri(), autocommit=True) as admin:
        if wanted and wanted != loaded:
            # A different snapshot replaces the local copy; nothing here is the only copy of anything.
            exists = admin.execute("SELECT 1 FROM pg_database WHERE datname = %s", (DATABASE,)).fetchone()
            admin.execute(f"DROP DATABASE IF EXISTS {DATABASE} WITH (FORCE)")
            marker.unlink(missing_ok=True)
            if exists:
                print("a different snapshot was supplied; reloading the local database", file=sys.stderr)
        if not admin.execute("SELECT 1 FROM pg_database WHERE datname = %s", (DATABASE,)).fetchone():
            admin.execute(f"CREATE DATABASE {DATABASE}")
        # The read-only role the Horizon API queries as (schema.sql grants it the horizon_api reads).
        admin.execute("DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'anon') "
                      "THEN CREATE ROLE anon NOLOGIN; END IF; END $$")
    url = server.get_uri(DATABASE)
    schema = (ROOT / "pipeline" / "schema.sql").read_text()
    with psycopg.connect(url, autocommit=True) as connection:
        connection.execute(schema)
        empty = not connection.execute("SELECT count(*) FROM horizon_api.publications").fetchone()[0]
    if snapshot and empty:
        if not (snapshot / "manifest.json").is_file():
            raise SystemExit(f"No snapshot at {snapshot} (expected manifest.json).")
        rows = _load(url, snapshot)
        marker.write_text(wanted or "")
        print(f"loaded {rows} rows from {snapshot.name}", file=sys.stderr)
    elif snapshot:
        print("this snapshot is already loaded", file=sys.stderr)
    return url


def down() -> None:
    if (PGDATA / "PG_VERSION").exists():
        _server("stop").cleanup()


if __name__ == "__main__":
    command = sys.argv[1] if len(sys.argv) > 1 else "up"
    if command == "up":
        print(up(Path(sys.argv[2]).expanduser() if len(sys.argv) > 2 and sys.argv[2] else None))
    elif command == "down":
        down()
    else:
        raise SystemExit(__doc__)
