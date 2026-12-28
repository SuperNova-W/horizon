"""Import current season SOW files into the private Horizon database table."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import psycopg

from pipeline.authentik_roster import SOW_CONTENT_TYPES
from pipeline.config import get_pipeline_settings


def upload(folder: Path, mapping_path: Path, season_type: str, season_year: int, database_url: str) -> list[str]:
    mapping = json.loads(mapping_path.read_text(encoding="utf-8"))
    if not isinstance(mapping, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in mapping.items()):
        raise ValueError("Map file must map Gitea org names to file names.")
    summary = []
    with psycopg.connect(database_url, connect_timeout=10) as connection:
        for org, filename in sorted(mapping.items()):
            path = folder / filename
            if not path.is_file():
                raise ValueError(f"Mapped SOW is missing: {filename}")
            content_type = SOW_CONTENT_TYPES.get(path.suffix.lower())
            if content_type is None:
                raise ValueError(f"SOW {filename} must be a PDF or DOCX.")
            content = path.read_bytes()
            if len(content) > 15 * 1024 * 1024:
                raise ValueError(f"SOW {filename} exceeds the 15 MiB size limit.")
            digest = hashlib.sha256(content).hexdigest()
            existing = connection.execute("""SELECT sha256 FROM horizon_projects.sow_files
                WHERE season_type=%s AND season_year=%s AND gitea_org=%s""", (season_type, season_year, org)).fetchone()
            if existing and existing[0] == digest:
                summary.append(f"{org}: unchanged")
                continue
            connection.execute("""INSERT INTO horizon_projects.sow_files
                (season_type, season_year, gitea_org, project_name, file_name, content_type, sha256, content)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (season_type, season_year, gitea_org) DO UPDATE SET
                    project_name=EXCLUDED.project_name, file_name=EXCLUDED.file_name,
                    content_type=EXCLUDED.content_type, sha256=EXCLUDED.sha256,
                    uploaded_at=now(), content=EXCLUDED.content""",
                (season_type, season_year, org, None, path.name, content_type, digest, content))
            summary.append(f"{org}: {'replaced' if existing else 'inserted'}")
    return summary


def main() -> int:
    settings = get_pipeline_settings()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path, help="Folder containing SOW files")
    parser.add_argument("--map", dest="mapping", type=Path, help="JSON org-to-file map (default: <folder>/sow_map.json)")
    parser.add_argument("--season-type", choices=("FALL", "SPRING"), default=settings.season_type)
    parser.add_argument("--season-year", type=int, default=settings.season_year)
    args = parser.parse_args()
    database_url = (settings.database_url or "").strip()
    if not database_url:
        parser.error("Set HORIZON_DATABASE_URL.")
    mapping = args.mapping or args.folder / "sow_map.json"
    try:
        for line in upload(args.folder, mapping, args.season_type, args.season_year, database_url):
            print(line)
    except Exception as error:
        print(f"SOW upload failed ({type(error).__name__}).")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
