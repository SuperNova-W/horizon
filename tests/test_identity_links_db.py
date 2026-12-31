"""Commit authors a person links by hand (scripts/identities.py)."""
import os

import pytest
from psycopg import connect

from pipeline.storage import PostgresResource
from scripts import identities


@pytest.mark.skipif(not os.environ.get("HORIZON_TEST_DATABASE_URL"), reason="requires local Postgres 16")
def test_links_need_a_real_commit_and_one_member_and_can_be_removed():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    store = PostgresResource(database_url=url)
    store.ensure_schema()
    with connect(url) as db, db.transaction(force_rollback=True):
        db.execute("""INSERT INTO horizon_gt_features.member_roster_snapshot
            (run_id,authentik_user_pk,username,email,display_name,is_active,retrieved_at,source_name)
            VALUES ('links','links-pk','links-user','links@example.test','Links User',TRUE,now(),'fixture')""")
        with pytest.raises(ValueError, match="No commit uses"):
            identities.link(db, "nick@example.test", "links-user", "yash")
        db.execute("""INSERT INTO horizon_gt_features.git_commits
            (organization,repository,commit_sha,parent_shas,author_name,author_email,identity_resolution,authored_at,
             committer_name,committer_email,committed_at,subject,files_changed,lines_added,lines_deleted,
             eligible_lines_added,eligible_lines_deleted,on_default_branch,first_seen_run_id,last_seen_run_id)
            VALUES ('links','repo',%s,'{}','Nick','Nick@example.test','unmatched',now(),'Nick','n@example.test',now(),
                    'work',1,1,0,1,0,TRUE,'links','links')""", ("e" * 40,))
        with pytest.raises(ValueError, match="No single member"):
            identities.link(db, "nick@example.test", "nobody", "yash")
        assert identities.link(db, " NICK@example.test", "Links-User", "yash").startswith("nick@example.test -> Links User")
        assert db.execute("SELECT authentik_user_pk,set_by FROM horizon_gt_features.git_identity_links").fetchall() == [("links-pk", "yash")]
        identities.report(db)  # the queries run on the real schema
        assert identities.unlink(db, "nick@example.test") == "Link removed."
    assert store.read_identity_links() == {}
