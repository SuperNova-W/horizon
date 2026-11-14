from datetime import datetime, timezone

import pytest

from pipeline.commit_log_parser import parse_commit_log, require_complete_commit_history


def test_parse_numstat_binary_empty_commit_and_coauthor_trailers():
    one, two, three = (ch * 40 for ch in "abc")
    log = (
        f"\x1e{one}\x1f\x1fA Author\x1fa@example.test\x1f1790000000\x1fCommitter\x1fc@example.test\x1f1790000001\x1fAdd files\x1f"
        "Alice <alice@example.test>\x1dBob <bob@example.test>\x1dRenamed Alice <alice@example.test>\x1dnot a trailer\n"
        "2\t1\tsrc/main.py\n-\t-\tassets/image.png\n"
        f"\x1e{two}\x1f{one}\x1fA Author\x1fa@example.test\x1f1790000000\x1fCommitter\x1fc@example.test\x1f1790000001\x1fEmpty commit\x1f\n"
        f"\x1e{three}\x1f{two}\x1fB Author\x1fb@example.test\x1f1790000000\x1fCommitter\x1fc@example.test\x1f1790000001\x1fMalformed trailer\x1f<broken>\n"
    )
    commits = parse_commit_log(log)
    assert len(commits) == 3
    assert (commits[0].files_changed, commits[0].lines_added, commits[0].lines_deleted) == (2, 2, 1)
    assert (commits[0].eligible_lines_added, commits[0].eligible_lines_deleted) == (2, 1)
    assert [row.email for row in commits[0].coauthors] == ["alice@example.test", "bob@example.test"]
    assert commits[0].malformed_trailers == 1
    assert commits[0].duplicate_coauthors == 1
    assert commits[0].coauthors[0].name == "Alice"
    assert commits[1].files_changed == commits[1].lines_added == commits[1].lines_deleted == 0
    assert commits[2].malformed_trailers == 1
    assert commits[1].authored_at == datetime.fromtimestamp(1790000000, timezone.utc)


def test_parse_commit_log_fails_closed_on_malformed_numstat():
    sha = "a" * 40
    with pytest.raises(ValueError, match="malformed numstat"):
        parse_commit_log(f"\x1e{sha}\x1f\x1fA\fa@x\f1\fC\fc@x\f1\fs\f\ninvalid\n".replace("\f", "\x1f"))


def test_nonempty_capture_rejects_empty_commit_history_but_empty_parser_stays_pure():
    assert parse_commit_log("") == []
    with pytest.raises(ValueError, match="no non-merge commit history"):
        require_complete_commit_history("", [], files_captured=1)
    require_complete_commit_history("", [], files_captured=0)
