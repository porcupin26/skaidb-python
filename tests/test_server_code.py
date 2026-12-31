import os
from pathlib import Path

import skaidb

ROOT = Path(os.environ.get("SKAIDB_CONFORMANCE", Path(__file__).parents[1] / "conformance"))


def test_server_code():
    for line in (ROOT / "errors.tsv").read_text(encoding="utf8").splitlines():
        code, msg = line.split("\t")
        assert skaidb._server_error(msg).server_code == (None if code == "-" else code), msg


def test_retry_policy():
    for line in (ROOT / "retry.tsv").read_text(encoding="utf8").splitlines():
        mode, text = line.split("\t")
        sql = text.replace("\\n", "\n").replace("<empty>", "")
        change = skaidb._session_statement(sql)
        what = change[0] if change else None
        assert skaidb._resend_safe(sql, what) == (mode == "retry"), sql
        assert skaidb._plain_insert(sql) == (mode == "loader"), sql
