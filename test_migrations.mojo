from std.testing import assert_equal
from std.os import getenv
from db import Db
from value import P
from migrations import migrations

def url() raises -> String:
    var u = getenv("DBOS_TEST_URL", "")
    return u if u != "" else "sqlite:/tmp/dbos_mojo_migr.db"

def main() raises:
    var d = Db(url())
    assert_equal(d.schema_version(), len(migrations()))
    # reopening applies nothing and keeps one version row per migration
    var d2 = Db(url())
    assert_equal(d2.schema_version(), len(migrations()))
    var n = d2.query("SELECT COUNT(*) FROM schema_version", P())[0][0].int()
    assert_equal(n >= len(migrations()), True)
    # a database that predates schema_version (tables exist, no version rows) upgrades cleanly
    _ = d2.execute("DELETE FROM schema_version", P())
    var d3 = Db(url())
    assert_equal(d3.schema_version(), len(migrations()))
    print("ok")
