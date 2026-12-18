"""Seed one cancelled workflow ('dl2', name 'slowwf', one recorded step) for the CLI and server smoke tests."""
from std.os import getenv
from db import Db
from value import P


def main() raises:
    var d = Db(getenv("DBOS_DATABASE_URL", ""))
    _ = d.execute("DELETE FROM step_output WHERE wf='dl2'", P())
    _ = d.execute("DELETE FROM workflow_status WHERE id='dl2'", P())
    _ = d.execute(
        "INSERT INTO workflow_status(id,name,status,input,created_at,updated_at,executor_id)"
        " VALUES('dl2','slowwf','CANCELLED','',1,1,'local')",
        P(),
    )
    _ = d.execute("INSERT INTO step_output(wf,step,name,output) VALUES('dl2',0,'slow','z')", P())
