"""Ordered schema migrations. Append a new entry to `migrations()`; never edit an applied one.

`Db` records the highest applied version in `schema_version` and applies later entries, each in the same
transaction as its version bump, serialized across processes (BEGIN IMMEDIATE on SQLite, an advisory
lock on Postgres).
"""


def migrations() -> List[List[String]]:
    var m = List[List[String]]()

    # 1: base tables
    var v1 = List[String]()
    v1.append(
        "CREATE TABLE IF NOT EXISTS object_state(name TEXT, id TEXT, key TEXT,"
        " value TEXT, PRIMARY KEY(name, id, key))"
    )
    v1.append(
        "CREATE TABLE IF NOT EXISTS step_output(wf TEXT, step INTEGER, name TEXT,"
        " output TEXT, error TEXT, PRIMARY KEY(wf, step))"
    )
    v1.append(
        "CREATE TABLE IF NOT EXISTS workflow_status(id TEXT PRIMARY KEY, name TEXT,"
        " status TEXT, input TEXT, output TEXT, error TEXT, queue TEXT,"
        " priority INTEGER DEFAULT 0, dedup_id TEXT, created_at BIGINT, started_at BIGINT,"
        " updated_at BIGINT, deadline BIGINT, recovery_attempts INTEGER DEFAULT 0,"
        " parent_id TEXT, executor_id TEXT)"
    )
    v1.append(
        "CREATE TABLE IF NOT EXISTS notifications(seq BIGINT PRIMARY KEY,"
        " dest TEXT, topic TEXT, message TEXT, created_at BIGINT)"
    )
    v1.append(
        "CREATE TABLE IF NOT EXISTS workflow_events(wf TEXT, key TEXT, value TEXT,"
        " PRIMARY KEY(wf, key))"
    )
    m.append(v1^)

    # 2: workflow streams
    var v2 = List[String]()
    v2.append(
        "CREATE TABLE IF NOT EXISTS workflow_streams(wf TEXT, key TEXT, seq INTEGER,"
        " value TEXT, closed INTEGER DEFAULT 0, PRIMARY KEY(wf, key, seq))"
    )
    m.append(v2^)

    # 3: application version (executor-version routing)
    var v3 = List[String]()
    v3.append("ALTER TABLE workflow_status ADD COLUMN app_version TEXT")
    m.append(v3^)

    # 4: debouncer
    var v4 = List[String]()
    v4.append(
        "CREATE TABLE IF NOT EXISTS debounces(wf_name TEXT, key TEXT, wf_id TEXT, input TEXT,"
        " first_at BIGINT, fire_at BIGINT, PRIMARY KEY(wf_name, key))"
    )
    m.append(v4^)

    # 5: authenticated identity and roles
    var v5 = List[String]()
    v5.append("ALTER TABLE workflow_status ADD COLUMN auth_user TEXT")
    v5.append("ALTER TABLE workflow_status ADD COLUMN assumed_role TEXT")
    v5.append("ALTER TABLE workflow_status ADD COLUMN auth_roles TEXT")
    m.append(v5^)

    # 6: queue partitions and delayed enqueue
    var v6 = List[String]()
    v6.append("ALTER TABLE workflow_status ADD COLUMN queue_partition_key TEXT")
    v6.append("ALTER TABLE workflow_status ADD COLUMN delay_until BIGINT")
    m.append(v6^)

    # 7: workflow archive log (which finished workflows were copied out, and when they completed)
    var v7 = List[String]()
    v7.append(
        "CREATE TABLE IF NOT EXISTS workflow_archive_log(wf_id TEXT, archive_id TEXT,"
        " completed_at BIGINT, archived_at BIGINT, PRIMARY KEY(wf_id, archive_id))"
    )
    m.append(v7^)
    return m^
