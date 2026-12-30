"""Capture pgoutput and independently observed SQL cuts from a private cluster."""
from __future__ import annotations

import argparse
from bisect import bisect_right
from contextlib import contextmanager
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

import psycopg
from psycopg import sql

from pgoutput import decode, need, Transaction
from verify import array, fields, integer, _object, _invalid_number, _read, MAX_INPUT

HERE = Path(__file__).resolve().parent
BIN = HERE.parent / ".venv" / "pg" / "bin"
SOURCE = "postgres"
NAMES = ("good", "bad", "alternate", "baseline")


@contextmanager
def private_environment(path):
    # No hostaddr, service definition, password file or client options from
    # the invoking shell may influence libpq or the isolated server.
    saved = os.environ.copy()
    try:
        os.environ.clear()
        os.environ.update(PATH="/usr/bin:/bin", LC_ALL="C", HOME=path, TZ="UTC",
                          PGPASSFILE=f"{path}/no-password-file")
        yield
    finally:
        os.environ.clear()
        os.environ.update(saved)


@contextmanager
def cluster():
    """All databases, WAL, client sessions and socket files live in a fresh directory."""
    need(os.geteuid() != 0, "initdb needs an unprivileged user")
    with TemporaryDirectory(prefix="cdc-", dir="/tmp") as path, private_environment(path):
        data = Path(path) / "data"

        def run(cmd, *args):
            return subprocess.run([BIN / cmd, *args], cwd=path, check=True, text=True,
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT).stdout

        need(run("postgres", "--version").strip() == "postgres (PostgreSQL) 16.16",
             "expected the pinned PostgreSQL build")
        run("initdb", "-D", data, "-U", "cdc", "--auth-local=trust", "--auth-host=reject",
            "--no-locale", "--encoding=UTF8", "--no-sync", "--no-instructions")
        with (data / "postgresql.conf").open("a") as config:
            config.write(f"""
listen_addresses = ''
unix_socket_directories = '{path}'
unix_socket_permissions = 0700
wal_level = logical
autovacuum = off
shared_buffers = '16MB'
""")

        def connect(database):
            conn = psycopg.connect(host=path, port=5432, user="cdc", dbname=database,
                                   autocommit=True, connect_timeout=5, sslmode="disable",
                                   gssencmode="disable")
            need(conn.info.server_version == 160016, "wrong server")
            return conn

        try:
            run("pg_ctl", "-D", data, "-l", f"{path}/log", "-w", "start")
            yield connect
        finally:
            if (data / "postmaster.pid").exists():
                run("pg_ctl", "-D", data, "-m", "fast", "-w", "stop")


def source_rows(conn):
    return conn.execute("SELECT * FROM inventory ORDER BY tenant, sku").fetchall()


def setup(conn, initial):
    conn.execute("""
        CREATE TABLE inventory (
            tenant integer CHECK (tenant >= 0),
            sku integer CHECK (sku BETWEEN 0 AND 65535),
            units bigint NOT NULL CHECK (units >= 0),
            PRIMARY KEY (tenant, sku)
        );
        ALTER TABLE inventory REPLICA IDENTITY FULL;
        CREATE PUBLICATION inventory_pub FOR TABLE inventory;
    """)
    with conn.transaction(), conn.cursor() as cur:
        cur.executemany("INSERT INTO inventory VALUES (%s, %s, %s)", initial)
    # The source stays quiescent while we create the slots and take the snapshot.
    origins = {}
    for name in NAMES:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(f"sink_{name}")))
        raw = conn.execute("SELECT lsn FROM pg_create_logical_replication_slot(%s, 'pgoutput')",
                           (name,)).fetchone()[0]
        origins[name] = lsn(raw)
    return origins, source_rows(conn)


def execute(conn, op, tenant, sku, *args):
    if op == "add" and len(args) == 1:
        result = conn.execute("UPDATE inventory SET units = units + %s WHERE tenant=%s AND sku=%s",
                              (*args, tenant, sku))
    elif op == "move" and len(args) == 2:
        result = conn.execute("UPDATE inventory SET tenant=%s, sku=%s WHERE tenant=%s AND sku=%s",
                              (*args, tenant, sku))
    elif op == "drop" and not args:
        result = conn.execute("DELETE FROM inventory WHERE tenant=%s AND sku=%s", (tenant, sku))
    elif op == "put" and len(args) == 1:
        result = conn.execute("INSERT INTO inventory VALUES (%s, %s, %s)", (tenant, sku, *args))
    else:
        raise ValueError(f"unknown or malformed operation {op!r}")
    need(result.rowcount == 1, "operation did not affect exactly one row")


def run_workload(conn, batches):
    # Entirely rolled-back changes must be absent from the publication.
    initial = source_rows(conn)
    with conn.transaction(force_rollback=True):
        conn.execute("DELETE FROM inventory")
    need(source_rows(conn) == initial, "rollback did not restore source")
    snapshots = []
    for batch in batches:
        need(batch, "empty transaction")
        with conn.transaction():
            xid = conn.execute("SELECT pg_current_xact_id()::xid::text").fetchone()[0]
            for op in batch:
                execute(conn, *op)
        rows = source_rows(conn)
        need(len(rows) <= 16, "at most 16 rows in a source snapshot")
        snapshots.append((int(xid), rows))
    return snapshots


def lsn(value):
    hi, lo = value.split("/")
    return (int(hi, 16) << 32) | int(lo, 16)


def pg_lsn(pos):
    return f"{pos >> 32:X}/{pos & 0xffffffff:X}"


def read_stream(conn, name, *, until=None, ack=False) -> list[Transaction]:
    function = ("pg_logical_slot_get_binary_changes" if ack else
                "pg_logical_slot_peek_binary_changes")
    rows = conn.execute(
        f"SELECT data FROM {function}(%s, %s::pg_lsn, NULL,"
        " 'proto_version', '1', 'publication_names', 'inventory_pub')",
        (name, None if until is None else pg_lsn(until)))
    return decode(data for data, in rows)


def confirmed(conn, name, ends):
    pos = conn.execute("SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name=%s",
                       (name,)).fetchone()[0]
    return bisect_right(ends, lsn(pos))


def key(row):
    return (row[0] << 16) | row[1]


def bootstrap(conn, initial, origin):
    conn.execute("""
        CREATE TABLE materialized (id bigint PRIMARY KEY, units bigint NOT NULL);
        CREATE TABLE checkpoint (singleton boolean PRIMARY KEY CHECK (singleton),
                                 frontier pg_lsn NOT NULL);
        CREATE TABLE writes (operation text NOT NULL);
        CREATE FUNCTION touched() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO writes VALUES (TG_TABLE_NAME || ':' || TG_OP);
                RETURN NULL;
            END;
        $$;
        CREATE TRIGGER count_data AFTER INSERT OR UPDATE OR DELETE ON materialized
            FOR EACH ROW EXECUTE FUNCTION touched();
        CREATE TRIGGER count_progress AFTER INSERT OR UPDATE OR DELETE ON checkpoint
            FOR EACH ROW EXECUTE FUNCTION touched();
    """)
    with conn.transaction(), conn.cursor() as cur:
        cur.executemany("INSERT INTO materialized VALUES (%s, %s)",
                        [(key(row), row[2]) for row in initial])
        cur.execute("INSERT INTO checkpoint VALUES (true, %s::pg_lsn)", (pg_lsn(origin),))


def apply(conn, tx, guarded):
    """One SQL sink transaction per decoded commit. Only the guard differs in bad."""
    with conn.transaction():
        previous = conn.execute("SELECT frontier FROM checkpoint FOR UPDATE").fetchone()[0]
        if guarded and tx.end <= lsn(previous):
            return
        for old, new in tx.changes:
            if old is not None and (new is None or key(old) != key(new)):
                conn.execute("DELETE FROM materialized WHERE id=%s", (key(old),))
            if new is not None:
                conn.execute("INSERT INTO materialized VALUES (%s, %s) "
                             "ON CONFLICT (id) DO UPDATE SET units = EXCLUDED.units",
                             (key(new), new[2]))
        conn.execute("UPDATE checkpoint SET frontier=greatest(frontier,%s::pg_lsn)",
                     (pg_lsn(tx.end),))


def observe(conn, ranks):
    # Separate reader. One committed snapshot for the rows, frontier and trigger effects.
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        progress = conn.execute("SELECT frontier FROM checkpoint").fetchone()[0]
        rows = conn.execute("SELECT * FROM materialized ORDER BY id").fetchall()
        count = conn.execute("SELECT count(*) FROM writes").fetchone()[0]
    return dict(cursor=ranks[lsn(progress)], rows=rows), count


def record(connect, name, origin, initial, snapshots, plan):
    with connect(SOURCE) as conn:
        stream = read_stream(conn, name)
    need([tx.xid for tx in stream] == [xid for xid, _ in snapshots], "commit/XID mismatch")
    need(stream[0].end > origin, "commit before origin")
    ends = [tx.end for tx in stream]
    ranks = {position: i for i, position in enumerate([origin] + ends)}
    commits = [dict(changes=[dict(old=old, new=new) for old, new in tx.changes], source=rows)
               for tx, (_, rows) in zip(stream, snapshots, strict=True)]
    target = f"sink_{name}"
    with connect(target) as sink, connect(target) as observer:
        bootstrap(sink, initial, origin)
        first, count = observe(observer, ranks)
    sessions = []
    for through, ack in plan:
        # Closing all three sessions without acknowledgement leaves the slot intact.
        with connect(SOURCE) as conn, connect(target) as sink, connect(target) as observer:
            start = confirmed(conn, name, ends)
            until = ends[through - 1]
            batch = read_stream(conn, name, until=until)
            need(batch == stream[start:through], "redelivery differed from the decoded stream")
            deliveries = []
            for tx in batch:
                apply(sink, tx, guarded=name != "bad")
                cut, new_count = observe(observer, ranks)
                need(len(cut["rows"]) <= 16, "at most 16 rows in a sink cut")
                deliveries.append(dict(commit=ranks[tx.end], cut=cut, writes=new_count-count))
                count = new_count
            if ack:
                consumed = read_stream(conn, name, until=until, ack=True)
                need(consumed == batch, "acknowledged a different batch")
            stop = confirmed(conn, name, ends)
            need(stop == (through if ack else start), "unexpected slot acknowledgement")
            sessions.append(dict(start=start, confirmed=stop, deliveries=deliveries))
    return dict(format="pgoutput-inventory-v1", initial=initial, bootstrap=first,
                commits=commits, sessions=sessions)


def validate_workload(workload):
    fields(workload, "initial", "transactions")
    for a in array(workload["initial"], 0, 16):
        tenant, sku, units = array(a, 3, 3)
        integer(tenant, 0, 2**31 - 1)
        integer(sku, 0, 65535)
        integer(units)
    changes = 0
    for tx in array(workload["transactions"], 3, 12):
        for item in array(tx, 1, 48):
            op, tenant, sku, *args = array(item, 3, 5)
            integer(tenant, 0, 2**31 - 1)
            integer(sku, 0, 65535)
            if op == "move":
                a, b = array(args, 2, 2)
                integer(a, 0, 2**31 - 1)
                integer(b, 0, 65535)
            elif op in ("add", "put"):
                value, = array(args, 1, 1)
                integer(value, -(2**63) if op == "add" else 0)
            else:
                need(op == "drop" and not args, "invalid operation")
            changes += 1
    need(changes <= 48, "maximum 48 changes")


def capture(workload, restart_after=2):
    validate_workload(workload)
    n = len(workload["transactions"])
    need(2 <= restart_after < n, "choose a restart after 2..n-1 commits")
    retry = [(restart_after, False), (n, True)]
    plans = dict(good=retry, bad=retry, alternate=[(1, True), (n, False), (n, True)],
                 baseline=[(n, True)])
    with cluster() as connect:
        with connect(SOURCE) as conn:
            origins, initial = setup(conn, workload["initial"])
            snapshots = run_workload(conn, workload["transactions"])
        return {name: record(connect, name, origins[name], initial, snapshots, plan)
                for name, plan in plans.items()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--workload", type=Path, default=HERE / "workload.json")
    parser.add_argument("--restart-after", type=int, default=2)
    args = parser.parse_args()
    args.out.mkdir(exist_ok=True, parents=True)
    need(not any(args.out.iterdir()), "output directory must be empty")
    workload = json.loads(_read(args.workload, MAX_INPUT).decode("utf-8"), object_pairs_hook=_object,
                          parse_float=_invalid_number, parse_constant=_invalid_number)
    records = capture(workload, args.restart_after)
    for name, doc in records.items():
        with (args.out / f"{name}.json").open("x") as handle:
            handle.write(json.dumps(doc, indent=2) + "\n")


if __name__ == "__main__":
    main()
