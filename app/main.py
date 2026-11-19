"""
Online enablement of a referential constraint on a legacy SQLite database.

Legacy situation
----------------
``deployments.service_id`` references ``services.id`` but the column was created
WITHOUT a foreign key, so orphan deployments (pointing at deleted / never
existing services) exist. SQLite cannot add an FK to an existing table without
rebuilding it, so this demo enables the constraint *logically* and *online*,
modeled on PostgreSQL's ``NOT VALID`` -> ``VALIDATE CONSTRAINT`` flow:

  state: off  --/validation/start-->  validating  --/validation/finalize-->  enabled

Mechanism
---------
1. /validation/start installs four enforcement triggers and flips the state to
   ``validating`` inside ONE immediate transaction. From that commit on, no
   writer in ANY process can create a new orphan (insert bad deployment,
   re-point a deployment to a missing service, delete/renumber a referenced
   service). Writes that keep the constraint are still accepted, and existing
   orphans can still be fixed. The triggers live in the SQLite schema, so they
   are shared by both service processes and survive restarts.
2. /validation/step scans ``deployments`` in id-ordered batches (cursor kept in
   ``validation_progress``, committed per batch -> crash resumable) and logs
   orphans into ``validation_findings``.
3. /validation/finalize, inside ONE immediate (write-locked) transaction:
   drains the unscanned tail, counts *live* orphans, and only if zero flips the
   state to ``enabled``. Because the write lock is held, no writer on either
   process can interleave between the check and the state flip, and rows
   scanned earlier cannot have become invalid (the triggers forbid it). If
   orphans remain, the state stays ``validating`` and the caller gets the
   current orphan ids; it can be retried after corrections.

Invariants
----------
* From validation start: no new orphans, from any process, ever.
* Corrections interleaved with the scan can only shrink the orphan set; the
  atomic finalize re-checks every row, so nothing slips through.
* ``enabled`` is only ever written in the same transaction as a zero-orphan
  check, and the triggers persist -> after a failure or a restart the database
  can never be in an "enabled but orphans exist" state.
"""

import hashlib
import json
import os
import random
import sqlite3
import time
import uuid
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

DB_PATH = os.environ.get("DB_PATH", "data/app.db")
SERVER_NAME = os.environ.get("SERVER_NAME", "app")

SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS services (
    id   INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL UNIQUE
);
-- NOTE: no FOREIGN KEY on service_id. That is the legacy defect being fixed.
CREATE TABLE IF NOT EXISTS deployments (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    service_id INTEGER NOT NULL,
    note       TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS constraint_state (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    state      TEXT NOT NULL CHECK (state IN ('off', 'validating', 'enabled')),
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS validation_progress (
    id          INTEGER PRIMARY KEY CHECK (id = 1),
    cursor      INTEGER NOT NULL DEFAULT 0,
    scanned     INTEGER NOT NULL DEFAULT 0,
    started_at  TEXT,
    finished_at TEXT
);
CREATE TABLE IF NOT EXISTS validation_findings (
    deployment_id INTEGER PRIMARY KEY,
    service_id    INTEGER NOT NULL,
    found_at      TEXT NOT NULL
);
"""

TRIGGER_DDL = [
    """
    CREATE TRIGGER IF NOT EXISTS trg_deployments_ins_fk
    BEFORE INSERT ON deployments FOR EACH ROW
    WHEN NOT EXISTS (SELECT 1 FROM services WHERE id = NEW.service_id)
    BEGIN
        SELECT RAISE(ABORT, 'FK violation: deployments.service_id has no matching services.id');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_deployments_upd_fk
    BEFORE UPDATE OF service_id ON deployments FOR EACH ROW
    WHEN NOT EXISTS (SELECT 1 FROM services WHERE id = NEW.service_id)
    BEGIN
        SELECT RAISE(ABORT, 'FK violation: deployments.service_id has no matching services.id');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_services_del_fk
    BEFORE DELETE ON services FOR EACH ROW
    WHEN EXISTS (SELECT 1 FROM deployments WHERE service_id = OLD.id)
    BEGIN
        SELECT RAISE(ABORT, 'FK violation: services.id is still referenced by deployments');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_services_upd_fk
    BEFORE UPDATE OF id ON services FOR EACH ROW
    WHEN EXISTS (SELECT 1 FROM deployments WHERE service_id = OLD.id)
    BEGIN
        SELECT RAISE(ABORT, 'FK violation: services.id is still referenced by deployments');
    END
    """,
]

TRIGGER_NAMES = [
    "trg_deployments_ins_fk",
    "trg_deployments_upd_fk",
    "trg_services_del_fk",
    "trg_services_upd_fk",
]


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def utcnow_ms() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def db_directory() -> str:
    return os.path.dirname(os.path.abspath(DB_PATH))


def connect() -> sqlite3.Connection:
    # isolation_level=None -> autocommit; multi-statement sections use
    # explicit BEGIN IMMEDIATE so check-and-act sequences are atomic
    # across both processes sharing the file.
    conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 30000")
    return conn


@contextmanager
def immediate_txn(conn: sqlite3.Connection):
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield
    except Exception:
        conn.execute("ROLLBACK")
        raise
    conn.execute("COMMIT")


def init_db() -> None:
    directory = os.path.dirname(os.path.abspath(DB_PATH))
    os.makedirs(directory, exist_ok=True)
    # Both service processes start at the same moment (docker compose up) and
    # race to create/upgrade the shared file. Switching journal_mode to WAL
    # needs every other process out of the database and can return
    # "database is locked" WITHOUT consulting the busy handler, so retry at
    # the application level.
    for attempt in range(50):
        try:
            _init_db_once()
            return
        except sqlite3.OperationalError as exc:
            if "locked" not in str(exc) or attempt == 49:
                raise
            time.sleep(0.2)


def _init_db_once() -> None:
    conn = connect()
    try:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA synchronous = NORMAL")
        conn.executescript(SCHEMA_DDL)
        conn.execute(
            "INSERT OR IGNORE INTO constraint_state (id, state, updated_at) VALUES (1, 'off', ?)",
            (utcnow(),),
        )
        conn.execute("INSERT OR IGNORE INTO validation_progress (id) VALUES (1)")
        # Restart/crash recovery: if the constraint is (being) enforced, the
        # enforcement triggers must exist. Idempotent.
        state = conn.execute("SELECT state FROM constraint_state WHERE id = 1").fetchone()["state"]
        if state in ("validating", "enabled"):
            for ddl in TRIGGER_DDL:
                conn.execute(ddl)
    finally:
        conn.close()


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    yield


app = FastAPI(
    title="Online FK enablement demo",
    version="1.1.0",
    lifespan=lifespan,
    description=(
        "Legacy `deployments.service_id` has no enforced foreign key. "
        "Flow: seed data (orphans allowed while state=off) -> POST /validation/start "
        "-> POST /validation/step (batched scan) -> fix orphans via PATCH /deployments/{id} "
        "-> POST /validation/finalize (atomic zero-orphan gate) -> state=enabled. "
        "Also: POST /index-trial measures the deployment-lookup query cost before/after "
        "a `service_id` index on a throwaway replica (main database stays writable)."
    ),
)


@app.exception_handler(sqlite3.OperationalError)
async def operational_error_handler(_, exc: sqlite3.OperationalError):
    from fastapi.responses import JSONResponse

    return JSONResponse(status_code=503, content={"detail": f"database temporarily unavailable: {exc}"})


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #

def get_state(conn: sqlite3.Connection) -> str:
    return conn.execute("SELECT state FROM constraint_state WHERE id = 1").fetchone()["state"]


def live_orphan_rows(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return conn.execute(
        """
        SELECT d.id, d.service_id, d.note
        FROM deployments d
        WHERE NOT EXISTS (SELECT 1 FROM services s WHERE s.id = d.service_id)
        ORDER BY d.id
        """
    ).fetchall()


def scan_batch(conn: sqlite3.Connection, batch_size: int) -> dict:
    """Scan up to ``batch_size`` unscanned deployments. Caller holds the txn."""
    prog = conn.execute("SELECT cursor, scanned FROM validation_progress WHERE id = 1").fetchone()
    cursor, scanned = prog["cursor"], prog["scanned"]
    rows = conn.execute(
        "SELECT id, service_id FROM deployments WHERE id > ? ORDER BY id LIMIT ?",
        (cursor, batch_size),
    ).fetchall()
    found = []
    for row in rows:
        exists = conn.execute("SELECT 1 FROM services WHERE id = ?", (row["service_id"],)).fetchone()
        if not exists:
            conn.execute(
                "INSERT OR IGNORE INTO validation_findings (deployment_id, service_id, found_at)"
                " VALUES (?, ?, ?)",
                (row["id"], row["service_id"], utcnow()),
            )
            found.append(row["id"])
    if rows:
        cursor = rows[-1]["id"]
    scanned += len(rows)
    remaining = conn.execute(
        "SELECT COUNT(*) AS c FROM deployments WHERE id > ?", (cursor,)
    ).fetchone()["c"]
    conn.execute(
        "UPDATE validation_progress SET cursor = ?, scanned = ? WHERE id = 1",
        (cursor, scanned),
    )
    return {
        "batch": len(rows),
        "orphans_in_batch": found,
        "cursor": cursor,
        "scanned_total": scanned,
        "remaining": remaining,
    }


# --------------------------------------------------------------------------- #
# services
# --------------------------------------------------------------------------- #

class ServiceIn(BaseModel):
    name: str = Field(min_length=1, max_length=200)


@app.post("/services", status_code=201)
def create_service(body: ServiceIn):
    conn = connect()
    try:
        try:
            cur = conn.execute("INSERT INTO services (name) VALUES (?)", (body.name,))
        except sqlite3.IntegrityError as exc:
            raise HTTPException(status_code=409, detail=str(exc))
        return {"served_by": SERVER_NAME, "id": cur.lastrowid, "name": body.name}
    finally:
        conn.close()


@app.get("/services")
def list_services():
    conn = connect()
    try:
        rows = conn.execute(
            """
            SELECT s.id, s.name,
                   (SELECT COUNT(*) FROM deployments d WHERE d.service_id = s.id) AS deployment_count
            FROM services s ORDER BY s.id
            """
        ).fetchall()
        return {"served_by": SERVER_NAME, "services": [dict(r) for r in rows]}
    finally:
        conn.close()


@app.delete("/services/{service_id}")
def delete_service(service_id: int):
    conn = connect()
    try:
        try:
            cur = conn.execute("DELETE FROM services WHERE id = ?", (service_id,))
        except sqlite3.IntegrityError as exc:
            # Enforcement trigger (state validating/enabled) refused the delete.
            raise HTTPException(status_code=409, detail=f"refused: {exc}")
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="service not found")
        return {"served_by": SERVER_NAME, "deleted_service_id": service_id}
    finally:
        conn.close()


# --------------------------------------------------------------------------- #
# deployments
# --------------------------------------------------------------------------- #

class DeploymentIn(BaseModel):
    service_id: int
    note: str = ""


class DeploymentPatch(BaseModel):
    service_id: int


@app.post("/deployments", status_code=201)
def create_deployment(body: DeploymentIn):
    conn = connect()
    try:
        try:
            cur = conn.execute(
                "INSERT INTO deployments (service_id, note) VALUES (?, ?)",
                (body.service_id, body.note),
            )
        except sqlite3.IntegrityError as exc:
            raise HTTPException(status_code=409, detail=f"refused: {exc}")
        return {"served_by": SERVER_NAME, "id": cur.lastrowid, "service_id": body.service_id}
    finally:
        conn.close()


@app.get("/deployments")
def list_deployments():
    conn = connect()
    try:
        rows = conn.execute(
            """
            SELECT d.id, d.service_id, d.note,
                   EXISTS (SELECT 1 FROM services s WHERE s.id = d.service_id) AS valid
            FROM deployments d ORDER BY d.id
            """
        ).fetchall()
        deployments = [
            {"id": r["id"], "service_id": r["service_id"], "note": r["note"], "valid": bool(r["valid"])}
            for r in rows
        ]
        return {"served_by": SERVER_NAME, "deployments": deployments}
    finally:
        conn.close()


@app.patch("/deployments/{deployment_id}")
def patch_deployment(deployment_id: int, body: DeploymentPatch):
    """Re-point a deployment. This is how legacy orphans are corrected; the
    triggers only forbid pointing at a *missing* service."""
    conn = connect()
    try:
        try:
            cur = conn.execute(
                "UPDATE deployments SET service_id = ? WHERE id = ?",
                (body.service_id, deployment_id),
            )
        except sqlite3.IntegrityError as exc:
            raise HTTPException(status_code=409, detail=f"refused: {exc}")
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="deployment not found")
        return {"served_by": SERVER_NAME, "id": deployment_id, "service_id": body.service_id}
    finally:
        conn.close()


@app.delete("/deployments/{deployment_id}")
def delete_deployment(deployment_id: int):
    conn = connect()
    try:
        cur = conn.execute("DELETE FROM deployments WHERE id = ?", (deployment_id,))
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="deployment not found")
        return {"served_by": SERVER_NAME, "deleted_deployment_id": deployment_id}
    finally:
        conn.close()


# --------------------------------------------------------------------------- #
# orphans
# --------------------------------------------------------------------------- #

@app.get("/orphans")
def get_orphans():
    """Live view of deployments whose service_id currently has no service."""
    conn = connect()
    try:
        rows = live_orphan_rows(conn)
        return {
            "served_by": SERVER_NAME,
            "count": len(rows),
            "orphans": [dict(r) for r in rows],
        }
    finally:
        conn.close()


# --------------------------------------------------------------------------- #
# online index trial (everything runs on a throwaway replica of the database)
# --------------------------------------------------------------------------- #
#
# Question answered here: "deployment lookups are slow -- would an index on
# deployments.service_id reduce the query cost?"  The trial never touches the
# main database beyond taking one consistent snapshot:
#
#   1. copy     VACUUM INTO copies one committed snapshot of the main database
#               to a fresh replica file. In WAL mode this holds a read
#               transaction, so BOTH service processes keep writing the main
#               database while the copy runs. The source connection is closed
#               the moment the replica is ready (snapshot released).
#   2. query    the trial query runs on the replica; EXPLAIN QUERY PLAN and the
#               executed SQLite VM steps (counted via the progress handler, one
#               callback per opcode) are recorded.
#   3. index    CREATE INDEX + ANALYZE, on the replica only.
#   4. query    the same query again, same snapshot, same parameters.
#   5. compare  the performance comparison is only reported when both runs
#               returned identical deployment records.
#
# The time limit covers copy + index + both queries. Every statement runs with
# a progress-handler guard that aborts it (SQLITE_INTERRUPT) once the deadline
# has passed, and the deadline is re-checked between phases; a timeout stops
# the trial and names the phase it died in.

TRIAL_INDEX_NAME = "idx_deployments_service_id"
TRIAL_SQL = (
    "SELECT id, service_id, note FROM deployments "
    "WHERE service_id = ? AND id BETWEEN ? AND ? ORDER BY id"
)


class TrialIn(BaseModel):
    service_id: int = Field(description="look up deployments of this service")
    id_min: int = Field(1, description="deployment id range, lower bound (inclusive)")
    id_max: int = Field(
        9007199254740991,  # 2^53 - 1: effectively "no bound", stays exact in JSON/JS
        description="deployment id range, upper bound (inclusive)",
    )
    time_limit_ms: int = Field(
        10_000, gt=0, le=600_000,
        description="total budget for copy + index build + both queries",
    )
    copy_pause_ms_per_tick: int = Field(
        0, ge=0, le=100,
        description="testing knob: sleep this many ms every 1000 VM ops during the "
                    "copy phase, to widen the window in which writers can interleave",
    )


class TrialTimeout(Exception):
    """The trial's time budget ran out; carries the phase it ran out in."""

    def __init__(self, phase: str):
        super().__init__(phase)
        self.phase = phase


def deadline_guard(deadline: float, pause_ms_per_tick: int = 0):
    """Progress-handler callback that aborts the running statement (return 1 ->
    SQLITE_INTERRUPT) once the trial deadline has passed."""
    def guard():
        if pause_ms_per_tick:
            time.sleep(pause_ms_per_tick / 1000)
        return 1 if time.monotonic() > deadline else 0
    return guard


def timeout_if_interrupted(exc: sqlite3.OperationalError, phase: str):
    """Translate SQLITE_INTERRUPT (raised by the deadline guard) into TrialTimeout."""
    if "interrupted" in str(exc):
        raise TrialTimeout(phase) from exc
    raise exc


def check_deadline(deadline: float, phase: str):
    if time.monotonic() > deadline:
        raise TrialTimeout(phase)


def trial_query(conn: sqlite3.Connection, params: tuple, deadline: float, phase: str):
    """Run the trial query, counting executed SQLite VM opcodes via the progress
    handler (one callback per opcode). Returns (rows, vm_steps, wall_ms)."""
    steps = 0

    def guard():
        nonlocal steps
        steps += 1
        # checking the clock every 4096 opcodes bounds the overhead while still
        # stopping within a few thousand opcodes of the deadline
        if (steps & 0xFFF) == 0 and time.monotonic() > deadline:
            return 1
        return 0

    conn.set_progress_handler(guard, 1)
    t0 = time.monotonic()
    try:
        rows = [dict(r) for r in conn.execute(TRIAL_SQL, params).fetchall()]
    except sqlite3.OperationalError as exc:
        timeout_if_interrupted(exc, phase)
        raise
    finally:
        conn.set_progress_handler(None, 0)
    return rows, steps, (time.monotonic() - t0) * 1000


def trial_query_plan(conn: sqlite3.Connection, params: tuple) -> list[str]:
    return [r["detail"] for r in conn.execute("EXPLAIN QUERY PLAN " + TRIAL_SQL, params)]


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def service_id_indexes(conn: sqlite3.Connection) -> list[dict]:
    """Indexes on deployments whose first column is service_id."""
    found = []
    for r in conn.execute("PRAGMA index_list(deployments)"):
        cols = [
            i["name"]
            for i in conn.execute(f"PRAGMA index_info({quote_ident(r['name'])})")
        ]
        if cols and cols[0] == "service_id":
            found.append({"name": r["name"], "columns": cols})
    return found


def cleanup_replica(replica_path: str) -> bool:
    ok = True
    for suffix in ("", "-wal", "-shm", "-journal"):
        try:
            os.remove(replica_path + suffix)
        except FileNotFoundError:
            pass
        except OSError:
            ok = False
    return ok


def run_index_trial(body: TrialIn, deadline: float, replica_path: str, phases: dict):
    """Execute copy -> query -> create index -> query on a fresh replica.
    ``phases`` is filled in as phases complete (also used for timeout reports)."""
    params = (body.service_id, body.id_min, body.id_max)

    # ---- phase 1: copy one committed snapshot of the main database ---------
    phase = "copy"
    check_deadline(deadline, phase)
    started = utcnow_ms()
    t0 = time.monotonic()
    src = connect()
    try:
        src.set_progress_handler(
            deadline_guard(deadline, body.copy_pause_ms_per_tick), 1000)
        try:
            # VACUUM INTO holds a read transaction on the main database; in WAL
            # mode writers on either process are not blocked, and the replica
            # is one consistent committed snapshot.
            src.execute("VACUUM INTO ?", (replica_path,))
        except sqlite3.OperationalError as exc:
            timeout_if_interrupted(exc, phase)
            raise
    finally:
        src.set_progress_handler(None, 0)
        # the replica is ready -> release the main-database snapshot at once;
        # nothing below touches the main database again (one short read at the
        # very end verifies it gained no index).
        src.close()
    phases[phase] = {
        "ms": round((time.monotonic() - t0) * 1000, 1),
        "started_at": started,
        "finished_at": utcnow_ms(),
        "replica_bytes": os.path.getsize(replica_path),
        "main_snapshot_released": True,
    }

    replica = sqlite3.connect(replica_path, isolation_level=None)
    replica.row_factory = sqlite3.Row
    try:
        existing = service_id_indexes(replica)
        if existing:
            raise HTTPException(
                status_code=409,
                detail={
                    "message": "main database already has an index leading with "
                               "deployments.service_id; a trial would measure nothing",
                    "existing_indexes": existing,
                },
            )
        phases[phase]["deployments_in_snapshot"] = replica.execute(
            "SELECT COUNT(*) AS c FROM deployments").fetchone()["c"]

        # ---- phase 2: the trial query, without the index --------------------
        phase = "query_without_index"
        check_deadline(deadline, phase)
        plan_before = trial_query_plan(replica, params)
        started = utcnow_ms()
        rows_before, steps_before, ms_before = trial_query(replica, params, deadline, phase)
        phases[phase] = {
            "ms": round(ms_before, 1),
            "started_at": started,
            "finished_at": utcnow_ms(),
            "plan": plan_before,
            "vm_steps": steps_before,
            "rows": len(rows_before),
        }

        # ---- phase 3: build the index, on the replica only ------------------
        phase = "create_index"
        check_deadline(deadline, phase)
        started = utcnow_ms()
        replica.set_progress_handler(deadline_guard(deadline), 1000)
        try:
            t0 = time.monotonic()
            replica.execute(
                f"CREATE INDEX {quote_ident(TRIAL_INDEX_NAME)} "
                "ON deployments(service_id)"
            )
            index_ms = (time.monotonic() - t0) * 1000
            t0 = time.monotonic()
            replica.execute("ANALYZE")  # let the planner make an informed choice
            analyze_ms = (time.monotonic() - t0) * 1000
        except sqlite3.OperationalError as exc:
            timeout_if_interrupted(exc, phase)
            raise
        finally:
            replica.set_progress_handler(None, 0)
        phases[phase] = {
            "ms": round(index_ms, 1),
            "analyze_ms": round(analyze_ms, 1),
            "started_at": started,
            "finished_at": utcnow_ms(),
            "index": TRIAL_INDEX_NAME,
        }

        # ---- phase 4: the same query again, with the index ------------------
        phase = "query_with_index"
        check_deadline(deadline, phase)
        plan_after = trial_query_plan(replica, params)
        started = utcnow_ms()
        rows_after, steps_after, ms_after = trial_query(replica, params, deadline, phase)
        phases[phase] = {
            "ms": round(ms_after, 1),
            "started_at": started,
            "finished_at": utcnow_ms(),
            "plan": plan_after,
            "vm_steps": steps_after,
            "rows": len(rows_after),
        }
    finally:
        replica.close()

    # One short fresh read on the main database, after the fact: prove the
    # index exists on the replica only, never on the main database.
    main = connect()
    try:
        main_index_names = [ix["name"] for ix in service_id_indexes(main)]
    finally:
        main.close()

    records_match = rows_before == rows_after
    digest = hashlib.sha256(
        json.dumps(rows_before, separators=(",", ":")).encode()
    ).hexdigest()
    result = {
        "served_by": SERVER_NAME,
        "status": "ok",
        "query": {
            "sql": TRIAL_SQL,
            "service_id": body.service_id,
            "id_min": body.id_min,
            "id_max": body.id_max,
        },
        "time_limit_ms": body.time_limit_ms,
        "phases": phases,
        "records_match": records_match,
        "rows_compared": len(rows_before),
        "records_sha256": digest,
        "records_sample": rows_before[:10],
        "main_db_index_present_after_trial": main_index_names,
        "performance": None,
    }
    if records_match:
        # the performance comparison is only meaningful -- and only reported --
        # when both queries returned the same deployment records
        result["performance"] = {
            "vm_steps_before": steps_before,
            "vm_steps_after": steps_after,
            "vm_steps_saved": steps_before - steps_after,
            "vm_steps_ratio": round(steps_before / steps_after, 1) if steps_after else None,
            "plan_changed": plan_before != plan_after,
            "wall_ms_before": round(ms_before, 1),
            "wall_ms_after": round(ms_after, 1),
            "note": "vm_steps = SQLite VM opcodes executed, counted via the "
                    "progress handler (1 callback per opcode); wall_ms includes "
                    "that counting overhead",
        }
    else:
        result["records_mismatch"] = {
            "rows_without_index": len(rows_before),
            "rows_with_index": len(rows_after),
            "detail": "record sets differ; no performance comparison is given",
        }
    return result


@app.post("/index-trial")
def index_trial(body: TrialIn):
    """Measure the cost of the deployment-lookup query before and after adding
    an index on ``deployments.service_id`` -- on a throwaway replica, while the
    main database stays writable. Both queries use the same committed snapshot;
    the time limit covers copy + index build + both queries (HTTP 504 naming
    the phase if it is exceeded)."""
    if body.id_min > body.id_max:
        raise HTTPException(status_code=400, detail="id_min must be <= id_max")
    t_start = time.monotonic()
    deadline = t_start + body.time_limit_ms / 1000
    replica_path = os.path.join(
        db_directory(), f"index_trial_{SERVER_NAME}_{uuid.uuid4().hex}.db"
    )
    phases: dict = {}
    try:
        result = run_index_trial(body, deadline, replica_path, phases)
    except TrialTimeout as tt:
        raise HTTPException(
            status_code=504,
            detail={
                "error": "trial_time_limit_exceeded",
                "phase": tt.phase,
                "phases_completed": phases,
                "elapsed_ms": round((time.monotonic() - t_start) * 1000, 1),
                "time_limit_ms": body.time_limit_ms,
                "replica_cleaned_up": cleanup_replica(replica_path),
            },
        )
    except BaseException:
        cleanup_replica(replica_path)
        raise
    result["replica_cleaned_up"] = cleanup_replica(replica_path)
    result["elapsed_ms"] = round((time.monotonic() - t_start) * 1000, 1)
    return result


# --------------------------------------------------------------------------- #
# validation lifecycle
# --------------------------------------------------------------------------- #

@app.post("/validation/start")
def validation_start():
    """Begin online validation: install enforcement triggers and switch
    state off -> validating, atomically. From this commit on, no process can
    create new orphans."""
    conn = connect()
    try:
        with immediate_txn(conn):
            state = get_state(conn)
            if state == "validating":
                raise HTTPException(status_code=409, detail="validation already running")
            if state == "enabled":
                raise HTTPException(status_code=409, detail="constraint already enabled")
            for ddl in TRIGGER_DDL:
                conn.execute(ddl)
            conn.execute("DELETE FROM validation_findings")
            conn.execute(
                "UPDATE validation_progress SET cursor = 0, scanned = 0,"
                " started_at = ?, finished_at = NULL WHERE id = 1",
                (utcnow(),),
            )
            conn.execute(
                "UPDATE constraint_state SET state = 'validating', updated_at = ? WHERE id = 1",
                (utcnow(),),
            )
        return {
            "served_by": SERVER_NAME,
            "state": "validating",
            "detail": "enforcement triggers installed; batched scan ready (POST /validation/step)",
        }
    finally:
        conn.close()


@app.post("/validation/step")
def validation_step(batch_size: int = Query(100, ge=1, le=10000)):
    """Scan one batch of deployments (id-ordered, resumable cursor)."""
    conn = connect()
    try:
        with immediate_txn(conn):
            state = get_state(conn)
            if state != "validating":
                raise HTTPException(
                    status_code=409,
                    detail=f"validation not running (state={state}); POST /validation/start first",
                )
            result = scan_batch(conn, batch_size)
        return {"served_by": SERVER_NAME, **result}
    finally:
        conn.close()


@app.post("/validation/finalize")
def validation_finalize():
    """Atomically: drain the unscanned tail, require zero live orphans, and
    only then mark the constraint enabled. Runs inside one write transaction,
    so no writer on either process can interleave with the decision."""
    conn = connect()
    try:
        with immediate_txn(conn):
            state = get_state(conn)
            if state == "enabled":
                raise HTTPException(status_code=409, detail="constraint already enabled")
            if state != "validating":
                raise HTTPException(
                    status_code=409,
                    detail=f"validation not running (state={state}); POST /validation/start first",
                )
            tail = scan_batch(conn, 1_000_000)
            orphans = live_orphan_rows(conn)
            if orphans:
                raise HTTPException(
                    status_code=409,
                    detail={
                        "message": "cannot enable constraint: orphan deployments remain",
                        "orphan_deployment_ids": [r["id"] for r in orphans],
                    },
                )
            conn.execute(
                "UPDATE constraint_state SET state = 'enabled', updated_at = ? WHERE id = 1",
                (utcnow(),),
            )
            conn.execute(
                "UPDATE validation_progress SET finished_at = ? WHERE id = 1",
                (utcnow(),),
            )
        return {
            "served_by": SERVER_NAME,
            "state": "enabled",
            "tail_scanned": tail["batch"],
            "detail": "all existing deployments valid; constraint now enforced for all writes",
        }
    finally:
        conn.close()


@app.get("/validation/status")
def validation_status():
    conn = connect()
    try:
        st = conn.execute("SELECT state, updated_at FROM constraint_state WHERE id = 1").fetchone()
        prog = conn.execute("SELECT * FROM validation_progress WHERE id = 1").fetchone()
        orphans = live_orphan_rows(conn)
        findings = conn.execute("SELECT COUNT(*) AS c FROM validation_findings").fetchone()["c"]
        present = {
            r["name"]
            for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'trigger'")
        }
        return {
            "served_by": SERVER_NAME,
            "state": st["state"],
            "state_updated_at": st["updated_at"],
            "scan": {
                "cursor": prog["cursor"],
                "scanned": prog["scanned"],
                "started_at": prog["started_at"],
                "finished_at": prog["finished_at"],
            },
            "live_orphans": len(orphans),
            "findings_recorded": findings,
            "enforcement_triggers_present": sorted(set(TRIGGER_NAMES) & present),
        }
    finally:
        conn.close()


@app.get("/validation/findings")
def validation_findings():
    """History of orphans found by the scan, reconciled against current data."""
    conn = connect()
    try:
        rows = conn.execute(
            """
            SELECT f.deployment_id, f.service_id, f.found_at,
                   CASE
                       WHEN d.id IS NULL THEN 'deleted'
                       WHEN EXISTS (SELECT 1 FROM services s WHERE s.id = d.service_id) THEN 'fixed'
                       ELSE 'still_orphan'
                   END AS current_status
            FROM validation_findings f
            LEFT JOIN deployments d ON d.id = f.deployment_id
            ORDER BY f.deployment_id
            """
        ).fetchall()
        return {"served_by": SERVER_NAME, "findings": [dict(r) for r in rows]}
    finally:
        conn.close()


# --------------------------------------------------------------------------- #
# demo / ops
# --------------------------------------------------------------------------- #

@app.post("/demo/seed")
def demo_seed(
    services: int = Query(20, ge=1, le=500),
    deployments: int = Query(20_000, ge=1, le=1_000_000),
):
    """Demo helper: bulk-create services and deployments so the index trial has
    meaningful data. Deployments reference existing services only, so seeding
    is accepted in any constraint state (off / validating / enabled)."""
    conn = connect()
    try:
        t0 = time.monotonic()
        rng = random.Random()
        with immediate_txn(conn):
            tag = uuid.uuid4().hex[:8]
            for i in range(services):
                conn.execute("INSERT INTO services (name) VALUES (?)", (f"seed-{tag}-{i}",))
            svc_ids = [r["id"] for r in conn.execute("SELECT id FROM services")]
            for chunk in range(0, deployments, 10_000):
                batch = [
                    (rng.choice(svc_ids), f"seed-{chunk + i}")
                    for i in range(min(10_000, deployments - chunk))
                ]
                conn.executemany(
                    "INSERT INTO deployments (service_id, note) VALUES (?, ?)", batch
                )
            total_deployments = conn.execute(
                "SELECT COUNT(*) AS c FROM deployments").fetchone()["c"]
        return {
            "served_by": SERVER_NAME,
            "services_created": services,
            "deployments_created": deployments,
            "total_services": len(svc_ids),
            "total_deployments": total_deployments,
            "ms": round((time.monotonic() - t0) * 1000, 1),
        }
    finally:
        conn.close()


@app.post("/demo/reset")
def demo_reset():
    """Demo helper: wipe all data, drop enforcement triggers, state -> off.
    Also removes leftover index-trial replica files (a trial running right now
    would lose its replica -- do not reset mid-trial)."""
    conn = connect()
    try:
        with immediate_txn(conn):
            for name in TRIGGER_NAMES:
                conn.execute(f"DROP TRIGGER IF EXISTS {name}")
            conn.execute("DELETE FROM deployments")
            conn.execute("DELETE FROM services")
            conn.execute("DELETE FROM validation_findings")
            try:
                conn.execute("DELETE FROM sqlite_sequence")
            except sqlite3.OperationalError:
                pass
            conn.execute(
                "UPDATE validation_progress SET cursor = 0, scanned = 0,"
                " started_at = NULL, finished_at = NULL WHERE id = 1"
            )
            conn.execute(
                "UPDATE constraint_state SET state = 'off', updated_at = ? WHERE id = 1",
                (utcnow(),),
            )
        replicas_removed = 0
        for fname in os.listdir(db_directory()):
            if fname.startswith("index_trial_"):
                try:
                    os.remove(os.path.join(db_directory(), fname))
                    replicas_removed += 1
                except OSError:
                    pass
        return {
            "served_by": SERVER_NAME,
            "state": "off",
            "trial_replicas_cleaned": replicas_removed,
        }
    finally:
        conn.close()


@app.get("/health")
def health():
    return {"ok": True, "served_by": SERVER_NAME}


@app.get("/")
def index():
    return {
        "service": "online FK enablement demo",
        "served_by": SERVER_NAME,
        "docs": "/docs",
        "flow": [
            "POST /services, POST /deployments (orphans allowed while state=off)",
            "POST /validation/start",
            "POST /validation/step?batch_size=N (repeat)",
            "GET /orphans, PATCH /deployments/{id} to correct",
            "POST /validation/finalize",
            "GET /validation/status",
            "POST /demo/seed, then POST /index-trial (index cost trial on a replica)",
        ],
    }
