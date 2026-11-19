# Online FK enablement on a legacy SQLite database

A legacy database allows `deployments.service_id` to reference services that do
not exist. This demo enables the referential constraint **online** — while two
service processes keep reading and writing the same database — using FastAPI +
SQLite, modeled on PostgreSQL's `NOT VALID` → `VALIDATE CONSTRAINT` flow.

It also answers the follow-up operations question **"deployment lookups are
slow — would an index on `service_id` reduce the query cost?"** with an online
**index trial**: the query is measured before/after building the index on a
throwaway replica of the database, while the main database stays writable.

```
state:  off  --POST /validation/start-->  validating  --POST /validation/finalize-->  enabled
trial:  POST /index-trial  =  copy snapshot -> query -> create index -> query -> compare
```

## How it works

| Concern | Mechanism |
| --- | --- |
| "From validation start, no new orphans" | 4 enforcement **triggers** (deployments INSERT / UPDATE service_id, services DELETE / UPDATE id) are created **in the same transaction** as the `off → validating` flip. They live in the SQLite schema, so they bind *every* process sharing the file and survive restarts. |
| "Writes continue during validation" | Valid inserts/updates/deletes are untouched; only orphan-creating statements are refused (HTTP 409). Old orphans can still be fixed (`PATCH /deployments/{id}` to an existing service). |
| "Batched validation" | `POST /validation/step?batch_size=N` scans `deployments` in id order; the cursor is committed per batch (`validation_progress`), so a crash resumes where it stopped. Found orphans are logged to `validation_findings`. |
| "Interleaved corrections can't slip through" | Triggers make valid→invalid transitions impossible from the start; `finalize` re-counts **live** orphans inside the same write transaction that flips the state, so post-scan changes are rechecked atomically. |
| "Enabled only when all rows valid" | `POST /validation/finalize` drains the unscanned tail and requires `live_orphans == 0` in one `BEGIN IMMEDIATE` transaction — no writer on either process can interleave with the decision. Otherwise 409 + current orphan ids, state stays `validating`. |
| "No enabled-with-orphans after failure/restart" | `enabled` is only ever written together with a zero-orphan check; triggers persist in the schema; on startup the app re-ensures triggers exist whenever state ∈ {validating, enabled}. |

## Online index trial (`POST /index-trial`)

Input a service id, a deployment-id range and a time limit; get back the query
plan and the executed **SQLite VM step count** for the deployment lookup
before and after an index on `deployments.service_id` — measured on one
consistent snapshot, never on the main database:

| Concern | Mechanism |
| --- | --- |
| "Both queries see the same committed snapshot" | `VACUUM INTO` copies one committed snapshot of the main database to a fresh replica file; both trial queries run on that replica. |
| "Both instances keep writing during the copy" | In WAL mode the copy only holds a **read** transaction on the main database, so writers on either process are not blocked. (The SQLite backup API was considered and rejected: any committed write restarts the copy, so it starves under write load — reproduced in testing.) |
| "Main snapshot released as soon as the replica is ready" | The source connection is closed immediately after `VACUUM INTO` returns; index build and both queries only touch the replica. The response asserts `main_db_index_present_after_trial == []`. |
| "VM steps, not just wall time" | `sqlite3_progress_handler` with N=1 counts every executed VM opcode (and `EXPLAIN QUERY PLAN` shows the plan). Wall time is reported too, but includes the counting overhead. |
| "Time limit covers copy + index + queries" | One deadline across all phases; every statement runs with a progress-handler guard that interrupts it (SQLITE_INTERRUPT) past the deadline, and the deadline is re-checked between phases. Timeout → HTTP 504 naming the phase (`copy` / `query_without_index` / `create_index` / `query_with_index`) plus the completed-phase timings. |
| "Performance claim only if records match" | The two result sets are compared row-by-row; `performance` (steps saved, ratio, plan change) is only present when `records_match` is true. |
| "Nothing left behind" | The replica file is deleted after the trial (also on timeout/error); `POST /demo/reset` sweeps leftovers. If the main database *already* has a `service_id` index, the trial refuses (409) — there would be nothing to measure. |

`copy_pause_ms_per_tick` (default 0) is a testing knob that slows the copy
phase down so concurrent writers can be observed interleaving with it.

## Run with Docker Compose

```bash
docker compose up --build
# app1 → http://localhost:8001/docs
# app2 → http://localhost:8002/docs   (same database via shared volume)
```

## Demo walkthrough (via /docs)

All steps are clickable in Swagger UI (`/docs` on either port):

1. `POST /demo/reset` — clean slate (state `off`, no triggers).
2. `POST /services` `{"name": "web"}` → note the id (e.g. 1).
3. `POST /deployments` `{"service_id": 1}` (valid) and `{"service_id": 9999}` — **accepted while `off`**: the legacy defect.
4. `GET /orphans` — see the orphan.
5. `DELETE /services/1` — also allowed while `off` (creates more orphans). This is the problem being fixed.
6. `POST /validation/start` — triggers installed, state `validating`. From now on, on **both** processes: bad inserts / re-points / referenced-service deletes → 409; valid writes still work.
7. `POST /validation/step?batch_size=2` repeatedly — watch `cursor`/`remaining`; `GET /validation/findings` lists orphans found by the scan.
8. `PATCH /deployments/{id}` `{"service_id": <existing>}` — correct old orphans (still allowed).
9. `POST /validation/finalize` — 409 while any orphan remains; once all are fixed → 200, state `enabled`.
10. `GET /validation/status` — state, scan progress, live orphan count, triggers.

### Index trial walkthrough

11. `POST /demo/seed?services=25&deployments=60000` — bulk demo data.
12. `POST /index-trial` `{"service_id": 1, "id_min": 1, "id_max": 9007199254740991, "time_limit_ms": 10000}`
    — watch `phases.query_without_index` vs `phases.query_with_index`:
    plan changes from a primary-key range scan to
    `SEARCH deployments USING INDEX idx_deployments_service_id`, and
    `performance.vm_steps_*` shows the opcode savings (≈18× on 60k rows here).
    `main_db_index_present_after_trial: []` proves the main database was not
    modified — the index existed on the replica only.
13. `POST /index-trial` `{"service_id": 1, "time_limit_ms": 1}` — HTTP 504,
    `detail.phase: "copy"`: the budget is enforced across all phases.

## Tests

```bash
# with Docker:
docker compose up -d --build
python3 tests/selftest.py --restart-hook "docker compose restart app1"

# without Docker (two local processes sharing one SQLite file):
bash scripts/local_up.sh
python3 tests/selftest.py --restart-hook "bash scripts/local_restart_app1.sh" --data-dir /tmp/fkdemo
bash scripts/local_down.sh
```

`tests/selftest.py` (stdlib only) covers: legacy behavior, cross-process
enforcement from validation start, batched scan with interleaved corrections,
failed-then-successful finalize, SIGKILL restart mid-validation / after failed
finalize / after enable, an 8 s concurrency storm (scanner + 3 fixers +
deleter + 2 bad writers + invariant monitor across both processes), and the
online index trial (snapshot copy while both processes write the main
database — verified via per-write timestamps inside the copy window —, plan +
VM-step comparison gated on identical records, time-limit phase reporting in
`copy` / `query_without_index` / `create_index`, parameter validation, replica
cleanup, and the 409 when the main database is already indexed).
Last run here: **124 checks, 0 failures** (3 consecutive runs).

## Layout

```
app/main.py            FastAPI app: schema, triggers, endpoints, validation state machine,
                       online index trial (snapshot copy + before/after measurement)
tests/selftest.py      end-to-end self test (phases A/B/C/D)
scripts/local_*.sh     run/restart/stop two processes without Docker
Dockerfile, docker-compose.yml, requirements.txt
```

## Known limitations (honest list)

* **Logical, not native, FK.** SQLite cannot add a foreign key to an existing
  table; enforcement is via triggers and the `enabled` flag is a logical state.
  Migrating to a native `REFERENCES` clause would require a table rebuild
  (shadow table + swap) — not implemented here.
* **Triggers can be dropped by direct DB access.** Enforcement covers all
  writers going through either service process (and any client that doesn't
  touch the schema); it does not defend against someone with shell access to
  the database file dropping triggers — same trust model as any non-native
  constraint.
* **Single-writer SQLite.** `finalize` and each scan batch take the write lock
  briefly; throughput is bounded by SQLite's single writer. Fine for a demo;
  not a horizontally scalable design.
* **Scan cursor relies on monotonic ids** (`AUTOINCREMENT`). Even if ids were
  reused, the atomic live-orphan recount in `finalize` remains authoritative.
* **Shared volume must be a local filesystem** (docker named volume on one
  host). SQLite locking does not work reliably over NFS.
* **Index trial: WAL growth during the copy.** `VACUUM INTO` holds a read
  transaction on the main database, which blocks WAL *checkpointing* (not
  writers) until the copy finishes. On a busy database the WAL file grows for
  the duration of the copy; the time limit bounds this.
* **Index trial: VM steps ≠ time.** `vm_steps` counts executed SQLite opcodes
  (a stable cost metric); the reported wall times include the per-opcode
  counting overhead and are indicative only.
* **Index trial: record mismatch is defensive.** Both queries read the same
  immutable replica file, so a mismatch "cannot happen" — the comparison is
  still made (and the performance block withheld) because that is exactly the
  kind of assumption a trial should not silently rely on. The mismatch branch
  is covered by code review, not by an automated test.
* **`POST /demo/reset` sweeps leftover trial replicas** — do not reset while a
  trial is running (it would delete the replica mid-trial).
* The concurrency storm exercises interleaved HTTP requests; it does not
  formally prove race-freedom — the safety argument rests on the transactional
  design (triggers + atomic finalize), which the tests probe but cannot
  exhaustively verify.
