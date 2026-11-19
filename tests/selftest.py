#!/usr/bin/env python3
"""
End-to-end self test for the online FK enablement demo.

Runs against two service processes (default ports 8001/8002) sharing one
SQLite database. Covers:

  Phase A  legacy writes -> start -> cross-process enforcement -> batched scan
           with interleaved corrections -> finalize fail -> fix -> finalize ok
           -> post-enable enforcement
  Phase B  restart recovery: restart mid-validation, restart after failed
           finalize, restart after enabled; invariant: never "enabled" while
           orphans exist
  Phase C  concurrency storm: parallel scanner / fixers / deleters / bad
           writers / invariant monitor across both processes
  Phase D  online index trial: snapshot copy while BOTH processes write the
           main db, query plan + SQLite VM steps before/after a service_id
           index (replica only), record consistency gate, time-limit phase
           reporting, replica cleanup

Usage:
  python3 tests/selftest.py [--app1 8001] [--app2 8002] \
      [--restart-hook "shell command to restart the app1 process"] \
      [--data-dir /tmp/fkdemo]   # local runs: enables filesystem-level checks

For Docker Compose:  --restart-hook "docker compose restart app1"
"""

import argparse
import json
import os
import random
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

CHECKS = 0
FAILURES = []


def check(cond, msg):
    global CHECKS
    CHECKS += 1
    if cond:
        print(f"    ok   {msg}")
    else:
        FAILURES.append(msg)
        print(f"    FAIL {msg}")


def req(method, port, path, body=None):
    url = f"http://127.0.0.1:{port}{path}"
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(url, data=data, method=method,
                               headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=30) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, (json.loads(raw) if raw else {})
        except json.JSONDecodeError:
            return e.code, {"raw": raw[:200].decode(errors="replace")}


def expect(method, port, path, body, want, msg):
    try:
        st, js = req(method, port, path, body)
    except Exception as exc:  # connection refused etc.
        check(False, f"{msg} [{method} :{port}{path} raised {exc!r}]")
        return {}
    check(st == want, f"{msg} [{method} :{port}{path} -> {st}, want {want}]"
                      + ("" if st == want else f" body={js}"))
    return js


def wait_ready(port, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            st, _ = req("GET", port, "/health")
            if st == 200:
                return True
        except Exception:
            pass
        time.sleep(0.5)
    return False


def drain_scan(port):
    """Run /validation/step until nothing remains; return last response."""
    last = {}
    for _ in range(1000):
        st, js = req("POST", port, "/validation/step?batch_size=50")
        if st != 200:
            return None
        last = js
        if js["remaining"] == 0:
            return last
    return last


def fix_all_orphans(port, service_id):
    st, js = req("GET", port, "/orphans")
    assert st == 200, js
    for o in js["orphans"]:
        st2, js2 = req("PATCH", port, f"/deployments/{o['id']}", {"service_id": service_id})
        assert st2 == 200, (st2, js2)
    return len(js["orphans"])


# --------------------------------------------------------------------------- #
# Phase A: basic lifecycle
# --------------------------------------------------------------------------- #

def phase_a(app1, app2):
    print("== Phase A: legacy -> validating -> enabled lifecycle ==")

    js = expect("POST", app1, "/demo/reset", None, 200, "A0 reset")
    st, js = req("GET", app2, "/validation/status")
    check(js.get("state") == "off", "A0 state is off on both processes")
    check(js.get("enforcement_triggers_present") == [], "A0 no triggers while off")

    # Seed services via both processes.
    s_web = expect("POST", app1, "/services", {"name": "web"}, 201, "A1 create svc web (app1)")["id"]
    s_api = expect("POST", app1, "/services", {"name": "api"}, 201, "A1 create svc api (app1)")["id"]
    expect("POST", app2, "/services", {"name": "worker"}, 201, "A1 create svc worker (app2)")

    # Legacy mode: orphans can be created freely.
    d1 = expect("POST", app1, "/deployments", {"service_id": s_web, "note": "d1"}, 201, "A2 valid dep (app1)")["id"]
    d2 = expect("POST", app2, "/deployments", {"service_id": 9999, "note": "d2-orphan"}, 201, "A2 orphan dep allowed while off (app2)")["id"]
    d3 = expect("POST", app1, "/deployments", {"service_id": s_api, "note": "d3"}, 201, "A2 valid dep (app1)")["id"]
    d4 = expect("POST", app2, "/deployments", {"service_id": 9998, "note": "d4-orphan"}, 201, "A2 orphan dep allowed while off (app2)")["id"]
    expect("POST", app1, "/deployments", {"service_id": s_web, "note": "d5"}, 201, "A2 valid dep (app1)")

    st, js = req("GET", app2, "/orphans")
    check(st == 200 and {o["id"] for o in js["orphans"]} == {d2, d4}, "A3 /orphans lists the 2 seeded orphans")

    # Legacy mode: deleting a referenced service creates an orphan (the problem).
    s_tmp = expect("POST", app1, "/services", {"name": "tmp"}, 201, "A4 create svc tmp")["id"]
    d6 = expect("POST", app2, "/deployments", {"service_id": s_tmp, "note": "d6"}, 201, "A4 dep -> tmp")["id"]
    expect("DELETE", app2, f"/services/{s_tmp}", None, 200, "A4 legacy delete of referenced svc allowed (off)")
    st, js = req("GET", app1, "/orphans")
    check({o["id"] for o in js["orphans"]} == {d2, d4, d6}, "A4 delete created a new orphan (legacy defect)")

    # Start validation: triggers installed atomically with the state flip.
    js = expect("POST", app1, "/validation/start", None, 200, "A5 start validation (app1)")
    st, js = req("GET", app2, "/validation/status")
    check(js.get("state") == "validating", "A5 state=validating visible from app2")
    check(len(js.get("enforcement_triggers_present", [])) == 4, "A5 all 4 triggers present")
    expect("POST", app2, "/validation/start", None, 409, "A5 second start rejected")

    # From validation start: no new orphans, from EITHER process.
    expect("POST", app2, "/deployments", {"service_id": 7777}, 409, "A6 insert orphan rejected (app2)")
    expect("PATCH", app1, f"/deployments/{d1}", {"service_id": 7777}, 409, "A6 re-point to missing svc rejected (app1)")
    expect("DELETE", app2, f"/services/{s_web}", None, 409, "A6 delete referenced svc rejected (app2)")
    s_solo = expect("POST", app1, "/services", {"name": "solo"}, 201, "A6 create unreferenced svc")["id"]
    expect("DELETE", app2, f"/services/{s_solo}", None, 200, "A6 delete unreferenced svc still allowed")
    expect("POST", app2, "/deployments", {"service_id": s_api, "note": "valid"}, 201, "A6 valid insert still accepted")

    # Old orphans can still be corrected.
    expect("PATCH", app2, f"/deployments/{d2}", {"service_id": s_web}, 200, "A7 fix old orphan (app2)")
    st, js = req("GET", app1, "/orphans")
    check({o["id"] for o in js["orphans"]} == {d4, d6}, "A7 orphan set shrank")

    # Batched scan across both processes.
    scanned_ids = []
    total_scanned = 0
    for port in (app1, app2, app1, app2, app1, app2):
        st, js = req("POST", port, "/validation/step?batch_size=2")
        check(st == 200, f"A8 step on :{port} ok")
        if st != 200:
            break
        total_scanned = js["scanned_total"]
        if js["remaining"] == 0:
            break
    st, js = req("GET", app1, "/validation/status")
    check(js["scan"]["scanned"] >= 6, "A8 all deployments scanned")
    st, js = req("GET", app2, "/validation/findings")
    found_ids = {f["deployment_id"] for f in js["findings"]}
    check(found_ids == {d4, d6}, f"A8 findings == remaining orphans at scan time (got {found_ids})")

    # Rows already scanned cannot be turned invalid afterwards.
    expect("PATCH", app1, f"/deployments/{d3}", {"service_id": 8888}, 409, "A9 re-break scanned row rejected")
    expect("DELETE", app2, f"/services/{s_api}", None, 409, "A9 delete svc of scanned row rejected")

    # Finalize gate: orphans remain -> 409, state stays validating.
    js = expect("POST", app1, "/validation/finalize", None, 409, "A10 finalize with orphans rejected")
    st, js = req("GET", app2, "/validation/status")
    check(js.get("state") == "validating", "A10 state still validating after failed finalize")

    # Correct the rest, then finalize succeeds.
    n = fix_all_orphans(app2, s_api)
    check(n == 2, "A11 fixed the 2 remaining orphans")
    st, js = req("GET", app1, "/orphans")
    check(js.get("count") == 0, "A11 no orphans left")
    js = expect("POST", app2, "/validation/finalize", None, 200, "A12 finalize succeeds (app2)")
    check(js.get("state") == "enabled", "A12 state=enabled")
    st, js = req("GET", app1, "/validation/status")
    check(js.get("state") == "enabled" and js.get("live_orphans") == 0, "A12 enabled + zero orphans (app1 view)")

    # Constraint keeps holding after enablement, on both processes.
    expect("POST", app1, "/deployments", {"service_id": 4242}, 409, "A13 bad insert rejected after enable (app1)")
    expect("PATCH", app2, f"/deployments/{d1}", {"service_id": 4242}, 409, "A13 bad re-point rejected after enable (app2)")
    expect("DELETE", app1, f"/services/{s_web}", None, 409, "A13 delete referenced svc rejected after enable")
    expect("POST", app2, "/deployments", {"service_id": s_web, "note": "post-enable"}, 201, "A13 valid insert accepted after enable")
    expect("POST", app1, "/validation/start", None, 409, "A13 re-start rejected once enabled")


# --------------------------------------------------------------------------- #
# Phase B: restart / crash recovery
# --------------------------------------------------------------------------- #

def phase_b(app1, app2, restart_hook):
    print("== Phase B: restart recovery ==")
    if not restart_hook:
        print("    (skipped: no --restart-hook given)")
        return

    expect("POST", app1, "/demo/reset", None, 200, "B0 reset")
    s1 = expect("POST", app1, "/services", {"name": "s1"}, 201, "B1 svc s1")["id"]
    s2 = expect("POST", app2, "/services", {"name": "s2"}, 201, "B1 svc s2")["id"]
    e1 = expect("POST", app1, "/deployments", {"service_id": s1}, 201, "B1 dep e1")["id"]
    e2 = expect("POST", app2, "/deployments", {"service_id": 5555}, 201, "B1 orphan e2")["id"]
    e3 = expect("POST", app1, "/deployments", {"service_id": 5556}, 201, "B1 orphan e3")["id"]
    expect("POST", app2, "/deployments", {"service_id": s2}, 201, "B1 dep e4")

    expect("POST", app2, "/validation/start", None, 200, "B2 start validation (app2)")
    st, js = req("POST", app1, "/validation/step?batch_size=2")
    check(st == 200 and js["cursor"] == e2 and js["scanned_total"] == 2, "B2 first batch scanned (cursor at e2)")

    # Crash app1 mid-validation.
    subprocess.run(restart_hook, shell=True, check=True)
    check(wait_ready(app1), "B3 app1 back after restart")
    st, js = req("GET", app1, "/validation/status")
    check(js.get("state") == "validating", "B3 state still validating after restart")
    check(js["scan"]["cursor"] == e2 and js["scan"]["scanned"] == 2, "B3 scan cursor survived restart")
    check(len(js.get("enforcement_triggers_present", [])) == 4, "B3 triggers survived restart")
    expect("POST", app1, "/deployments", {"service_id": 6666}, 409, "B3 enforcement works on restarted process")

    # Failed finalize, then another restart: must NOT become enabled.
    expect("POST", app1, "/validation/finalize", None, 409, "B4 finalize fails while orphans exist")
    subprocess.run(restart_hook, shell=True, check=True)
    check(wait_ready(app1), "B4 app1 back after 2nd restart")
    st, js = req("GET", app1, "/validation/status")
    check(js.get("state") == "validating", "B4 failure+restart did not produce enabled state")
    check(js.get("live_orphans", 0) == 2, "B4 orphans still tracked")

    # Resume after restart: fix orphans, drain, finalize.
    expect("PATCH", app1, f"/deployments/{e2}", {"service_id": s1}, 200, "B5 fix e2 after restart")
    expect("PATCH", app2, f"/deployments/{e3}", {"service_id": s2}, 200, "B5 fix e3 (app2)")
    last = drain_scan(app2)
    check(last is not None and last["remaining"] == 0, "B5 scan drained after restart")
    js = expect("POST", app1, "/validation/finalize", None, 200, "B5 finalize after restart")
    check(js.get("state") == "enabled", "B5 enabled")

    # Enabled state survives restart, enforcement intact, no orphans.
    subprocess.run(restart_hook, shell=True, check=True)
    check(wait_ready(app1), "B6 app1 back after 3rd restart")
    st, js = req("GET", app1, "/validation/status")
    check(js.get("state") == "enabled" and js.get("live_orphans") == 0,
          "B6 enabled + zero orphans after restart (no enabled-with-orphans)")
    expect("POST", app1, "/deployments", {"service_id": 6666}, 409, "B6 enforcement intact after restart")
    expect("POST", app2, "/deployments", {"service_id": s1}, 201, "B6 valid insert still works")


# --------------------------------------------------------------------------- #
# Phase C: concurrency storm
# --------------------------------------------------------------------------- #

def phase_c(app1, app2):
    print("== Phase C: concurrency storm (scan/fix/delete/bad-writes interleaved) ==")
    random.seed(20261118)

    expect("POST", app1, "/demo/reset", None, 200, "C0 reset")
    svc_ids = [
        expect("POST", app1, "/services", {"name": n}, 201, f"C0 svc {n}")["id"]
        for n in ("alpha", "beta", "gamma")
    ]
    # 3 guaranteed references (one per service) + 27 random valid + 30 orphans.
    for sid in svc_ids:
        req("POST", app2, "/deployments", {"service_id": sid, "note": "anchor"})
    for i in range(27):
        port = app1 if i % 2 == 0 else app2
        req("POST", port, "/deployments", {"service_id": random.choice(svc_ids), "note": f"v{i}"})
    for i in range(30):
        port = app1 if i % 2 == 0 else app2
        req("POST", port, "/deployments", {"service_id": 9000 + i, "note": f"orphan{i}"})
    st, js = req("GET", app1, "/orphans")
    check(js.get("count") == 30, "C0 seeded 30 orphans")

    expect("POST", app1, "/validation/start", None, 200, "C0 start validation")

    stop = threading.Event()
    errors = []
    lock = threading.Lock()

    def record(msg):
        with lock:
            errors.append(msg)

    def port_of(i):
        return app1 if i % 2 == 0 else app2

    def scanner():
        i = 0
        while not stop.is_set():
            try:
                st, js = req("POST", port_of(i), "/validation/step?batch_size=7")
                if st != 200:
                    record(f"scanner: step -> {st} {js}")
            except Exception as exc:
                record(f"scanner: {exc!r}")
            i += 1
            time.sleep(0.01)

    def fixer():
        while not stop.is_set():
            try:
                st, js = req("GET", port_of(random.randrange(2)), "/orphans")
                if st != 200:
                    record(f"fixer: orphans -> {st}")
                    continue
                for o in js["orphans"][:5]:
                    st2, js2 = req("PATCH", port_of(random.randrange(2)),
                                   f"/deployments/{o['id']}",
                                   {"service_id": random.choice(svc_ids)})
                    if st2 not in (200, 404):
                        record(f"fixer: patch {o['id']} -> {st2} {js2}")
            except Exception as exc:
                record(f"fixer: {exc!r}")
            time.sleep(0.01)

    def deleter():
        while not stop.is_set():
            try:
                st, js = req("GET", port_of(random.randrange(2)), "/orphans")
                if st != 200:
                    record(f"deleter: orphans -> {st}")
                    continue
                for o in js["orphans"]:
                    if o["id"] % 7 == 0:  # delete some orphans instead of fixing
                        st2, js2 = req("DELETE", port_of(random.randrange(2)),
                                       f"/deployments/{o['id']}", None)
                        if st2 not in (200, 404):
                            record(f"deleter: delete {o['id']} -> {st2} {js2}")
            except Exception as exc:
                record(f"deleter: {exc!r}")
            time.sleep(0.02)

    def bad_writer():
        while not stop.is_set():
            try:
                port = port_of(random.randrange(2))
                st, js = req("POST", port, "/deployments", {"service_id": 8888, "note": "bad"})
                if st != 409:
                    record(f"bad_writer: orphan insert -> {st} {js}")
                st, js = req("GET", port, "/deployments")
                if st == 200 and js["deployments"]:
                    d = random.choice(js["deployments"])
                    st2, js2 = req("PATCH", port, f"/deployments/{d['id']}", {"service_id": 8888})
                    if st2 not in (409, 404):
                        record(f"bad_writer: re-point -> {st2} {js2}")
                sid = random.choice(svc_ids)
                st3, js3 = req("DELETE", port, f"/services/{sid}", None)
                if st3 != 409:
                    record(f"bad_writer: delete referenced svc -> {st3} {js3}")
                st4, js4 = req("POST", port, "/deployments",
                               {"service_id": random.choice(svc_ids), "note": "ok"})
                if st4 != 201:
                    record(f"bad_writer: valid insert -> {st4} {js4}")
                name = f"tmp-{uuid.uuid4().hex[:12]}"
                st5, js5 = req("POST", port, "/services", {"name": name})
                if st5 != 201:
                    record(f"bad_writer: create tmp svc -> {st5} {js5}")
                else:
                    st6, js6 = req("DELETE", port, f"/services/{js5['id']}", None)
                    if st6 != 200:
                        record(f"bad_writer: delete unreferenced svc -> {st6} {js6}")
            except Exception as exc:
                record(f"bad_writer: {exc!r}")
            time.sleep(0.01)

    def monitor():
        while not stop.is_set():
            try:
                for port in (app1, app2):
                    st, js = req("GET", port, "/validation/status")
                    if st != 200:
                        record(f"monitor: status -> {st}")
                    elif js["state"] != "validating":
                        record(f"monitor: unexpected state {js['state']} on :{port}")
                    elif len(js["enforcement_triggers_present"]) != 4:
                        record(f"monitor: triggers missing on :{port}")
            except Exception as exc:
                record(f"monitor: {exc!r}")
            time.sleep(0.1)

    with ThreadPoolExecutor(max_workers=9) as pool:
        futures = [pool.submit(scanner),
                   pool.submit(fixer), pool.submit(fixer), pool.submit(fixer),
                   pool.submit(deleter),
                   pool.submit(bad_writer), pool.submit(bad_writer),
                   pool.submit(monitor)]
        time.sleep(8)
        stop.set()
        for f in futures:
            f.result(timeout=60)

    check(not errors, f"C1 storm produced no unexpected responses ({len(errors)} errors)"
                      + ("" if not errors else f": {errors[:5]}"))

    # Drain and reconcile.
    last = drain_scan(app1)
    check(last is not None and last["remaining"] == 0, "C2 scan drained after storm")
    n = fix_all_orphans(app2, svc_ids[0])
    print(f"    (fixed {n} orphans remaining after storm)")
    st, js = req("GET", app1, "/orphans")
    check(js.get("count") == 0, "C2 zero orphans after final fixes")

    js = expect("POST", app2, "/validation/finalize", None, 200, "C3 finalize after storm")
    check(js.get("state") == "enabled", "C3 enabled")
    for port in (app1, app2):
        st, js = req("GET", port, "/validation/status")
        check(js.get("state") == "enabled" and js.get("live_orphans") == 0,
              f"C3 enabled + zero orphans on :{port}")
    st, js = req("GET", app1, "/validation/findings")
    still = [f for f in js["findings"] if f["current_status"] == "still_orphan"]
    check(len(js["findings"]) > 0, "C4 scan recorded findings during storm")
    check(not still, "C4 every finding reconciled (fixed or deleted), none still orphan")

    expect("POST", app1, "/deployments", {"service_id": 8888}, 409, "C5 bad insert rejected after enable")
    expect("DELETE", app2, f"/services/{svc_ids[0]}", None, 409, "C5 delete referenced svc rejected after enable")


# --------------------------------------------------------------------------- #
# Phase D: online index trial (snapshot copy + before/after index measurement)
# --------------------------------------------------------------------------- #

def phase_d(app1, app2, data_dir):
    print("== Phase D: online index trial on a replica ==")

    expect("POST", app1, "/demo/reset", None, 200, "D0 reset")
    expect("POST", app1, "/demo/seed?services=25&deployments=60000", None, 200,
           "D0 seed 25 services + 60000 deployments")
    st, js = req("GET", app1, "/services")
    sid = js["services"][0]["id"]
    total_after_seed = sum(s["deployment_count"] for s in js["services"])
    check(total_after_seed == 60000, f"D0 seeded rows visible ({total_after_seed})")

    body = {"service_id": sid, "id_min": 1, "id_max": 2**53 - 1, "time_limit_ms": 30000}

    # ---- D1: full trial; records gate the performance comparison ----
    st, js = req("POST", app2, "/index-trial", body)
    check(st == 200, f"D1 trial ok [-> {st}]" + ("" if st == 200 else f" body={js}"))
    if st != 200:
        return
    ph = js["phases"]
    check(js["records_match"] is True, "D1 records identical with/without index")
    perf = js.get("performance") or {}
    check(perf.get("vm_steps_after", 10**18) < perf.get("vm_steps_before", 0),
          f"D1 index cut VM steps ({perf.get('vm_steps_before')} -> {perf.get('vm_steps_after')})")
    plan_before = " | ".join(ph["query_without_index"]["plan"])
    plan_after = " | ".join(ph["query_with_index"]["plan"])
    check("idx_deployments_service_id" not in plan_before,
          "D1 before-plan does not use the new index")
    check("idx_deployments_service_id" in plan_after,
          "D1 after-plan uses idx_deployments_service_id")
    check(ph["query_with_index"]["rows"] == ph["query_without_index"]["rows"] > 0,
          "D1 both queries returned the same non-zero row count")
    check(ph["copy"]["main_snapshot_released"] is True,
          "D1 main-db snapshot released as soon as the replica was ready")
    check(ph["copy"]["deployments_in_snapshot"] == 60000,
          "D1 snapshot holds all seeded rows")
    check(js["main_db_index_present_after_trial"] == [],
          "D1 main db gained no index (trial stayed on the replica)")
    check(js["replica_cleaned_up"] is True, "D1 replica file removed after the trial")
    copy_ms = ph["copy"]["ms"]
    query_ms = ph["query_without_index"]["ms"]
    index_ms = ph["create_index"]["ms"]

    # ---- D2: writers on BOTH apps keep writing the main db during the copy ----
    stop = threading.Event()
    writes = {"app1": [], "app2": []}

    def hammer(port, key):
        while not stop.is_set():
            stamp = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
            st2, _ = req("POST", port, "/deployments", {"service_id": sid, "note": "interleaved"})
            writes[key].append((stamp, st2))

    threads = [threading.Thread(target=hammer, args=(app1, "app1")),
               threading.Thread(target=hammer, args=(app2, "app2"))]
    for t in threads:
        t.start()
    body2 = {**body, "time_limit_ms": 60000, "copy_pause_ms_per_tick": 5}
    st, js = req("POST", app1, "/index-trial", body2)
    stop.set()
    for t in threads:
        t.join()
    check(st == 200 and js.get("records_match") is True,
          f"D2 trial completed under write load [-> {st}]")
    if st == 200:
        cs = js["phases"]["copy"]["started_at"]
        ce = js["phases"]["copy"]["finished_at"]
        total_written = 0
        for key in ("app1", "app2"):
            oks = [t for t, s in writes[key] if s == 201]
            bad = [s for _, s in writes[key] if s != 201]
            inside = [t for t in oks if cs <= t <= ce]
            total_written += len(oks)
            check(not bad, f"D2 {key}: all {len(writes[key])} writes succeeded during the trial"
                           + ("" if not bad else f" (bad: {bad[:3]})"))
            check(len(inside) > 0,
                  f"D2 {key}: {len(inside)} writes committed INSIDE the copy window")
        st, js2 = req("GET", app1, "/services")
        total = sum(s["deployment_count"] for s in js2["services"])
        check(total == 60000 + total_written,
              f"D2 every interleaved write landed in the main db ({total} == 60000 + {total_written})")

    # ---- D3: the time limit stops the trial and names the phase ----
    st, js = req("POST", app1, "/index-trial", {**body, "time_limit_ms": 1})
    phase = js.get("detail", {}).get("phase") if isinstance(js.get("detail"), dict) else None
    check(st == 504 and phase == "copy", f"D3a 1ms budget -> 504 in copy [-> {st} phase={phase}]")
    check(isinstance(js.get("detail"), dict) and js["detail"]["replica_cleaned_up"] is True,
          "D3a replica cleaned up after the timeout")

    st, js = req("POST", app1, "/index-trial",
                 {**body, "time_limit_ms": 300, "copy_pause_ms_per_tick": 20})
    phase = js.get("detail", {}).get("phase") if isinstance(js.get("detail"), dict) else None
    check(st == 504 and phase == "copy", f"D3b slowed copy -> 504 in copy [-> {st} phase={phase}]")

    # Adaptive limits derived from the D1 timings (same machine, same data):
    # copy fits the budget, the full scan does not.
    limit = max(int(2 * copy_ms) + 20, int(copy_ms + query_ms / 2))
    st, js = req("POST", app1, "/index-trial", {**body, "time_limit_ms": limit})
    phase = js.get("detail", {}).get("phase") if isinstance(js.get("detail"), dict) else None
    check(st == 504 and phase == "query_without_index",
          f"D3c limit={limit}ms -> 504 in query_without_index [-> {st} phase={phase}]")

    # Timeout inside create_index: aim the deadline at the middle of the index
    # build using measured phase timings; recalibrate and retry if it drifts.
    hit, last = False, ""
    for attempt in range(4):
        limit = int(copy_ms + query_ms + index_ms * 0.5) + 10
        st, js = req("POST", app1, "/index-trial", {**body, "time_limit_ms": limit})
        phase = js.get("detail", {}).get("phase") if st == 504 else "completed"
        last = f"attempt {attempt}: limit={limit} -> {st} phase={phase}"
        if st == 504 and phase == "create_index":
            hit = True
            break
        if st == 200:  # limit too generous: recalibrate from this run's timings
            copy_ms = js["phases"]["copy"]["ms"]
            query_ms = js["phases"]["query_without_index"]["ms"]
            index_ms = js["phases"]["create_index"]["ms"]
        elif isinstance(js.get("detail"), dict):
            done = js["detail"].get("phases_completed", {})
            copy_ms = done.get("copy", {}).get("ms", copy_ms)
            query_ms = done.get("query_without_index", {}).get("ms", query_ms)
            if phase == "query_without_index":
                query_ms *= 1.3  # died inside it; the real duration is larger
    check(hit, f"D3d adaptive limit -> 504 in create_index ({last})")

    # ---- D4: parameter validation ----
    st, js = req("POST", app1, "/index-trial", {**body, "id_min": 100, "id_max": 5})
    check(st == 400, f"D4 id_min > id_max -> 400 [-> {st}]")
    st, js = req("POST", app1, "/index-trial", {**body, "time_limit_ms": 0})
    check(st == 422, f"D4 non-positive time limit -> 422 [-> {st}]")

    # ---- D5: filesystem-level checks (only when the data dir is reachable) ----
    if data_dir:
        leftovers = [f for f in os.listdir(data_dir) if f.startswith("index_trial_")]
        check(not leftovers, f"D5 no leaked replica files ({leftovers[:3]})")

        # If the main db already indexes service_id, the trial must refuse.
        conn = sqlite3.connect(os.path.join(data_dir, "app.db"), timeout=30)
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_deployments_service_id ON deployments(service_id)")
        conn.commit()
        conn.close()
        st, js = req("POST", app1, "/index-trial", body)
        check(st == 409, f"D5 trial refused: main db already has a service_id index [-> {st}]")
        conn = sqlite3.connect(os.path.join(data_dir, "app.db"), timeout=30)
        conn.execute("DROP INDEX IF EXISTS idx_deployments_service_id")
        conn.commit()
        conn.close()
        st, js = req("POST", app1, "/index-trial", body)
        check(st == 200 and js.get("records_match") is True,
              "D5 trial works again after dropping the main-db index")
        leftovers = [f for f in os.listdir(data_dir) if f.startswith("index_trial_")]
        check(not leftovers, f"D5 no leaked replica files after the 409 path ({leftovers[:3]})")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--app1", type=int, default=8001)
    parser.add_argument("--app2", type=int, default=8002)
    parser.add_argument("--restart-hook", default=None,
                        help="shell command that restarts the app1 process")
    parser.add_argument("--data-dir", default=None,
                        help="host directory holding app.db (local runs only); "
                             "enables filesystem-level checks (replica leaks, "
                             "main-db index detection)")
    args = parser.parse_args()

    print(f"targets: app1=:{args.app1} app2=:{args.app2}")
    check(wait_ready(args.app1), "app1 /health")
    check(wait_ready(args.app2), "app2 /health")
    if FAILURES:
        print("processes not reachable; aborting")
        sys.exit(1)

    phase_a(args.app1, args.app2)
    phase_b(args.app1, args.app2, args.restart_hook)
    phase_c(args.app1, args.app2)
    phase_d(args.app1, args.app2, args.data_dir)

    print(f"\n{CHECKS} checks, {len(FAILURES)} failures")
    if FAILURES:
        for f in FAILURES:
            print(f"  FAILED: {f}")
        sys.exit(1)
    print("ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
