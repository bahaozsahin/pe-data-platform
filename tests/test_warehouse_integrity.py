"""End-to-end recovery: real simultaneous loads, lost sessions and killed workers."""
import os
import signal
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pyarrow as pa
import pytest
from test_warehouse_recovery import interrupt

from pe_platform.warehouse import audit, writer
from pe_platform.warehouse import load_manager as manager
from pe_platform.warehouse.load_manager import LoadBusy, manage_load
from pe_platform.warehouse.planner import PlanningError, Revision
from pe_platform.warehouse.verify import verify_period

A, B = Revision("jan", "A"), Revision("jan", "B")


def tables(fund, note="same"):
    return {"fund": pa.table({"id": [fund, None]}), "note": pa.table({"id": [note]})}


@pytest.fixture
def source(delivery):
    """A is loaded. B corrects fund, keeps note and is published but not loaded."""
    name = delivery("A", tables("a")).source
    assert manage_load(name, "01", "a").outcome == "initial"
    delivery("B", tables("b"))
    return name


@pytest.fixture
def state(connect, source):
    def read():
        """Check all values, then return the history and each table's confirmer and supplier."""
        report = verify_period(source, "01")
        assert report["status"] == "verified", report["issues"]
        with connect() as conn:
            loads = conn.execute("""
                SELECT version, dagster_run_id AS run FROM ops.warehouse_load
                WHERE source=%s ORDER BY completed_at, load_id
            """, (source,)).fetchall()
            current = conn.execute("""
                SELECT table_name, confirmed_version, physical_version
                FROM ops.current_warehouse_table WHERE source=%s
            """, (source,)).fetchall()
        return ([(r["version"], r["run"]) for r in loads],
                {r["table_name"]: (r["confirmed_version"], r["physical_version"]) for r in current})
    return read


def simultaneous(source, requests):
    barrier = Barrier(len(requests))

    def load(item):
        run_id, options = item
        barrier.wait(timeout=30)
        try:
            return run_id, manage_load(source, "01", run_id, **options)
        except LoadBusy:
            return run_id, None
        except PlanningError as exc:
            if "plan still changing" not in str(exc):  # Losing every race is a safe outcome.
                raise
            return run_id, None

    with ThreadPoolExecutor(len(requests)) as pool:
        return dict(pool.map(load, requests.items()))


def test_simultaneous_identical_loads_write_once(source, state):
    results = simultaneous(source, {f"run-{i}": {} for i in range(6)})
    winner, = [run for run, r in results.items() if r and r.outcome != "noop"]
    assert state() == ([("A", "a"), ("B", winner)], {"fund": ("B", "B"), "note": ("B", "A")})


def test_simultaneous_mixed_requests_keep_one_consistent_history(source, state):
    results = simultaneous(source, {
        f"{name}-{i}": options for i in range(2)
        for name, options in (("latest", {}), ("replay", {"replay": A}), ("repair", {"repair": True}))
    })
    written = {(r.revision.version, run) for run, r in results.items() if r and r.load_id}
    loads, current = state()
    assert written and loads[0] == ("A", "a") and len(loads) == 1 + len(written)
    assert set(loads[1:]) == written
    assert {confirmed for confirmed, _ in current.values()} == {loads[-1][0]}


def test_lost_session_during_replacement_rolls_back_then_retries(
    source, state, connect, monkeypatch,
):
    before, copy, waits = state(), writer._copy, []

    def disconnect(conn, *args):
        copied = copy(conn, *args)
        if not waits:
            with connect() as other:
                other.execute("SELECT pg_terminate_backend(%s, 5000)", (conn.info.backend_pid,))
        return copied

    def wait(_):
        waits.append(state() == before)

    monkeypatch.setattr(writer, "_copy", disconnect)
    monkeypatch.setattr(manager, "sleep", wait)
    result = manage_load(source, "01", "b")
    assert result.attempts == 2 and waits == [True]
    assert state() == ([("A", "a"), ("B", "b")], {"fund": ("B", "B"), "note": ("B", "A")})


def killed(module, name, *args, **options):
    """Run a load in a child that dies without cleanup once the named step has finished."""
    pid = os.fork()
    if not pid:
        signal.alarm(30)
        step = getattr(module, name)

        def die(*a, **k):
            step(*a, **k)
            os.kill(os.getpid(), signal.SIGKILL)

        setattr(module, name, die)
        try:
            manage_load(*args, **options)
        finally:
            os._exit(1)
    assert os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]) == -signal.SIGKILL


# The child runs only this load and is bounded by the alarm.
@pytest.mark.filterwarnings("ignore:.*multi-threaded, use of fork:DeprecationWarning")
def test_killed_worker_leaves_a_run_id_only_after_commit(source, state):
    manage_load(source, "01", "b")
    before = state()
    killed(audit, "record_load", source, "01", "early", replay=A)
    assert state() == before
    killed(manager, "execute_load", source, "01", "late", replay=A)
    loads, current = state()
    assert loads == [*before[0], ("A", "late")]
    # Repeating the replay confirms the same rows again.
    assert manage_load(source, "01", "repeat", replay=A).rows_copied == 0
    assert state() == ([*loads, ("A", "repeat")], current)


def test_provenance_through_correction_replay_and_return(source, state, delivery):
    steps = [
        ({}, "revision", {"fund": ("B", "B"), "note": ("B", "A")}),
        ({"replay": A}, "replay", {"fund": ("A", "A"), "note": ("A", "A")}),
        ({}, "revision", {"fund": ("B", "B"), "note": ("B", "A")}),
        ({"repair": True}, "repair", {"fund": ("B", "B"), "note": ("B", "B")}),
        ({"replay": A}, "replay", {"fund": ("A", "A"), "note": ("A", "B")}),
    ]
    for number, (options, outcome, expected) in enumerate(steps, 2):
        assert manage_load(source, "01", str(number), **options).outcome == outcome
        loads, current = state()
        assert len(loads) == number and current == expected
    delivery("C", tables("b", "c"))
    manage_load(source, "01", "last")
    assert state()[1] == {"fund": ("C", "C"), "note": ("C", "C")}


def test_repair_recovers_a_lost_commit_reply(source, state, monkeypatch):
    pending = interrupt(monkeypatch, "after")
    result = manage_load(source, "01", "fix", repair=True)
    assert result.recovered_commit and [p.load_id for p in pending] == [result.load_id]
    assert result.rows_copied == 3 and state()[0] == [("A", "a"), ("A", "fix")]


def test_repair_follows_a_newer_load(source, state, monkeypatch):
    """The repair must not bring A back after another load moves the period to B."""
    prepare = manager.prepare_inputs

    def race(plan):
        monkeypatch.setattr(manager, "prepare_inputs", prepare)
        manage_load(source, "01", "b")
        return prepare(plan)

    monkeypatch.setattr(manager, "prepare_inputs", race)
    result = manage_load(source, "01", "fix", repair=True)
    assert result.replans == 1 and result.revision == B
    assert state() == ([("A", "a"), ("B", "b"), ("B", "fix")],
                       {"fund": ("B", "B"), "note": ("B", "B")})
