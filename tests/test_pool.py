"""Unit tests for the two-slot switch pool.

Run from the repository root:

    python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import threading
import time
import unittest

from webapp.pool import (
    Account,
    PoolClosed,
    SwitchInProgress,
    SwitchPool,
)


class FakeConn:
    """Minimal psycopg-like connection used instead of a real server."""

    def __init__(self, dsn: str, fail: bool = False) -> None:
        self.dsn = dsn
        if fail:
            raise RuntimeError(f"cannot connect with {dsn}")
        self.closed = False
        self.statements: list[str] = []
        self.info = type("Info", (), {"transaction_status": 0})()

    def execute(self, sql: str, params=None):
        self.statements.append(sql)
        return self

    def commit(self) -> None:
        self.statements.append("COMMIT")

    def rollback(self) -> None:
        self.statements.append("ROLLBACK")

    def close(self) -> None:
        self.closed = True


class FakeServer:
    """Maps DSN -> account, tracks concurrent live connections."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.live = 0
        self.max_live = 0
        self.bad_dsns: set[str] = set()
        self.conns: list[FakeConn] = []

    def connect(self, dsn: str) -> FakeConn:
        with self.lock:
            self.live += 1
            self.max_live = max(self.max_live, self.live)
        if dsn in self.bad_dsns:
            with self.lock:
                self.live -= 1
            raise RuntimeError(f"connection refused: {dsn}")
        conn = FakeConn(dsn)
        original_close = conn.close

        def close() -> None:
            if not conn.closed:
                original_close()
                with self.lock:
                    self.live -= 1

        conn.close = close  # type: ignore[method-assign]
        with self.lock:
            self.conns.append(conn)
        return conn

    def fail(self, dsn: str) -> None:
        self.bad_dsns.add(dsn)


OLD = Account("old", "dsn://old")
NEW = Account("new", "dsn://new")


def wait_until(pred, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(0.01)
    return False


class SwitchPoolTests(unittest.TestCase):
    def setUp(self) -> None:
        self.server = FakeServer()
        self.pool = SwitchPool(OLD, size=2, connect=self.server.connect)

    def tearDown(self) -> None:
        self.pool.close()

    def test_never_exceeds_two_connections(self) -> None:
        leases = []
        for i in range(2):
            _conn, account, lease = self.pool.acquire(f"job{i}")
            self.assertEqual(account, OLD)
            leases.append(lease)
        results: list[str] = []
        waiter = threading.Thread(
            target=lambda: results.append(self.pool.acquire("job3")[1].label)
        )
        waiter.start()
        time.sleep(0.1)
        self.assertEqual(self.server.live, 2)
        leases.pop().release()
        waiter.join(2)
        self.assertEqual(results, ["old"])
        self.assertEqual(self.server.live, 2)
        self.assertLessEqual(self.server.max_live, 2)

    def test_probe_occupies_a_slot(self) -> None:
        _c, _a, lease = self.pool.acquire("job1")
        probe_started = threading.Event()

        def slow_connect(dsn: str) -> FakeConn:
            probe_started.set()
            time.sleep(0.3)
            return self.server.connect(dsn)

        self.pool._connect = slow_connect  # type: ignore[attr-defined]
        self.pool.request_switch(NEW)
        self.assertTrue(probe_started.wait(2))
        # While the probe holds the second slot, a third request must wait.
        results: list[str] = []
        waiter = threading.Thread(
            target=lambda: results.append(self.pool.acquire("job2")[1].label)
        )
        waiter.start()
        time.sleep(0.1)
        self.assertEqual(results, [])
        self.assertLessEqual(self.server.live, 2)
        lease.release()
        waiter.join(3)
        self.assertEqual(results, ["new"])
        self.assertLessEqual(self.server.max_live, 2)

    def test_successful_switch_applies_to_queued_jobs(self) -> None:
        _c, _a, a = self.pool.acquire("A")
        _c, _a, b = self.pool.acquire("B")
        account_seen: dict[str, str] = {}

        def queued() -> None:
            _conn, account, lease = self.pool.acquire("queued")
            account_seen["queued"] = account.label
            lease.release()

        t = threading.Thread(target=queued)
        t.start()
        time.sleep(0.1)
        self.assertNotIn("queued", account_seen)
        self.pool.request_switch(NEW)
        time.sleep(0.1)
        snapshot = self.pool.snapshot()
        self.assertEqual(snapshot["switch"]["status"], "waiting")
        a.release()  # frees a slot -> probe first, then queued job gets new account
        t.join(3)
        self.assertEqual(account_seen.get("queued"), "new")
        self.assertEqual(self.pool.snapshot()["switch"]["status"], "succeeded")
        # B was borrowed before the switch and simply commits on its old account.
        b.release()
        self.assertLessEqual(self.server.max_live, 2)

    def test_failed_switch_keeps_queued_jobs_on_old_account(self) -> None:
        self.server.fail("dsn://new")
        _c, _a, a = self.pool.acquire("A")
        _c, _a, b = self.pool.acquire("B")
        seen: dict[str, str] = {}

        def queued() -> None:
            _conn, account, lease = self.pool.acquire("queued")
            seen["queued"] = account.label
            lease.release()

        t = threading.Thread(target=queued)
        t.start()
        time.sleep(0.1)
        self.pool.request_switch(NEW)
        time.sleep(0.1)
        a.release()
        t.join(3)
        self.assertTrue(wait_until(lambda: self.pool.snapshot()["switch"]["status"] == "failed"))
        self.assertEqual(seen.get("queued"), "old")
        self.assertEqual(self.pool.snapshot()["current_account"], "old")
        self.assertLessEqual(self.server.max_live, 2)
        b.release()

    def test_second_switch_rejected_while_pending(self) -> None:
        _c, _a, a = self.pool.acquire("A")
        _c, _a, b = self.pool.acquire("B")
        self.pool.request_switch(NEW)
        with self.assertRaises(SwitchInProgress):
            self.pool.request_switch(Account("other", "dsn://other"))
        a.release()
        b.release()

    def test_switching_with_free_slot_probes_immediately(self) -> None:
        self.pool.request_switch(NEW)
        self.assertTrue(
            wait_until(lambda: self.pool.snapshot()["switch"]["status"] == "succeeded")
        )
        self.assertEqual(self.pool.snapshot()["current_account"], "new")
        _conn, account, lease = self.pool.acquire("after")
        self.assertEqual(account, NEW)
        lease.release()

    def test_close_wakes_waiters(self) -> None:
        _c, _a, a = self.pool.acquire("A")
        _c, _a, b = self.pool.acquire("B")
        errors: list[BaseException] = []

        def queued() -> None:
            try:
                self.pool.acquire("queued", timeout=None)
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        t = threading.Thread(target=queued)
        t.start()
        time.sleep(0.1)
        self.pool.close()
        t.join(3)
        self.assertTrue(any(isinstance(e, PoolClosed) for e in errors))
        a.release()
        b.release()


if __name__ == "__main__":
    unittest.main()
