"""Unit tests for shift-handover job semantics, using fake connections.

Run from the repository root:

    python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import threading
import time
import unittest

from webapp.jobs import InboundJob, JobError, JobRegistry
from webapp.pool import Account, SwitchPool

OLD = Account("旧账号", "dsn://old")


class FakeCursor:
    def __init__(self, conn: "FakeTxConn") -> None:
        self.conn = conn
        self._rowcount = 0

    @property
    def rowcount(self) -> int:
        return self._rowcount

    def execute(self, sql: str, params=None):
        self.conn.statements.append((sql, params))
        token = sql.split()[0].upper()
        if token == "INSERT":
            if "handover_todos" in sql and self.conn.server.fail_todo_insert:
                raise RuntimeError("permission denied for table handover_todos")
            self._rowcount = 1
        elif token == "UPDATE":
            # Mimic the conditional decision UPDATE: first call wins the row.
            if self.conn.server.todo_status == "pending":
                self.conn.server.todo_status = params["status"]
                self._rowcount = 1
            else:
                self._rowcount = 0
        return self

    def fetchone(self):
        return (7, 1700000000.0)

    def fetchall(self):
        return []


class FakeTxConn:
    """psycopg-like connection with savepoint and transaction bookkeeping."""

    def __init__(self, server: "FakeServer", dsn: str) -> None:
        self.server = server
        self.dsn = dsn
        self.closed = False
        self.statements: list[tuple[str, object]] = []
        self.savepoints: set[str] = set()
        self.commits = 0
        self.rollbacks = 0
        self._inserted_orders: set[str] = set()
        self.info = type("Info", (), {"transaction_status": 2})()

    def execute(self, sql: str, params=None):
        cur = FakeCursor(self)
        return cur.execute(sql, params)

    def commit(self) -> None:
        self.commits += 1
        self.statements.append(("COMMIT", None))

    def rollback(self) -> None:
        self.rollbacks += 1
        self.statements.append(("ROLLBACK", None))

    def close(self) -> None:
        if not self.closed:
            self.closed = True
            with self.server.lock:
                self.server.live -= 1


class FakeServer:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.live = 0
        self.max_live = 0
        self.fail_todo_insert = False
        self.todo_status = "pending"

    def connect(self, dsn: str) -> FakeTxConn:
        with self.lock:
            self.live += 1
            self.max_live = max(self.max_live, self.live)
        return FakeTxConn(self, dsn)


def wait_until(pred, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(0.01)
    return False


class HandoverJobTests(unittest.TestCase):
    def setUp(self) -> None:
        self.server = FakeServer()
        self.pool = SwitchPool(OLD, size=2, connect=self.server.connect)

    def tearDown(self) -> None:
        self.pool.close()

    def _suspended_job(self, note="交班单测") -> InboundJob:
        registry = JobRegistry(self.pool)
        job = registry.create(note)
        self.assertTrue(wait_until(lambda: job.snapshot()["state"] == "suspended"))
        return job

    def test_handover_commits_todo_and_releases_slot(self) -> None:
        job = self._suspended_job()
        self.assertEqual(self.pool.snapshot()["occupied"], 1)
        job.handover()
        self.assertTrue(wait_until(lambda: job.snapshot()["state"] == "handed_over"))
        self.assertTrue(wait_until(lambda: self.pool.snapshot()["occupied"] == 0))
        # The handover reused the already-borrowed connection and committed on it.
        self.assertEqual(job._conn.commits, 1)  # noqa: SLF001
        sql_tokens = [s[0].split()[0].upper() for s in job._conn.statements]  # noqa: SLF001
        self.assertIn("SAVEPOINT", sql_tokens)
        self.assertIn("COMMIT", sql_tokens)
        self.assertNotIn("ROLLBACK", sql_tokens)
        self.assertLessEqual(self.server.max_live, 2)

    def test_handover_failure_restores_suspended_and_keeps_transaction(self) -> None:
        job = self._suspended_job()
        self.server.fail_todo_insert = True
        job.handover()
        self.assertTrue(
            wait_until(lambda: "交班登记失败" in (job.snapshot()["error"] or ""))
        )
        snap = job.snapshot()
        self.assertEqual(snap["state"], "suspended")
        self.assertIn("交班登记失败", snap["error"] or "")
        # No commit happened while the registration was failing.
        self.assertEqual(job._conn.commits, 0)  # noqa: SLF001
        # The original transaction is still serviceable: a commit now works.
        job.commit()
        self.assertTrue(wait_until(lambda: job.snapshot()["state"] == "committed"))
        self.assertEqual(job._conn.commits, 1)  # noqa: SLF001

    def test_action_rejected_while_handing_over(self) -> None:
        job = self._suspended_job()
        # Drive the worker into handing_over, then a competing commit is rejected.
        with job._lock:  # noqa: SLF001
            job._action = "handover"
            job.state = "handing_over"
        with self.assertRaises(JobError):
            job.commit()
        with self.assertRaises(JobError):
            job.abort()
        with self.assertRaises(JobError):
            job.handover()
        # Let the worker finish a normal handover so tearDown stays clean.
        with job._lock:  # noqa: SLF001
            job.state = "suspended"
        job._wake.set()  # noqa: SLF001
        self.assertTrue(wait_until(lambda: job.snapshot()["state"] == "handed_over"))

    def test_handed_over_job_cannot_commit_or_abort(self) -> None:
        job = self._suspended_job()
        job.handover()
        self.assertTrue(wait_until(lambda: job.snapshot()["state"] == "handed_over"))
        with self.assertRaises(JobError):
            job.commit()
        with self.assertRaises(JobError):
            job.abort()


if __name__ == "__main__":
    unittest.main()
