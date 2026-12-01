"""Background inbound-request jobs used by the drill page.

Each inbound job borrows a pool slot, opens a transaction, inserts one order
and then *suspends* until the operator commits or rolls it back.  The account
shown for the job is read from PostgreSQL itself (``current_user``) inside the
open transaction, so it reflects the connection that is really in use.
"""

from __future__ import annotations

import itertools
import threading
import time
from typing import Any, Optional

from .pool import Lease, PoolTimeout, SwitchPool


class JobError(RuntimeError):
    """The job cannot perform the requested action in its current state."""


class InboundJob:
    def __init__(self, job_id: int, label: str, note: str, pool: SwitchPool) -> None:
        self.id = job_id
        self.label = label
        self.note = note
        self._pool = pool
        self._lock = threading.Lock()
        self._commit = threading.Event()
        self._action: Optional[str] = None
        self._cancel_requested = False
        self.state = "queued"  # queued|borrowed|suspended|committing|committed|aborted|failed
        self.account_label: Optional[str] = None
        self.db_user: Optional[str] = None
        self.order_no: Optional[str] = None
        self.error: Optional[str] = None
        self.created_at = time.time()
        self.suspended_at: Optional[float] = None
        self.resolved_at: Optional[float] = None
        self._thread = threading.Thread(
            target=self._run, name=f"inbound-{job_id}", daemon=True
        )

    def start(self) -> None:
        self._thread.start()

    # ------------------------------------------------------------------ worker

    def _run(self) -> None:
        lease: Optional[Lease] = None
        conn: Any = None
        abandoned = False
        try:
            conn, account, lease = self._pool.acquire(self.label, timeout=None)
            with self._lock:
                if self._cancel_requested:
                    # Shutdown happened while this job was queued: give the slot back
                    # immediately instead of suspending with a transaction open.
                    abandoned = True
                    self.state = "aborted"
                    self.resolved_at = time.time()
                else:
                    self.state = "borrowed"
                    self.account_label = account.label
            if abandoned:
                return
            # Reading current_user from the server is the ground truth for the
            # "actual account used by this transaction".
            row = conn.execute("SELECT current_user").fetchone()
            db_user = str(row[0])
            order_no = f"ORD-{int(self.created_at * 1000)}-{self.id:03d}"
            conn.execute(
                "INSERT INTO orders (order_no, account_label, db_user, note) "
                "VALUES (%s, %s, %s, %s)",
                (order_no, account.label, db_user, self.note),
            )
            with self._lock:
                if self._cancel_requested:
                    abandoned = True
                else:
                    self.db_user = db_user
                    self.order_no = order_no
                    self.state = "suspended"
                    self.suspended_at = time.time()
            if abandoned:
                conn.rollback()
                return
            self._commit.wait()
            action = self._action or "commit"
            with self._lock:
                self.state = "committing" if action == "commit" else "aborting"
            if action == "commit":
                conn.commit()
                with self._lock:
                    self.state = "committed"
                    self.resolved_at = time.time()
            else:
                conn.rollback()
                with self._lock:
                    self.state = "aborted"
                    self.resolved_at = time.time()
        except BaseException as exc:
            with self._lock:
                self.state = "failed"
                self.error = _short(exc)
                self.resolved_at = time.time()
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
        finally:
            if lease is not None:
                lease.release()

    # ------------------------------------------------------------------ actions

    def _resolve(self, action: str) -> None:
        with self._lock:
            if self.state != "suspended":
                raise JobError(f"{self.label} 当前状态为 {self.state}，不能提交或回滚")
            self._action = action
            self.state = "committing" if action == "commit" else "aborting"
        self._commit.set()

    def commit(self) -> None:
        self._resolve("commit")

    def abort(self) -> None:
        self._resolve("abort")

    def cancel_for_shutdown(self) -> None:
        """Unblock a job regardless of state; safe to call on queued jobs."""
        with self._lock:
            self._cancel_requested = True
            if self.state == "suspended":
                self._action = "abort"
                self.state = "aborting"
        self._commit.set()

    # ------------------------------------------------------------------ view

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "id": self.id,
                "label": self.label,
                "note": self.note,
                "state": self.state,
                "account": self.account_label,
                "db_user": self.db_user,
                "order_no": self.order_no,
                "error": self.error,
                "created_at": self.created_at,
                "suspended_at": self.suspended_at,
                "resolved_at": self.resolved_at,
            }


class JobRegistry:
    def __init__(self, pool: SwitchPool) -> None:
        self._pool = pool
        self._lock = threading.Lock()
        self._seq = itertools.count(1)
        self._jobs: list[InboundJob] = []

    def create(self, note: str = "") -> InboundJob:
        with self._lock:
            job_id = next(self._seq)
            label = f"入库#{job_id}"
            job = InboundJob(job_id, label, note.strip(), self._pool)
            self._jobs.append(job)
        job.start()
        return job

    def get(self, job_id: int) -> Optional[InboundJob]:
        with self._lock:
            return next((job for job in self._jobs if job.id == job_id), None)

    def snapshots(self) -> list[dict]:
        with self._lock:
            jobs = list(self._jobs)
        return [job.snapshot() for job in reversed(jobs)]

    def shutdown(self, timeout: float = 10.0) -> None:
        """Abort every unresolved job and wait for its thread to release the slot."""
        with self._lock:
            jobs = list(self._jobs)
        for job in jobs:
            job.cancel_for_shutdown()
        deadline = time.monotonic() + timeout
        for job in jobs:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            job._thread.join(timeout=remaining)  # noqa: SLF001 - registry owns jobs

    def cancel_all(self) -> None:
        """Signal every job to stop, without waiting for their threads."""
        with self._lock:
            jobs = list(self._jobs)
        for job in jobs:
            job.cancel_for_shutdown()

def _short(exc: BaseException) -> str:
    text = str(exc).strip().splitlines()
    return text[0] if text else exc.__class__.__name__
