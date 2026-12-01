"""Background inbound-request jobs used by the drill page.

Each inbound job borrows a pool slot, opens a transaction, inserts one order
and then *suspends* until the operator commits, rolls it back, or hands it over
to the next shift.  The account shown for the job is read from PostgreSQL
itself (``current_user``) inside the open transaction, so it reflects the
connection that is really in use.

Handover reuses the connection the suspended transaction already borrowed --
it never opens a third one:

1. set a SAVEPOINT (so a failed registration can restore the suspended order);
2. delete the not-yet-committed order row and insert a ``handover_todos`` row;
3. COMMIT the todo and release the slot.

If anything fails before that commit, the savepoint is rolled back and the
original suspended transaction stays usable, so the operator can still commit
or roll it back.
"""

from __future__ import annotations

import itertools
import threading
import time
from typing import Any, Callable, Optional

from .pool import Lease, SwitchPool
from .todos import (
    DELETE_ORDER,
    INSERT_TODO,
    RELEASE_SAVEPOINT,
    ROLLBACK_SAVEPOINT,
    SAVEPOINT,
    Todo,
)


class JobError(RuntimeError):
    """The job cannot perform the requested action in its current state."""


class InboundJob:
    def __init__(
        self,
        job_id: int,
        label: str,
        note: str,
        pool: SwitchPool,
        on_handover: Optional[Callable[["InboundJob", Todo], None]] = None,
    ) -> None:
        self.id = job_id
        self.label = label
        self.note = note
        self._pool = pool
        self._on_handover = on_handover
        self._lock = threading.Lock()
        self._wake = threading.Event()
        self._action: Optional[str] = None
        self._cancel_requested = False
        # queued|borrowed|suspended|committing|aborting|handing_over|
        # handed_over|committed|aborted|failed
        self.state = "queued"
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
        # The connection the worker borrowed; set once acquired (used in tests).
        self._conn: Any = None

    def start(self) -> None:
        self._thread.start()

    # ------------------------------------------------------------------ worker

    def _run(self) -> None:
        lease: Optional[Lease] = None
        conn: Any = None
        abandoned = False
        try:
            conn, account, lease = self._pool.acquire(self.label, timeout=None)
            self._conn = conn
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

            # Wait while suspended for operator decisions.  A failed handover
            # restores this exact suspend point (same open transaction), so the
            # loop keeps running and the next commit/abort is still serviced.
            while True:
                self._wake.wait()
                with self._lock:
                    action = self._action or "commit"
                    if action == "handover":
                        self.state = "handing_over"
                if action == "handover":
                    if self._do_handover(conn, account.label, db_user, order_no):
                        return  # todo committed: transaction ended, slot released
                    # Registration failed and the suspended transaction was
                    # restored; loop back to wait for the next decision.
                    continue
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
                return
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

    def _do_handover(
        self, conn: Any, account_label: str, db_user: str, order_no: str
    ) -> bool:
        """Turn the open transaction into a persisted handover todo.

        Returns True when the todo was committed and the worker should exit;
        False when registration failed and the suspended transaction was
        restored for the operator to keep working with.
        """
        params = {
            "order_no": order_no,
            "note": self.note,
            "db_user": db_user,
            "account_label": account_label,
        }
        try:
            conn.execute(SAVEPOINT)
            conn.execute(DELETE_ORDER, {"order_no": order_no})
            todo_row = conn.execute(INSERT_TODO, params).fetchone()
        except BaseException as exc:
            # Registration never reached COMMIT: restore the suspended order so
            # the operator can still commit or roll the original transaction.
            try:
                conn.execute(ROLLBACK_SAVEPOINT)
            except Exception:
                with self._lock:
                    self.state = "failed"
                    self.error = f"交班登记失败，原事务也已损坏：{_short(exc)}"
                    self.resolved_at = time.time()
                raise
            with self._lock:
                # Atomically clear the pending decision and return to the
                # suspended state while still holding the lock, so a commit or
                # rollback arriving at this moment either sees "handing_over"
                # (and is rejected) or "suspended" (and is accepted) -- never
                # an in-between state the worker has not finished restoring.
                self.state = "suspended"
                self._action = None
                self.error = f"交班登记失败：{_short(exc)}（原事务仍在，可继续提交或回滚）"
            self._wake.clear()
            self._pool.log(
                "handover-failed",
                f"{self.label}（{order_no}）交班登记失败：{_short(exc)}",
            )
            return False
        try:
            conn.execute(RELEASE_SAVEPOINT)
            conn.commit()
        except BaseException as exc:
            with self._lock:
                self.state = "failed"
                self.error = f"交班提交失败：{_short(exc)}"
                self.resolved_at = time.time()
            self._pool.log(
                "handover-failed",
                f"{self.label}（{order_no}）交班提交失败：{_short(exc)}",
            )
            raise
        todo = Todo(
            id=int(todo_row[0]),
            order_no=order_no,
            note=self.note,
            db_user=db_user,
            account_label=account_label,
            status="pending",
            created_at=float(todo_row[1]),
        )
        with self._lock:
            self.state = "handed_over"
            self.error = None
            self.resolved_at = time.time()
        self._pool.log(
            "handover-registered",
            f"{self.label}（{order_no}）已交班：订单未提交，连接已释放，待办留给下一班",
        )
        if self._on_handover is not None:
            self._on_handover(self, todo)
        return True

    # ------------------------------------------------------------------ actions

    def _request_action(self, action: str) -> None:
        """Atomically claim the suspended job for one operator decision.

        Returns once the worker has accepted the request.  A request made while
        a previous handover is still being registered (or being rolled back)
        is rejected with JobError instead of racing the worker's state change.
        """
        with self._lock:
            if self.state != "suspended":
                raise JobError(
                    f"{self.label} 当前状态为 {self.state}，不能提交、回滚或交班"
                )
            self._action = action
            if action != "handover":
                self.state = "committing" if action == "commit" else "aborting"
        self._wake.set()

    def handover(self) -> None:
        """Request conversion of the suspended transaction into a handover todo."""
        self._request_action("handover")

    def commit(self) -> None:
        self._request_action("commit")

    def abort(self) -> None:
        self._request_action("abort")

    def cancel_for_shutdown(self) -> None:
        """Unblock a job regardless of state; safe to call on queued jobs."""
        with self._lock:
            self._cancel_requested = True
            if self.state == "suspended":
                self._action = "abort"
                self.state = "aborting"
        self._wake.set()

    def wait_until_settled(self, timeout: Optional[float] = None) -> bool:
        """Wait for a handover request to finish (success or restored suspend)."""
        self._thread.join(timeout=timeout)
        return not self._thread.is_alive()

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
    def __init__(
        self,
        pool: SwitchPool,
        on_handover: Optional[Callable[["InboundJob", Todo], None]] = None,
    ) -> None:
        self._pool = pool
        self._on_handover = on_handover
        self._lock = threading.Lock()
        self._seq = itertools.count(1)
        self._jobs: list[InboundJob] = []

    def create(self, note: str = "") -> InboundJob:
        with self._lock:
            job_id = next(self._seq)
            label = f"入库#{job_id}"
            job = InboundJob(
                job_id, label, note.strip(), self._pool, self._on_handover
            )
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
