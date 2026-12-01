"""A two-connection pool with account switching ("换号") semantics.

Drill rules implemented here
----------------------------
* The pool owns at most two PostgreSQL connections.  A test connection used by
  a switch attempt occupies a slot too.
* Once a switch is accepted, a slot that becomes free is used for the test
  connection *before* it is handed to any queued inbound request.
* Connections already lent out are never touched: their transaction commits
  normally, still on the account it was opened with.
* If the test connection succeeds, the pool's current account becomes the new
  one.  Every inbound request that has not yet borrowed a connection -- queued
  ones included -- is opened with the new account.
* If the test connection fails, the attempt is reported as failed and queued
  inbound requests continue with the old account.

The scheduler thread is the only place slots are handed out or probed, so the
number of open/opening connections can never exceed the slot count.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

try:  # psycopg is only needed for real connections; tests may inject a fake.
    import psycopg
    from psycopg import pq
except Exception:  # pragma: no cover - allows pure-logic use without psycopg
    psycopg = None  # type: ignore[assignment]
    pq = None  # type: ignore[assignment]


class PoolClosed(RuntimeError):
    """The pool has been closed."""


class PoolTimeout(RuntimeError):
    """No slot became available within the requested time."""


class SwitchInProgress(RuntimeError):
    """Another switch attempt is still waiting for a slot or probing."""


@dataclass(frozen=True)
class Account:
    """A set of connection settings.  ``label`` is what the UI displays."""

    label: str
    dsn: str


@dataclass
class Slot:
    index: int
    state: str = "free"  # free | reserved | borrowed | probing | closing
    conn: Any = None
    account: Optional[str] = None


@dataclass
class Waiter:
    label: str
    slot: Optional[Slot] = None
    account: Optional[Account] = None
    error: Optional[BaseException] = None


@dataclass
class SwitchAttempt:
    id: int
    account: Account
    requested_at: float
    status: str = "waiting"  # waiting | probing | succeeded | failed
    error: Optional[str] = None
    resolved_at: Optional[float] = None


def make_connect(connect_timeout: float = 3.0) -> Callable[[str], Any]:
    if psycopg is None:  # pragma: no cover
        raise RuntimeError("psycopg is required to open real connections")
    return lambda dsn: psycopg.connect(dsn, connect_timeout=connect_timeout)


class SwitchPool:
    def __init__(
        self,
        current_account: Account,
        size: int = 2,
        connect: Optional[Callable[[str], Any]] = None,
    ) -> None:
        if size < 1:
            raise ValueError("pool size must be at least 1")
        self._connect = connect or make_connect()
        self._cv = threading.Condition()
        self._slots = [Slot(index=i) for i in range(size)]
        self._queue: deque[Waiter] = deque()
        self._current = current_account
        self._candidate: Optional[Account] = None
        self._attempt: Optional[SwitchAttempt] = None
        self._attempt_seq = 0
        self._attempts: deque[SwitchAttempt] = deque(maxlen=50)
        self._events: deque[dict] = deque(maxlen=200)
        self._event_seq = 0
        self._closed = False
        self._driver = threading.Thread(
            target=self._drive, name="switch-pool-driver", daemon=True
        )
        self._driver.start()

    # ------------------------------------------------------------------ public

    @property
    def size(self) -> int:
        return len(self._slots)

    @property
    def current_account(self) -> Account:
        with self._cv:
            return self._current

    def acquire(
        self, label: str, timeout: Optional[float] = 120.0
    ) -> tuple[Any, Account, "Lease"]:
        """Borrow a slot and open a connection on the account chosen at grant time.

        When both slots are busy the caller waits in FIFO order.  When a switch
        attempt is pending, the scheduler probes it before handing out slots.
        """
        waiter = Waiter(label=label)
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._cv:
            if self._closed:
                raise PoolClosed("application is shutting down")
            self._queue.append(waiter)
            self._log("queue", f"{label} 进入连接队列")
            self._cv.notify_all()
            while waiter.slot is None and waiter.error is None and not self._closed:
                if deadline is None:
                    self._cv.wait()
                    continue
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._cv.wait(remaining)
            if waiter.slot is None:
                try:
                    self._queue.remove(waiter)
                except ValueError:
                    pass
                if waiter.error is not None:
                    raise waiter.error
                if self._closed:
                    raise PoolClosed("application is shutting down")
                self._log("timeout", f"{label} 等待连接超时")
                raise PoolTimeout(f"{label} 等待数据库连接超时")
            slot = waiter.slot
            account = waiter.account
            assert account is not None

        # Connect outside the lock: a slow handshake must not stall status reads.
        try:
            conn = self._connect(account.dsn)
        except BaseException as exc:
            with self._cv:
                slot.state = "free"
                slot.conn = None
                slot.account = None
                self._log(
                    "connect-failed",
                    f"{label} 使用 {account.label} 建连失败：{_short(exc)}",
                )
                self._cv.notify_all()
            raise
        with self._cv:
            if self._closed:
                _silent_close(conn)
                raise PoolClosed("application is shutting down")
            slot.conn = conn
            slot.state = "borrowed"
            slot.account = account.label
            self._log("acquired", f"{label} 借到连接（{account.label}）")
            self._cv.notify_all()
        return conn, account, Lease(self, slot)

    def request_switch(self, account: Account) -> SwitchAttempt:
        """Accept a switch; the probe runs asynchronously when a slot is free."""
        with self._cv:
            if self._closed:
                raise PoolClosed("application is shutting down")
            if self._candidate is not None:
                current = self._attempt.account.label if self._attempt else ""
                raise SwitchInProgress(f"换号到 {current} 仍在等待试连")
            self._attempt_seq += 1
            attempt = SwitchAttempt(
                id=self._attempt_seq, account=account, requested_at=time.time()
            )
            self._attempts.append(attempt)
            self._attempt = attempt
            self._candidate = account
            self._log(
                "switch-accepted",
                f"受理换号：{self._current.label} → {account.label}",
            )
            self._cv.notify_all()
            return attempt

    def close(self) -> None:
        with self._cv:
            if self._closed:
                return
            self._closed = True
            for waiter in self._queue:
                waiter.error = PoolClosed("application is shutting down")
            self._queue.clear()
            if self._attempt is not None and self._attempt.status in (
                "waiting",
                "probing",
            ):
                self._attempt.status = "failed"
                self._attempt.error = "应用退出，试连取消"
                self._attempt.resolved_at = time.time()
            self._cv.notify_all()
            conns = [(slot, slot.conn) for slot in self._slots]
            for slot, _ in conns:
                slot.conn = None
                slot.account = None
                slot.state = "free"
        for _, conn in conns:
            if conn is not None:
                _silent_close(conn)
        self._driver.join(timeout=5)

    # ------------------------------------------------------------------ driver

    def _drive(self) -> None:
        while True:
            probe: Optional[tuple[Slot, SwitchAttempt, Account]] = None
            with self._cv:
                while not self._closed:
                    if self._candidate is not None:
                        slot = self._first_free_slot()
                        if slot is not None:
                            slot.state = "probing"
                            assert self._attempt is not None
                            self._attempt.status = "probing"
                            probe = (slot, self._attempt, self._candidate)
                            self._log(
                                "probing",
                                f"拿到空闲名额，开始试连账号 {self._candidate.label}",
                            )
                            break
                    elif self._queue:
                        slot = self._first_free_slot()
                        if slot is not None:
                            waiter = self._queue.popleft()
                            slot.state = "reserved"
                            waiter.slot = slot
                            waiter.account = self._current
                            self._log(
                                "scheduled",
                                f"{waiter.label} 获准使用 {self._current.label} 建连",
                            )
                            self._cv.notify_all()
                            continue
                    self._cv.wait()
                if self._closed:
                    return
            if probe is not None:
                self._run_probe(*probe)

    def _run_probe(self, slot: Slot, attempt: SwitchAttempt, account: Account) -> None:
        error: Optional[BaseException] = None
        conn = None
        try:
            conn = self._connect(account.dsn)
            # A DSN can be syntactically valid yet unusable (missing role,
            # permissions, unreachable host).  Run one trivial statement so the
            # probe verdict reflects a working account, not just a handshake.
            conn.execute("SELECT 1")
        except BaseException as exc:
            error = exc
        finally:
            _silent_close(conn)
        with self._cv:
            slot.state = "free"
            slot.conn = None
            slot.account = None
            self._candidate = None
            attempt.resolved_at = time.time()
            if self._closed:
                attempt.status = "failed"
                attempt.error = "应用退出，试连取消"
            elif error is None:
                self._current = account
                attempt.status = "succeeded"
                attempt.error = None
                self._log(
                    "switch-succeeded",
                    f"试连成功，当前账号切换为 {account.label}；排队入库将使用新账号",
                )
            else:
                attempt.status = "failed"
                attempt.error = _short(error)
                self._log(
                    "switch-failed",
                    f"试连账号 {account.label} 失败：{_short(error)}；"
                    f"排队入库继续使用 {self._current.label}",
                )
            self._cv.notify_all()

    def _first_free_slot(self) -> Optional[Slot]:
        for slot in self._slots:
            if slot.state == "free":
                return slot
        return None

    # ------------------------------------------------------------------ release

    def _release(self, slot: Slot) -> None:
        with self._cv:
            if slot.state != "borrowed":
                return
            slot.state = "closing"
            conn = slot.conn
        _silent_close(conn)
        with self._cv:
            if slot.state != "closing":
                return
            slot.conn = None
            slot.account = None
            slot.state = "free"
            self._log("released", f"名额 {slot.index + 1} 归还")
            self._cv.notify_all()

    # ------------------------------------------------------------------ views

    def log(self, kind: str, message: str) -> None:
        """Record an application-level event into the same feed as pool events."""
        with self._cv:
            self._log(kind, message)

    def _log(self, kind: str, message: str) -> None:
        self._event_seq += 1
        self._events.appendleft(
            {"seq": self._event_seq, "kind": kind, "message": message, "at": time.time()}
        )

    def snapshot(self) -> dict:
        with self._cv:
            slots = [
                {
                    "index": slot.index,
                    "state": slot.state,
                    "account": slot.account,
                    "transaction": _in_transaction(slot.conn),
                }
                for slot in self._slots
            ]
            return {
                "size": self.size,
                "current_account": self._current.label,
                "candidate_account": (
                    self._candidate.label if self._candidate else None
                ),
                "switch": _attempt_view(self._attempt),
                "attempts": [_attempt_view(a) for a in reversed(self._attempts)],
                "slots": slots,
                # Every non-free slot corresponds to a connection that is open or
                # about to be opened, so this is the app's real connection count.
                "occupied": sum(1 for s in slots if s["state"] != "free"),
                "queue": [w.label for w in self._queue],
                "events": list(self._events),
            }


class Lease:
    """A borrowed slot.  ``release`` is idempotent."""

    def __init__(self, pool: SwitchPool, slot: Slot) -> None:
        self._pool = pool
        self._slot = slot
        self._lock = threading.Lock()
        self._done = False

    def release(self) -> None:
        with self._lock:
            if self._done:
                return
            self._done = True
        self._pool._release(self._slot)

    def __enter__(self) -> "Lease":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()


def _attempt_view(attempt: Optional[SwitchAttempt]) -> Optional[dict]:
    if attempt is None:
        return None
    return {
        "id": attempt.id,
        "account": attempt.account.label,
        "status": attempt.status,
        "error": attempt.error,
        "requested_at": attempt.requested_at,
        "resolved_at": attempt.resolved_at,
    }


def _short(exc: BaseException) -> str:
    text = str(exc).strip().splitlines()
    return text[0] if text else exc.__class__.__name__


def _silent_close(conn: Any) -> None:
    if conn is None:
        return
    try:
        conn.close()
    except Exception:
        pass


def _in_transaction(conn: Any) -> bool:
    if conn is None:
        return False
    try:
        if pq is not None:
            return conn.info.transaction_status != pq.TransactionStatus.IDLE
        return bool(conn.info.transaction_status)
    except Exception:
        return False
