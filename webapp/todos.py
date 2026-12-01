"""Persistent shift-handover todos and the in-process order/todo mirror.

A suspended inbound order can be turned into a *handover todo*.  The todo is
stored in the ``handover_todos`` table, so it survives a web-process restart:
the next shift opens the same page and confirms the inbound order or revokes
it.

Only state-changing operations borrow a pool connection.  The page polls
``/api/state`` constantly -- including while both pool slots are borrowed by
suspended transactions -- so status reads must never open a third connection.
``OrderBook`` is the thread-safe in-memory mirror those reads use; it is warmed
from the database at startup and updated inside every mutating transaction.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Any, Optional

from .pool import PoolTimeout, SwitchPool

# SQL used by InboundJob while turning a suspended transaction into a todo.
# A savepoint protects the still-open inbound transaction: if the registration
# fails, rolling back to it restores the suspended order exactly as it was and
# the operator can still commit or roll the original transaction back.
SAVEPOINT = "SAVEPOINT handover_register"
RELEASE_SAVEPOINT = "RELEASE SAVEPOINT handover_register"
ROLLBACK_SAVEPOINT = "ROLLBACK TO SAVEPOINT handover_register"
DELETE_ORDER = "DELETE FROM orders WHERE order_no = %(order_no)s"
INSERT_TODO = (
    "INSERT INTO handover_todos (order_no, note, db_user, account_label) "
    "VALUES (%(order_no)s, %(note)s, %(db_user)s, %(account_label)s) "
    "RETURNING id, extract(epoch FROM created_at)"
)

INSERT_ORDER_FROM_TODO = (
    "INSERT INTO orders (order_no, account_label, db_user, note) "
    "VALUES (%(order_no)s, %(account_label)s, %(db_user)s, %(note)s)"
)
UPDATE_TODO = (
    "UPDATE handover_todos SET status = %(status)s, decided_at = now() "
    "WHERE order_no = %(order_no)s AND status = 'pending'"
)
SELECT_TODO = "SELECT status FROM handover_todos WHERE order_no = %(order_no)s"


class TodoError(RuntimeError):
    """The todo cannot perform the requested action in its current state."""


class PendingTodosError(RuntimeError):
    """Reset is refused because unresolved handover todos still exist."""


@dataclass
class Todo:
    id: int
    order_no: str
    note: str
    db_user: str
    account_label: str
    status: str  # pending | confirmed | revoked
    created_at: float
    decided_at: Optional[float] = None

    def snapshot(self) -> dict:
        return {
            "id": self.id,
            "order_no": self.order_no,
            "note": self.note,
            "db_user": self.db_user,
            "account": self.account_label,
            "status": self.status,
            "created_at": self.created_at,
            "decided_at": self.decided_at,
        }


class OrderBook:
    """In-memory mirror of committed orders and todos, newest first."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._orders: list[dict] = []
        self._todos: list[Todo] = []

    def replace_all(self, orders: list[dict], todos: list[Todo]) -> None:
        with self._lock:
            self._orders = list(orders)
            self._todos = list(todos)

    def add_order(self, order: dict) -> None:
        with self._lock:
            self._orders.insert(0, order)

    def add_todo(self, todo: Todo) -> None:
        with self._lock:
            self._todos.insert(0, todo)

    def get_todo(self, order_no: str) -> Optional[Todo]:
        with self._lock:
            return next((t for t in self._todos if t.order_no == order_no), None)

    def resolve_todo(self, order_no: str, status: str) -> None:
        with self._lock:
            for todo in self._todos:
                if todo.order_no == order_no:
                    todo.status = status
                    todo.decided_at = time.time()
                    return

    def clear(self) -> None:
        with self._lock:
            self._orders.clear()
            self._todos.clear()

    def pending_count(self) -> int:
        with self._lock:
            return sum(1 for t in self._todos if t.status == "pending")

    def order_snapshots(self) -> list[dict]:
        with self._lock:
            return [dict(o) for o in self._orders]

    def todo_snapshots(self) -> list[dict]:
        with self._lock:
            return [t.snapshot() for t in self._todos]


def _todo_from_row(row: Any) -> Todo:
    return Todo(
        id=int(row[0]),
        order_no=str(row[1]),
        note=str(row[2] or ""),
        db_user=str(row[3]),
        account_label=str(row[4]),
        status=str(row[5]),
        created_at=float(row[6]),
        decided_at=float(row[7]) if row[7] is not None else None,
    )


class TodoRegistry:
    """Loads todos at startup and confirms/revokes them through the pool."""

    def __init__(self, pool: SwitchPool, book: OrderBook) -> None:
        self._pool = pool
        self._book = book

    def warm(self) -> None:
        """Load every committed order and todo once, at process startup."""
        conn, _account, lease = self._pool.acquire("启动加载演练数据", timeout=30)
        try:
            order_rows = conn.execute(
                "SELECT order_no, account_label, db_user, note, "
                "extract(epoch FROM created_at) FROM orders ORDER BY id DESC"
            ).fetchall()
            orders = [
                {
                    "order_no": str(r[0]),
                    "account": str(r[1]),
                    "db_user": str(r[2]),
                    "note": str(r[3] or ""),
                    "created_at": float(r[4]),
                }
                for r in order_rows
            ]
            todo_rows = conn.execute(
                "SELECT id, order_no, note, db_user, account_label, status, "
                "extract(epoch FROM created_at), extract(epoch FROM decided_at) "
                "FROM handover_todos ORDER BY id DESC"
            ).fetchall()
            todos = [_todo_from_row(r) for r in todo_rows]
            self._book.replace_all(orders, todos)
        finally:
            lease.release()

    def decide(self, order_no: str, action: str) -> dict:
        """Confirm (``confirm``) or revoke (``revoke``) one pending todo.

        The conditional UPDATE is the cross-tab mutex: exactly one concurrent
        decision wins the ``status = 'pending'`` row.  The loser rolls back,
        reads the real outcome from the database and reports it without
        changing anything.  No application lock is taken, so two browser tabs
        genuinely race inside the database.
        """
        if action not in ("confirm", "revoke"):
            raise ValueError("unknown todo action")
        todo = self._book.get_todo(order_no)
        if todo is None:
            raise TodoError("找不到该交班待办，请刷新页面后重试")
        if todo.status != "pending":
            raise TodoError(
                f"该待办已{_decision_word(todo.status)}，不能重复操作；请刷新查看实际结果"
            )
        try:
            conn, _account, lease = self._pool.acquire(
                f"{'确认入库' if action == 'confirm' else '撤销待办'} {order_no}",
                timeout=30,
            )
        except PoolTimeout as exc:
            raise TodoError(f"暂时拿不到数据库连接：{exc}") from exc
        try:
            if action == "confirm":
                conn.execute(
                    INSERT_ORDER_FROM_TODO,
                    {
                        "order_no": todo.order_no,
                        "account_label": todo.account_label,
                        "db_user": todo.db_user,
                        "note": todo.note,
                    },
                )
            new_status = "confirmed" if action == "confirm" else "revoked"
            cur = conn.execute(
                UPDATE_TODO, {"status": new_status, "order_no": order_no}
            )
            if cur.rowcount != 1:
                # Another tab/request won the decision first.  Undo our insert
                # (if any) and surface the actual outcome.
                conn.rollback()
                actual = conn.execute(SELECT_TODO, {"order_no": order_no}).fetchone()
                real_status = str(actual[0]) if actual else "unknown"
                self._book.resolve_todo(order_no, real_status)
                raise TodoError(
                    f"该待办已被另一页面{_decision_word(real_status)}，"
                    "本次操作未生效；请刷新查看实际结果"
                )
            conn.commit()
        except TodoError:
            raise
        except BaseException as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            raise TodoError(_short(exc)) from exc
        finally:
            lease.release()

        self._book.resolve_todo(order_no, new_status)
        if action == "confirm":
            self._book.add_order(
                {
                    "order_no": todo.order_no,
                    "account": todo.account_label,
                    "db_user": todo.db_user,
                    "note": todo.note,
                    "created_at": time.time(),
                }
            )
        self._pool.log(
            "todo-confirmed" if action == "confirm" else "todo-revoked",
            f"交班待办 {order_no} 已{'确认入库' if action == 'confirm' else '撤销'}",
        )
        refreshed = self._book.get_todo(order_no)
        assert refreshed is not None
        return refreshed.snapshot()


def _decision_word(status: str) -> str:
    return {
        "confirmed": "确认入库",
        "revoked": "撤销",
        "pending": "挂起",
    }.get(status, status)


def _short(exc: BaseException) -> str:
    text = str(exc).strip().splitlines()
    return text[0] if text else exc.__class__.__name__
