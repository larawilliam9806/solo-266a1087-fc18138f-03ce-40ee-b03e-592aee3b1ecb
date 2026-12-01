"""Flask drill page: inbound orders, two-connection pool and shift handover."""

from __future__ import annotations

import threading

from flask import Flask, jsonify, render_template, request

from .config import Settings
from .jobs import JobError, JobRegistry
from .pool import (
    Account,
    PoolClosed,
    PoolTimeout,
    SwitchInProgress,
    SwitchPool,
)
from .todos import OrderBook, PendingTodosError, Todo, TodoError, TodoRegistry

app = Flask(__name__)
_state: "DrillState | None" = None


class DrillState:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._lock = threading.Lock()
        self._reset_lock = threading.RLock()
        self.book = OrderBook()
        self.pool = self._build_pool()
        self.todos = TodoRegistry(self.pool, self.book)
        self.jobs = JobRegistry(self.pool, self._on_handover)
        # Load persisted orders/todos before serving the page, so handover
        # todos created before a restart are immediately actionable.
        self.todos.warm()

    def _build_pool(self) -> SwitchPool:
        cfg = self.settings
        return SwitchPool(
            current_account=Account(cfg.old_label, cfg.old_dsn),
            size=2,
            connect=cfg.connect,
        )

    def _on_handover(self, job, todo: Todo) -> None:
        # Runs on the job's worker thread after the todo was committed.
        self.book.add_todo(todo)

    def reset(self) -> None:
        with self._reset_lock:
            pending = self.book.pending_count()
            if pending:
                raise PendingTodosError(
                    f"还有 {pending} 笔交班待办未处理，请先确认入库或撤销后再重置"
                )
            with self._lock:
                old_pool, old_jobs = self.pool, self.jobs
            # Let every suspended job roll back, then the probe (if any) settle,
            # so no old connection is alive when the fresh pool opens its own.
            old_jobs.shutdown()
            old_pool.close()
            with self._lock:
                self.pool = self._build_pool()
                self.book = OrderBook()
                self.todos = TodoRegistry(self.pool, self.book)
                self.jobs = JobRegistry(self.pool, self._on_handover)
                pool = self.pool
            # Truncate through one of the new pool's two slots -- never a third
            # connection.  No pending todo can exist here (checked above), so
            # truncating both tables is safe.
            conn, _account, lease = pool.acquire("重置清理", timeout=15)
            try:
                conn.execute("TRUNCATE TABLE orders, handover_todos")
                conn.commit()
            finally:
                lease.release()

    def create_job(self, note: str) -> dict:
        with self._reset_lock:
            return self.jobs.create(note).snapshot()

    def handover(self, job_id: int) -> dict:
        with self._reset_lock:
            job = self.jobs.get(job_id)
            if job is None:
                raise JobNotFound("找不到该入库请求")
            try:
                job.handover()
            except JobError:
                raise
            # The worker performs the registration on the connection it already
            # holds.  Wait for it so the response reports the real outcome.
            job.wait_until_settled(timeout=30)
            snap = job.snapshot()
            if snap["state"] != "handed_over":
                # Restored to suspended: the original transaction is still open.
                raise JobError(snap.get("error") or "交班登记失败，原事务仍在，可继续提交或回滚")
            return snap

    def decide_todo(self, order_no: str, action: str) -> dict:
        with self._reset_lock:
            return self.todos.decide(order_no, action)

    def switch(self, payload: dict) -> dict:
        label = str(payload.get("label") or "换号目标").strip()[:60]
        dsn = str(payload.get("dsn") or "").strip()
        if not dsn:
            raise ValueError("请填写数据库连接配置（DSN）")
        if not (dsn.startswith("postgresql://") or dsn.startswith("postgres://")):
            raise ValueError("连接配置必须是 postgresql:// 或 postgres:// 开头的 DSN")
        with self._lock:
            pool = self.pool
        attempt = pool.request_switch(Account(label, dsn))
        return {
            "attempt_id": attempt.id,
            "account": label,
            "status": attempt.status,
        }

    def snapshot(self) -> dict:
        cfg = self.settings
        with self._lock:
            # Take every component from the same generation: a concurrent reset
            # must not mix a new pool with an old order book (or vice versa).
            pool = self.pool
            jobs = self.jobs
            book = self.book
        state = pool.snapshot()
        state.update(
            {
                "jobs": jobs.snapshots(),
                "todos": book.todo_snapshots(),
                "orders": book.order_snapshots(),
                "pending_todos": book.pending_count(),
                "hint": {
                    "label": cfg.candidate_label,
                    "dsn": cfg.candidate_dsn,
                },
                "valid_dsn": cfg.candidate_dsn,
                "invalid_dsn": cfg.invalid_dsn,
                "size": pool.size,
            }
        )
        return state


class JobNotFound(JobError):
    """The referenced inbound job does not exist."""


def get_state() -> DrillState:
    global _state
    if _state is None:
        _state = DrillState(Settings.from_env())
    return _state


@app.get("/")
def index():
    return render_template("index.html")


@app.get("/api/state")
def api_state():
    return jsonify({"ok": True, "state": get_state().snapshot()})


@app.post("/api/jobs")
def api_create_job():
    payload = request.get_json(silent=True) or {}
    note = str(payload.get("note", ""))[:200]
    job = get_state().create_job(note)
    return jsonify({"ok": True, "job": job})


def _resolve_job(job_id: int, action: str):
    job = get_state().jobs.get(job_id)
    if job is None:
        return jsonify({"ok": False, "error": "找不到该入库请求"}), 404
    try:
        if action == "commit":
            job.commit()
        else:
            job.abort()
        # Wait for the worker thread so the response only returns after the
        # transaction has actually committed/rolled back and the slot released.
        job.wait_until_settled(timeout=30)
    except JobError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 409
    snap = job.snapshot()
    if snap["state"] not in ("committed", "aborted"):
        return jsonify({"ok": False, "error": snap.get("error") or "事务处理失败"}), 409
    return jsonify({"ok": True, "job": snap})


@app.post("/api/jobs/<int:job_id>/commit")
def api_commit(job_id: int):
    return _resolve_job(job_id, "commit")


@app.post("/api/jobs/<int:job_id>/abort")
def api_abort(job_id: int):
    return _resolve_job(job_id, "abort")


@app.post("/api/jobs/<int:job_id>/handover")
def api_handover(job_id: int):
    try:
        snap = get_state().handover(job_id)
    except JobNotFound as exc:
        return jsonify({"ok": False, "error": str(exc)}), 404
    except JobError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 409
    return jsonify({"ok": True, "job": snap})


@app.post("/api/todos/<path:order_no>/<any(confirm, revoke):action>")
def api_todo_decide(order_no: str, action: str):
    try:
        todo = get_state().decide_todo(order_no, action)
    except TodoError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 409
    return jsonify({"ok": True, "todo": todo})


@app.post("/api/switch")
def api_switch():
    payload = request.get_json(silent=True) or {}
    try:
        result = get_state().switch(payload)
    except ValueError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 400
    except SwitchInProgress as exc:
        return jsonify({"ok": False, "error": str(exc)}), 409
    except PoolClosed as exc:
        return jsonify({"ok": False, "error": str(exc)}), 503
    return jsonify({"ok": True, "attempt": result})


@app.post("/api/reset")
def api_reset():
    try:
        get_state().reset()
    except PendingTodosError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 409
    except PoolTimeout as exc:
        return jsonify({"ok": False, "error": f"重置失败：{exc}"}), 503
    except Exception as exc:
        return jsonify({"ok": False, "error": f"重置失败：{exc}"}), 500
    return jsonify({"ok": True})


@app.get("/healthz")
def healthz():
    return "ok"


def main() -> None:  # pragma: no cover
    settings = Settings.from_env()
    app.run(host="0.0.0.0", port=settings.port, threaded=True, use_reloader=False)


if __name__ == "__main__":  # pragma: no cover
    main()
