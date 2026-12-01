"""Flask drill page: inbound orders with a two-connection account switch."""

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

app = Flask(__name__)
_state: "DrillState | None" = None


class DrillState:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._lock = threading.Lock()
        self._reset_lock = threading.RLock()
        self.pool = self._build_pool()
        self.jobs = JobRegistry(self.pool)

    def _build_pool(self) -> SwitchPool:
        cfg = self.settings
        return SwitchPool(
            current_account=Account(cfg.old_label, cfg.old_dsn),
            size=2,
            connect=cfg.connect,
        )

    def reset(self) -> None:
        with self._reset_lock:
            with self._lock:
                old_pool, old_jobs = self.pool, self.jobs
            # Let every suspended job roll back, then the probe (if any) settle,
            # so no old connection is alive when the fresh pool opens its own.
            old_jobs.shutdown()
            old_pool.close()
            with self._lock:
                self.pool = self._build_pool()
                self.jobs = JobRegistry(self.pool)
                pool = self.pool
            # Truncate through one of the new pool's two slots -- never a third
            # connection.
            conn, _account, lease = pool.acquire("重置清理", timeout=15)
            try:
                conn.execute("TRUNCATE TABLE orders")
                conn.commit()
            finally:
                lease.release()

    def create_job(self, note: str) -> dict:
        with self._reset_lock:
            return self.jobs.create(note).snapshot()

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
            pool, jobs = self.pool, self.jobs
        state = pool.snapshot()
        state.update(
            {
                "jobs": jobs.snapshots(),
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
        job.commit() if action == "commit" else job.abort()
    except JobError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 409
    return jsonify({"ok": True, "job": job.snapshot()})


@app.post("/api/jobs/<int:job_id>/commit")
def api_commit(job_id: int):
    return _resolve_job(job_id, "commit")


@app.post("/api/jobs/<int:job_id>/abort")
def api_abort(job_id: int):
    return _resolve_job(job_id, "abort")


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
