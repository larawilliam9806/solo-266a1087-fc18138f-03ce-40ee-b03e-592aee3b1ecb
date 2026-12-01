"use strict";

const $ = (sel) => document.querySelector(sel);
const esc = (v) =>
  String(v ?? "").replace(/[&<>"']/g, (c) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  })[c]);

const STATE_LABEL = {
  queued: "排队中",
  borrowed: "已借连接",
  suspended: "已挂起",
  committing: "提交中",
  aborting: "回滚中",
  handing_over: "交班登记中",
  handed_over: "已交班",
  committed: "已提交",
  aborted: "已回滚",
  failed: "失败",
};

const TODO_LABEL = {
  pending: "待处理",
  confirmed: "已确认入库",
  revoked: "已撤销",
};

const SLOT_LABEL = {
  free: "空闲",
  reserved: "分配中",
  borrowed: "已借出",
  probing: "试连中",
  closing: "归还中",
};

const ATTEMPT_LABEL = {
  waiting: "等待名额",
  probing: "试连中",
  succeeded: "试连成功",
  failed: "试连失败",
};

const EVENT_LABEL = {
  queue: "排队",
  scheduled: "放行",
  acquired: "借到",
  "connect-failed": "建连失败",
  released: "归还",
  "switch-accepted": "受理换号",
  probing: "开始试连",
  "switch-succeeded": "换号成功",
  "switch-failed": "换号失败",
  timeout: "等待超时",
  "handover-registered": "交班登记",
  "handover-failed": "交班失败",
  "todo-confirmed": "确认入库",
  "todo-revoked": "撤销待办",
};

const EVENT_CLASS = {
  "switch-succeeded": "ok",
  "switch-failed": "bad",
  probing: "warn",
  "switch-accepted": "info",
  "handover-registered": "ok",
  "handover-failed": "bad",
  "todo-confirmed": "ok",
  "todo-revoked": "warn",
};

let latest = null;
let busy = false;
let lastAttemptId = 0;
let switchWatchUntil = 0;

async function api(path, options) {
  const res = await fetch(path, {
    headers: { "Content-Type": "application/json" },
    ...options,
  });
  let body = {};
  try { body = await res.json(); } catch (_) { /* ignore */ }
  if (!res.ok || body.ok === false) {
    throw new Error(body.error || `请求失败（HTTP ${res.status}）`);
  }
  return body;
}

function toast(message, kind = "ok") {
  const el = $("#toast");
  el.textContent = message;
  el.className = `toast ${kind}`;
  el.hidden = false;
  clearTimeout(toast._timer);
  toast._timer = setTimeout(() => { el.hidden = true; }, 4200);
}

function ago(ts) {
  if (!ts) return "";
  const s = Math.max(0, Math.round(Date.now() / 1000 - ts));
  if (s < 60) return `${s} 秒前`;
  if (s < 3600) return `${Math.floor(s / 60)} 分钟前`;
  return `${Math.floor(s / 3600)} 小时前`;
}

function timeText(ts) {
  if (!ts) return "";
  return new Date(ts * 1000).toLocaleTimeString("zh-CN", { hour12: false });
}

async function poll() {
  try {
    const body = await api("/api/state");
    latest = body.state;
    render(body.state);
    watchSwitch(body.state);
  } catch (err) {
    $("#conn-badge").textContent = "连接 ?? / 2";
  }
}

function render(state) {
  renderHeader(state);
  renderJobs(state);
  renderTodos(state);
  renderSwitch(state);
  renderSlots(state);
  renderOrders(state);
  renderEvents(state);
  if (state.hint && $("#switch-dsn").dataset.touched !== "1") {
    const first = state.switch === null;
    if (first) $("#switch-dsn").value = state.hint.dsn;
  }
  $("#switch-label").dataset.hint = state.hint?.label || "新账号";
}

function renderHeader(state) {
  const badge = $("#conn-badge");
  badge.textContent = `连接 ${state.occupied} / ${state.size}`;
  badge.className = "badge";
  if (state.occupied >= state.size) {
    badge.classList.add("warn");
  }
}

function renderJobs(state) {
  const box = $("#jobs");
  if (!state.jobs.length) {
    box.innerHTML = `<div class="muted" style="padding:6px 2px">还没有入库请求。点“挂起入库 A/B”开始。</div>`;
    return;
  }
  box.innerHTML = state.jobs.map((job) => {
    const pending = ["suspended", "committing", "aborting"].includes(job.state);
    const canCommit = job.state === "suspended";
    const canHandover = job.state === "suspended";
    const acct = job.account
      ? `账号 <b>${esc(job.account)}</b>`
      : `<span class="muted">账号待定</span>`;
    const dbUser = job.db_user
      ? `<span>服务端 current_user <b>${esc(job.db_user)}</b></span>`
      : "";
    const err = job.error ? `<span style="color:var(--bad)">${esc(job.error)}</span>` : "";
    return `
      <div class="job ${job.state === "failed" ? "failed" : ""}">
        <div>
          <div class="job-head">
            <span class="job-title">${esc(job.label)}</span>
            <span class="state ${esc(job.state)}">${esc(STATE_LABEL[job.state] || job.state)}</span>
            ${job.note ? `<span class="job-note">${esc(job.note)}</span>` : ""}
          </div>
          <div class="job-meta">
            ${acct}
            ${dbUser}
            ${job.order_no ? `<span>订单 <b>${esc(job.order_no)}</b></span>` : ""}
            ${job.suspended_at ? `<span>挂起于 ${esc(ago(job.suspended_at))}</span>` : ""}
            ${err}
          </div>
        </div>
        <div class="job-actions">
          <button class="primary" data-commit="${job.id}" ${canCommit ? "" : "disabled"}>提交</button>
          <button class="danger" data-abort="${job.id}" ${pending ? "" : "disabled"}>回滚</button>
          <button class="warn" data-handover="${job.id}" title="转为交班待办并释放该连接" ${canHandover ? "" : "disabled"}>交班</button>
        </div>
      </div>`;
  }).join("");
}

function renderTodos(state) {
  const box = $("#todos");
  const count = state.pending_todos || 0;
  const badge = $("#todo-count");
  badge.textContent = `待处理 ${count}`;
  badge.className = "pill " + (count ? "warn" : "neutral");
  const todos = state.todos || [];
  if (!todos.length) {
    box.innerHTML = `<div class="muted" style="padding:6px 2px">暂无交班待办。挂起一笔入库后点“交班”即可登记。</div>`;
    return;
  }
  box.innerHTML = todos.map((todo) => {
    const pending = todo.status === "pending";
    const statePill = `<span class="state ${esc(todo.status)}">${esc(TODO_LABEL[todo.status] || todo.status)}</span>`;
    return `
      <div class="todo ${esc(todo.status)}">
        <div class="job-head">
          <span class="job-title">订单 ${esc(todo.order_no)}</span>
          ${statePill}
        </div>
        <div class="job-meta">
          <span>经手账号 <b>${esc(todo.db_user)}</b>（${esc(todo.account)}）</span>
          ${todo.note ? `<span>备注：${esc(todo.note)}</span>` : ""}
          <span>交班于 ${esc(ago(todo.created_at))}</span>
          ${todo.decided_at ? `<span>处理于 ${esc(ago(todo.decided_at))}</span>` : ""}
        </div>
        <div class="job-actions">
          <button class="primary" data-todo-confirm="${esc(todo.order_no)}" ${pending ? "" : "disabled"}>确认入库</button>
          <button class="danger" data-todo-revoke="${esc(todo.order_no)}" ${pending ? "" : "disabled"}>撤销</button>
        </div>
      </div>`;
  }).join("");
}

function renderSwitch(state) {
  const pill = $("#switch-status");
  const sw = state.switch;
  if (!sw) {
    pill.textContent = "未受理";
    pill.className = "pill neutral";
  } else {
    pill.textContent = ATTEMPT_LABEL[sw.status] || sw.status;
    pill.className = "pill " + (
      sw.status === "succeeded" ? "ok" :
      sw.status === "failed" ? "bad" :
      sw.status === "probing" ? "warn" : "info"
    );
  }

  const errBox = $("#switch-error");
  if (sw && sw.status === "failed") {
    errBox.hidden = false;
    errBox.textContent = `换号失败：${sw.error || "未知错误"}；排队入库继续使用旧账号。`;
  } else {
    errBox.hidden = true;
  }

  $("#switch-attempts").innerHTML = state.attempts.slice(0, 5).map((a) => {
    const cls = a.status === "succeeded" ? "ok" : a.status === "failed" ? "bad" : "warn";
    const err = a.error ? `<span class="err">${esc(a.error)}</span>` : "";
    return `
      <div class="attempt">
        <span class="pill ${cls}">${esc(ATTEMPT_LABEL[a.status] || a.status)}</span>
        <span>#${a.id} → <b style="color:var(--text)">${esc(a.account)}</b></span>
        <span>${esc(timeText(a.requested_at))}</span>
        ${err}
      </div>`;
  }).join("");
}

function renderSlots(state) {
  const box = $("#slots");
  box.innerHTML = state.slots.map((slot) => {
    const account = slot.account
      ? `账号 <b>${esc(slot.account)}</b>`
      : `<span class="muted">无连接</span>`;
    const tx = slot.transaction ? `<div class="slot-tx">事务执行中 · 不会被换号打断</div>` : "";
    return `
      <div class="slot ${esc(slot.state)}">
        <div class="slot-top">
          <span class="slot-name">名额 ${slot.index + 1}</span>
          <span class="slot-state">${esc(SLOT_LABEL[slot.state] || slot.state)}</span>
        </div>
        <div class="slot-account">${account}</div>
        ${tx}
      </div>`;
  }).join("");

  $("#queue").innerHTML = state.queue.length
    ? state.queue.map((label) => `<span class="chip">${esc(label)}</span>`).join("")
    : `<span class="muted">空</span>`;
}

function renderOrders(state) {
  const box = $("#orders");
  if (!state.orders.length) {
    box.innerHTML = `<div class="muted">暂无已提交订单</div>`;
    return;
  }
  box.innerHTML = state.orders.map((o) => `
    <div class="order">
      <span class="no">${esc(o.order_no)}</span>
      <span class="acct">${esc(o.account || "?")} · ${esc(o.db_user || "?")}</span>
      <span class="db">${esc(o.note || "")}</span>
    </div>`).join("");
}

function renderEvents(state) {
  $("#events").innerHTML = state.events.map((e) => `
    <li data-kind="${esc(e.kind)}">
      <span class="t">${esc(timeText(e.at))}</span>
      <span class="k">${esc(EVENT_LABEL[e.kind] || e.kind)}</span>
      <span>${esc(e.message)}</span>
    </li>`).join("");
}

/**
 * After accepting a switch, poll fast until the attempt resolves.  A switch
 * can legitimately wait a long time for a slot, so we only fast-poll while the
 * attempt is waiting/probing and stop once it resolves.
 */
function watchSwitch(state) {
  const sw = state.switch;
  if (!sw) return;
  if (["waiting", "probing"].includes(sw.status)) {
    switchWatchUntil = Date.now() + 120000;
  } else if (sw.id !== lastAttemptId) {
    lastAttemptId = sw.id;
    if (sw.status === "succeeded") {
      toast(`换号成功：现在使用「${sw.account}」，排队入库将改用新账号`, "ok");
    } else if (sw.status === "failed") {
      toast(`换号失败：${sw.error || "试连未通过"}；排队入库继续使用旧账号`, "bad");
    }
  }
}

async function act(fn, okMessage) {
  if (busy) return;
  busy = true;
  try {
    await fn();
    if (okMessage) toast(okMessage, "ok");
  } catch (err) {
    toast(err.message, "bad");
  } finally {
    busy = false;
    await poll();
  }
}

function noteValue() {
  return $("#job-note").value.trim();
}

document.addEventListener("click", (event) => {
  const handover = event.target.closest("[data-handover]");
  if (handover) {
    if (!confirm("交班将把该挂起入库转为交班待办并释放它占用的连接，原订单不会提交。继续？")) return;
    act(() => api(`/api/jobs/${handover.dataset.handover}/handover`, { method: "POST" }),
        "已交班：待办留给下一班，连接已释放");
    return;
  }
  const commit = event.target.closest("[data-commit]");
  if (commit) {
    act(() => api(`/api/jobs/${commit.dataset.commit}/commit`, { method: "POST" }), "已提交该笔入库");
    return;
  }
  const abort = event.target.closest("[data-abort]");
  if (abort) {
    act(() => api(`/api/jobs/${abort.dataset.abort}/abort`, { method: "POST" }), "已回滚该笔入库");
    return;
  }
  const todoConfirm = event.target.closest("[data-todo-confirm]");
  if (todoConfirm) {
    act(() => api(`/api/todos/${encodeURIComponent(todoConfirm.dataset.todoConfirm)}/confirm`,
                  { method: "POST" }), "已按交班待办确认入库");
    return;
  }
  const todoRevoke = event.target.closest("[data-todo-revoke]");
  if (todoRevoke) {
    if (!confirm("撤销后该交班待办不会写入正式订单表，继续？")) return;
    act(() => api(`/api/todos/${encodeURIComponent(todoRevoke.dataset.todoRevoke)}/revoke`,
                  { method: "POST" }), "已撤销该交班待办");
  }
});

$("#btn-job-a").addEventListener("click", () =>
  act(() => api("/api/jobs", { method: "POST", body: JSON.stringify({ note: noteValue() || "挂起入库" }) }),
      "已发起入库，等它挂起后再操作下一笔"));

$("#btn-job-b").addEventListener("click", () =>
  act(() => api("/api/jobs", { method: "POST", body: JSON.stringify({ note: noteValue() || "挂起入库" }) })));

$("#btn-job-queued").addEventListener("click", () =>
  act(() => api("/api/jobs", { method: "POST", body: JSON.stringify({ note: "排队入库" }) }),
      "已发起排队入库；它没有名额，账号待定"));

$("#switch-form").addEventListener("submit", (event) => {
  event.preventDefault();
  const label = $("#switch-label").value.trim() || "换号目标";
  const dsn = $("#switch-dsn").value.trim();
  act(async () => {
    lastAttemptId = 0;
    await api("/api/switch", { method: "POST", body: JSON.stringify({ label, dsn }) });
    await poll();
  }, "换号已受理");
});

$("#btn-fill-valid").addEventListener("click", () => {
  if (!latest?.valid_dsn) return;
  $("#switch-dsn").value = latest.valid_dsn;
  $("#switch-dsn").dataset.touched = "1";
  $("#switch-label").value = latest.hint?.label || "新账号";
});

$("#btn-fill-invalid").addEventListener("click", () => {
  if (!latest?.invalid_dsn) return;
  $("#switch-dsn").value = latest.invalid_dsn;
  $("#switch-dsn").dataset.touched = "1";
  $("#switch-label").value = "无效配置";
});

$("#switch-dsn").addEventListener("input", (event) => {
  event.target.dataset.touched = "1";
});

$("#btn-reset").addEventListener("click", () => {
  if (latest && latest.pending_todos > 0) {
    toast(`还有 ${latest.pending_todos} 笔交班待办未处理，请先确认入库或撤销后再重置`, "bad");
    return;
  }
  if (!confirm("重置会回滚所有挂起事务、恢复旧账号并清空本次演练记录，继续？")) return;
  act(() => api("/api/reset", { method: "POST" }), "演练已重置");
});

setInterval(poll, 900);
poll();
