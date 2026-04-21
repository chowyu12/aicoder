// AI Coder demo UI.
// No framework, no bundler. Talks to the Go httpapi via fetch + EventSource.
//
// Layout model:
//   submit form (left)  |  task list (middle)  |  detail + events (right)
//
// Event flow:
//   On load → connect to /api/events/stream (bus-wide SSE).
//   Every bus event nudges:
//     - the task list item's state badge (in place)
//     - if the event's task matches the currently-open one, its events pane.
//   Per-task SSE: we also open /api/tasks/{id}/stream?replay=1 when the user
//   selects a task, so we can show all historical events plus continue live.

(() => {
  const API = '';  // same origin
  const TERMINAL_STATES = new Set([
    'done','plan_err','apply_err','rejected','cancelled','failed',
  ]);

  // ---------- element handles ----------
  const $ = (id) => document.getElementById(id);
  const submitForm = $('submit-form');
  const submitBtn = $('btn-submit');
  const submitHint = $('submit-hint');
  const taskList = $('task-list');
  const detailEmpty = $('detail-empty');
  const detail = $('detail');
  const dId = $('d-id');
  const dTitle = $('d-title');
  const dRepo = $('d-repo');
  const dKind = $('d-kind');
  const dState = $('d-state');
  const dPrompt = $('d-prompt');
  const dPlanEmpty = $('d-plan-empty');
  const dPlan = $('d-plan');
  const dPlanSummary = $('d-plan-summary');
  const dPlanIn = $('d-plan-scope-in');
  const dPlanOut = $('d-plan-scope-out');
  const dPlanFiles = $('d-plan-files');
  const dPlanDDL = $('d-plan-ddl');
  const dPlanRaw = $('d-plan-raw');
  const dEvents = $('d-events');
  const dEventsCount = $('d-events-count');
  const liveDot = $('live-indicator');
  const toastEl = $('toast');

  const actApprove = $('act-approve');
  const actRevise  = $('act-revise');
  const actReject  = $('act-reject');
  const actCancel  = $('act-cancel');

  // ---------- client state ----------
  const state = {
    tasks: new Map(),          // id → task snapshot
    currentId: null,
    taskEventSource: null,     // per-task stream
    taskEventIds: new Set(),   // for dedup (replay + live)
    taskEventsCount: 0,
  };

  // ---------- utility ----------
  function toast(msg, kind='ok') {
    toastEl.className = 'toast ' + kind;
    toastEl.textContent = msg;
    toastEl.hidden = false;
    clearTimeout(toast._t);
    toast._t = setTimeout(() => { toastEl.hidden = true; }, 3000);
  }
  function esc(s) {
    if (s == null) return '';
    return String(s)
      .replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;')
      .replaceAll('"','&quot;').replaceAll("'", '&#39;');
  }
  function shortId(id) { return id ? id.slice(0, 8) : '—'; }
  function fmtTime(iso) {
    if (!iso) return '';
    try { return new Date(iso).toLocaleString(); } catch { return iso; }
  }

  async function api(method, path, body) {
    const r = await fetch(API + path, {
      method,
      headers: body ? { 'Content-Type': 'application/json' } : undefined,
      body: body ? JSON.stringify(body) : undefined,
    });
    let payload = null;
    try { payload = await r.json(); } catch { /* some 204-ish or broken */ }
    if (!r.ok) {
      const msg = (payload && payload.message) ? payload.message : `HTTP ${r.status}`;
      const err = new Error(msg);
      err.code = (payload && payload.code) || '';
      err.status = r.status;
      throw err;
    }
    return payload;
  }

  // ---------- filters ----------
  function selectedStates() {
    return Array.from(document.querySelectorAll('.filters input:checked')).map(el => el.value);
  }
  document.querySelectorAll('.filters input').forEach(el => {
    el.addEventListener('change', () => refreshList());
  });
  $('btn-refresh').addEventListener('click', () => refreshList());

  // ---------- task list ----------
  async function refreshList() {
    const states = selectedStates();
    if (states.length === 0) {
      state.tasks.clear();
      taskList.innerHTML = '<li class="task-list-empty">请至少勾选一个状态</li>';
      return;
    }
    const qs = states.map(s => `state=${encodeURIComponent(s)}`).join('&');
    try {
      const data = await api('GET', `/api/tasks?${qs}`);
      state.tasks.clear();
      (data.tasks || []).forEach(t => state.tasks.set(t.id, t));
      renderList();
    } catch (e) {
      toast('拉取任务失败: ' + e.message, 'err');
    }
  }

  function renderList() {
    const items = Array.from(state.tasks.values())
      .sort((a, b) => (b.updated_at || '').localeCompare(a.updated_at || ''));
    if (!items.length) {
      taskList.innerHTML = '<li class="task-list-empty">暂无任务</li>';
      return;
    }
    taskList.innerHTML = items.map(t => `
      <li class="task-item ${t.id === state.currentId ? 'active' : ''}" data-id="${esc(t.id)}">
        <div class="row1">
          <span class="title" title="${esc(t.title)}">${esc(t.title || '(无标题)')}</span>
          <span class="state-badge ${esc(t.state)}">${esc(t.state)}</span>
        </div>
        <div class="meta">
          <span class="mono">${esc(shortId(t.id))}</span> ·
          ${esc(t.repo || '—')} ·
          ${esc(t.kind || '—')} ·
          ${esc(fmtTime(t.updated_at))}
        </div>
      </li>
    `).join('');
    taskList.querySelectorAll('.task-item').forEach(el => {
      el.addEventListener('click', () => selectTask(el.dataset.id));
    });
  }

  // A single bus event may add a task we haven't listed, or change the
  // state of an existing one. The event DTO only carries {task_id, from,
  // to, ...} — for the full row we re-read /api/tasks/{id} lazily.
  async function mergeTaskFromEvent(ev) {
    if (!ev.task_id) return;
    const activeStates = selectedStates();
    const known = state.tasks.get(ev.task_id);
    const toState = ev.to || '';

    // If we know this task, update its state in place.
    if (known) {
      known.state = toState;
      // If the new state falls out of the filter, drop it.
      if (!activeStates.includes(toState)) {
        state.tasks.delete(ev.task_id);
      }
      renderList();
      // If the open detail is this task, refetch so plan/prompt are fresh.
      if (state.currentId === ev.task_id) {
        refreshOpenDetail();
      }
      return;
    }

    // We don't know it. If the new state matches filters, fetch and insert.
    if (activeStates.includes(toState)) {
      try {
        const t = await api('GET', `/api/tasks/${encodeURIComponent(ev.task_id)}`);
        state.tasks.set(t.id, t);
        renderList();
      } catch { /* task may have been deleted mid-flight; ignore */ }
    }
  }

  async function refreshOpenDetail() {
    if (!state.currentId) return;
    try {
      const t = await api('GET', `/api/tasks/${encodeURIComponent(state.currentId)}`);
      renderDetail(t);
    } catch { /* ignore */ }
  }

  // ---------- detail + per-task stream ----------
  async function selectTask(id) {
    state.currentId = id;
    renderList(); // re-render to highlight selection
    detailEmpty.hidden = true;
    detail.hidden = false;
    closeTaskStream();

    try {
      const t = await api('GET', `/api/tasks/${encodeURIComponent(id)}`);
      renderDetail(t);
    } catch (e) {
      toast('读取任务失败: ' + e.message, 'err');
      detailEmpty.hidden = false;
      detail.hidden = true;
      return;
    }
    openTaskStream(id);
  }

  function renderDetail(t) {
    state.tasks.set(t.id, t);
    dId.textContent = shortId(t.id);
    dId.title = t.id;
    dTitle.textContent = t.title || '(无标题)';
    dRepo.textContent = t.repo || '—';
    dKind.textContent = t.kind || '—';
    dState.textContent = t.state;
    dState.className = 'state-badge ' + t.state;
    dPrompt.textContent = t.prompt || '—';

    renderPlan(t.plan_json);
    renderActions(t.state);
  }

  function renderPlan(raw) {
    if (!raw) {
      dPlan.hidden = true;
      dPlanEmpty.hidden = false;
      return;
    }
    let plan;
    try { plan = JSON.parse(raw); }
    catch {
      dPlanEmpty.hidden = false;
      dPlan.hidden = true;
      dPlanEmpty.textContent = '(plan JSON 解析失败)';
      return;
    }
    dPlanEmpty.hidden = true;
    dPlan.hidden = false;
    dPlanSummary.textContent = plan.summary || '';
    dPlanIn.innerHTML  = (plan.analysis?.scope_in  || []).map(s => `<li>${esc(s)}</li>`).join('') || '<li class="muted">（无）</li>';
    dPlanOut.innerHTML = (plan.analysis?.scope_out || []).map(s => `<li>${esc(s)}</li>`).join('') || '<li class="muted">（无）</li>';
    const files = plan.files_to_change || [];
    dPlanFiles.innerHTML = files.length ?
      `<thead><tr><th>路径</th><th>操作</th><th>估算行</th><th>原因</th></tr></thead>` +
      `<tbody>${files.map(f => `
        <tr>
          <td class="mono">${esc(f.path)}</td>
          <td>${esc(f.op)}</td>
          <td>${esc(f.est_loc ?? '')}</td>
          <td>${esc(f.reason || '')}</td>
        </tr>`).join('')}</tbody>` :
      `<tbody><tr><td class="muted">（无）</td></tr></tbody>`;
    const ddl = (plan.ddl_changes || []).map(d => `-- ${d.table} (${d.kind})\n${d.sql || ''}`).join('\n\n');
    dPlanDDL.textContent = ddl || '（无 DDL 变更）';
    dPlanRaw.textContent = JSON.stringify(plan, null, 2);
  }

  function renderActions(currentState) {
    const show = (el, yes) => { el.hidden = !yes; };
    const isPlanReady = currentState === 'plan_ready';
    show(actApprove, isPlanReady);
    show(actRevise,  isPlanReady);
    show(actReject,  isPlanReady);
    // Cancel is permitted from any non-terminal state.
    show(actCancel, !TERMINAL_STATES.has(currentState));
  }

  async function runReviewAction(kind) {
    const id = state.currentId;
    if (!id) return;
    const actor = prompt('Actor（你的名字，仅用于审计）：', localStorage.getItem('actor') || '');
    if (!actor) return;
    localStorage.setItem('actor', actor);
    const payload = { actor };
    if (kind === 'revise') {
      payload.feedback = prompt('修改建议（必填）：') || '';
      if (!payload.feedback.trim()) return;
    }
    if (kind === 'reject' || kind === 'cancel') {
      payload.reason = prompt(kind === 'reject' ? '拒绝原因（必填）：' : '取消原因（可选）：') || '';
      if (kind === 'reject' && !payload.reason.trim()) return;
    }
    try {
      const t = await api('POST', `/api/tasks/${encodeURIComponent(id)}/${kind}`, payload);
      renderDetail(t);
      toast(`已提交：${kind}`, 'ok');
    } catch (e) {
      toast(`${kind} 失败：${e.message}`, 'err');
    }
  }
  actApprove.addEventListener('click', () => runReviewAction('approve'));
  actRevise.addEventListener('click',  () => runReviewAction('revise'));
  actReject.addEventListener('click',  () => runReviewAction('reject'));
  actCancel.addEventListener('click',  () => runReviewAction('cancel'));

  // ---------- events pane ----------
  function addEventToPane(ev) {
    if (state.taskEventIds.has(ev.id)) return; // dedup replay vs live
    state.taskEventIds.add(ev.id);
    state.taskEventsCount++;
    dEventsCount.textContent = state.taskEventsCount;

    const evType = ev.event || '';
    const toState = ev.to || '';
    const isErr = evType.includes('err') || evType.includes('failed') || evType === 'reject';
    const li = document.createElement('li');
    li.className = 'event' + (isErr ? ' is-error' : '');
    li.innerHTML = `
      <div class="row">
        <span class="ev-type">${esc(evType)}</span>
        <span class="ev-state">${esc(ev.from || '')} → ${esc(toState)}</span>
        <span class="ev-actor">by ${esc(ev.actor || '—')}</span>
        <span class="ev-time">${esc(fmtTime(ev.at))}</span>
      </div>
    `;
    dEvents.prepend(li); // newest on top
  }

  function openTaskStream(id) {
    // Per-task stream: ?replay=1 replays everything then continues live.
    const es = new EventSource(`/api/tasks/${encodeURIComponent(id)}/stream?replay=1`);
    state.taskEventSource = es;
    state.taskEventIds.clear();
    state.taskEventsCount = 0;
    dEventsCount.textContent = '0';
    dEvents.innerHTML = '';

    es.onmessage = (m) => {
      try {
        const payload = JSON.parse(m.data);
        addEventToPane(payload);
        // Material transitions may have written PlanJSON / ApplyResultJSON
        // / updated state — refetch the detail so the UI reflects it.
        const refetchOn = new Set([
          'plan_ready','applying','self_testing','mr_creating',
          'done','plan_err','apply_err','rejected','cancelled',
          'revise_requested','failed',
        ]);
        if (refetchOn.has(payload.to)) refreshOpenDetail();
      } catch (e) { /* ignore */ }
    };
    es.onerror = () => { /* EventSource auto-reconnects; the bus stream is primary */ };
  }

  function closeTaskStream() {
    if (state.taskEventSource) {
      state.taskEventSource.close();
      state.taskEventSource = null;
    }
  }

  // ---------- submit form ----------
  submitForm.addEventListener('submit', async (e) => {
    e.preventDefault();
    submitBtn.disabled = true;
    submitHint.className = 'hint';
    submitHint.textContent = '提交中...';

    const fd = new FormData(submitForm);
    const body = Object.fromEntries(fd.entries());
    localStorage.setItem('actor', body.actor || '');
    try {
      const t = await api('POST', '/api/tasks', body);
      submitHint.className = 'hint ok';
      submitHint.textContent = `已创建：${shortId(t.id)}`;
      submitForm.querySelector('textarea[name="prompt"]').value = '';
      submitForm.querySelector('input[name="title"]').value = '';
      await refreshList();
      selectTask(t.id);
    } catch (err) {
      submitHint.className = 'hint err';
      submitHint.textContent = '创建失败：' + err.message;
    } finally {
      submitBtn.disabled = false;
    }
  });

  // Restore actor across sessions.
  (() => {
    const a = localStorage.getItem('actor');
    if (a) submitForm.querySelector('input[name="actor"]').value = a;
  })();

  // ---------- bus-wide stream ----------
  function openBusStream() {
    const es = new EventSource('/api/events/stream');
    es.onopen = () => { liveDot.className = 'live-dot on'; };
    es.onerror = () => { liveDot.className = 'live-dot off'; };
    es.onmessage = (m) => {
      try {
        const ev = JSON.parse(m.data);
        mergeTaskFromEvent(ev);
        // If this event belongs to the currently-open task, the per-task
        // stream will also pick it up (dedup by event id handles overlap).
      } catch { /* ignore */ }
    };
  }

  // ---------- init ----------
  refreshList();
  openBusStream();
})();
