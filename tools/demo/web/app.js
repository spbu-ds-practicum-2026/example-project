(() => {
  'use strict';

  const $ = (selector) => document.querySelector(selector);
  const timeFormatter = new Intl.DateTimeFormat('ru-RU', { hour: '2-digit', minute: '2-digit', second: '2-digit' });
  const businessServices = new Set([
    'api-gateway', 'bank-service', 'analytics-service', 'bank-card-adapter', 'payment-provider',
  ]);
  const els = {
    scenario: $('#scenario-select'), start: $('#start-button'), stepButton: $('#step-button'),
    stepPanel: $('#step-panel'), status: $('#status-label'), dot: $('#status-dot'),
    stepTitle: $('#step-title'), detail: $('#step-detail'), expected: $('#expected-result'), actual: $('#actual-result'),
    results: $('#result-grid'), gateway: $('#gateway-address'), session: $('#session-label'),
    banner: $('#connection-banner'), dialog: $('#switch-dialog'), confirmTitle: $('#confirm-title'), confirmCopy: $('#confirm-copy'), confirmStart: $('#confirm-start'),
    serviceFilter: $('#service-filter'), pause: $('#pause-button'), logsScroll: $('#logs-scroll'), logRows: $('#log-rows'),
    selectedTransfer: $('#selected-transfer'), outboxRows: $('#outbox-rows'), outboxCount: $('#outbox-count'), outboxError: $('#outbox-error'), logsError: $('#logs-error'),
    events: $('#event-strip'), prepLogs: $('#prep-logs'), prepRows: $('#prep-log-rows'), toast: $('#toast'),
  };
  const labels = { idle: 'Стенд не запущен', preparing: 'Подготовка стенда', ready: 'Готов к показу', busy: 'Выполняется действие', failed: 'Нужна проверка', complete: 'Показ завершён' };
  const initialAmounts = { full: [0, 0], T1: [0, 0], T2: [900, 100], T3: [800, 200], T4: [700, 300], T5: [600, 400], E2E2: [900, 100], I1: [0, 0], I2: [100, 0], I3: [10, 0], I4: [100, 0] };
  let state = null, pollTimer = null, pendingMode = null, pendingGuard = null, paused = false, toastTimer = null, lastEvents = '', requestGeneration = 0;
  let pinnedId = null, copying = false;

  function esc(value) { return String(value ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c])); }
  function hasRealTime(value) {
    if (!value) return false;
    const date = new Date(value);
    return !Number.isNaN(date.getTime()) && date.getUTCFullYear() >= 1970;
  }
  function formatTime(value) {
    if (!value) return '—';
    const d = new Date(value);
    return !hasRealTime(value) ? '—' : timeFormatter.format(d);
  }
  function setToast(message) {
    els.toast.textContent = message;
    els.toast.classList.add('show');
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => els.toast.classList.remove('show'), 2200);
  }
  async function request(path, options = {}) {
    const response = await fetch(path, { ...options, headers: { 'Content-Type': 'application/json', ...(options.headers || {}) } });
    const body = await response.json().catch(() => ({}));
    if (!response.ok || (body.error && !body.status)) throw new Error(body.error || `HTTP ${response.status}`);
    return body;
  }
  function showConnection(message) { els.banner.textContent = message; els.banner.hidden = !message; }
  function updateState(next, allowSessionChange = false) {
    if (!next || typeof next !== 'object') return;
    // Poll requests are serialized and authoritative across tabs. Mutation responses
    // explicitly permit the new session after a confirmed scenario switch.
    if (state && next.session && state.session && next.session !== state.session && !allowSessionChange) return;
    if (state && next.session === state.session && Number(next.version) < Number(state.version)) return;
    const sessionChanged = Boolean(state && next.session && state.session && next.session !== state.session);
    const dialogStale = Boolean(els.dialog.open && pendingGuard && (next.session !== pendingGuard.session || Number(next.version) !== Number(pendingGuard.version)));
    if (sessionChanged) {
      pinnedTransfer = null;
      if (pinnedId) closePopover(pinnedId);
    }
    if ((!state || sessionChanged) && next.mode) {
      els.scenario.value = next.mode;
    }
    state = next;
    render();
    if (dialogStale && els.dialog.open) {
      els.dialog.close('stale');
      setToast('Показ изменился в другой вкладке. Откройте подтверждение заново.');
    }
  }
  function formatMoney(raw) {
    if (raw === undefined || raw === null || raw === '') return '—';
    const n = Number(String(raw).replace(',', '.'));
    if (!Number.isFinite(n)) return String(raw);
    return new Intl.NumberFormat('ru-RU', { maximumFractionDigits: 2 }).format(n);
  }
  function renderWallet(wallet, key) {
    const id = wallet?.id || '';
    const balance = wallet?.balance;
    const amount = typeof balance === 'object' && balance ? (balance.value ?? balance.amount ?? '') : balance;
    const balanceError = wallet?.balanceError;
    $(`#balance-${key}`).innerHTML = `${esc(formatMoney(amount))} <span>₽</span>`;
    const balanceRead = hasRealTime(wallet?.balanceAt);
    const balanceStamp = balanceRead ? `Обновлён ${formatTime(wallet.balanceAt)}` : '';
    $(`#account-${key}-meta`).textContent = balanceError ? `Последнее успешное чтение ${balanceStamp || 'недоступно'} · ${balanceError}` : balanceStamp || (id && amount !== '' ? 'Баланс актуален' : 'Ожидание данных');
    const idButton = $(`.id-button[data-id="${key}"]`);
    idButton.dataset.uuid = id;
    const pop = $(`#id-popover-${key}`);
    if (pop && pop.dataset.uuid !== id) {
      pop.dataset.uuid = id;
      if (id) pop.innerHTML = `<strong>UUID счёта ${key === 'a' ? 'А' : 'Б'}</strong><code class="uuid">${esc(id)}</code><button class="copy-button" data-copy="${key}">Скопировать</button>`;
      else pop.innerHTML = '<strong>UUID появится после подготовки стенда</strong>';
    }
    const historyList = $(`#history-${key}`);
    const items = Array.isArray(wallet?.history) ? wallet.history : [];
    const historyRead = hasRealTime(wallet?.historyAt);
    $(`#history-${key}-state`).textContent = wallet?.historyError ? `Ошибка · ${formatTime(wallet.historyAt)}` : historyRead ? `Обновлена ${formatTime(wallet.historyAt)}` : '';
    historyList.innerHTML = items.length ? items.slice(0, 8).map((op) => {
      const direction = String(op.direction || '').toLowerCase();
      const positive = ['in', 'credit', 'incoming', 'deposit'].includes(direction) || String(op.type || '').toLowerCase().includes('top');
      const amountObject = op.amount || {};
      const value = formatMoney(amountObject.value ?? op.amountValue ?? '');
      const title = op.label || op.type || 'Операция';
      return `<li><span>${esc(title)}<span class="subtle">${op.timestamp ? ` · ${esc(formatTime(op.timestamp))}` : ''}</span></span><span class="amount ${positive ? 'positive' : 'negative'}">${positive ? '+' : '−'}${esc(value)} ₽</span></li>`;
    }).join('') : `<li class="empty">${wallet?.historyError ? `История временно недоступна · последнее чтение ${esc(formatTime(wallet.historyAt))}` : historyRead ? 'Операций пока нет' : id ? 'История ещё не считана' : 'История появится после подготовки стенда'}</li>`;
  }
  function renderOutbox(evidence = {}) {
    const rows = Array.isArray(evidence.outbox) ? evidence.outbox : [];
    const topupIDs = new Set((evidence.wallets || []).flatMap((wallet) => wallet.history || [])
      .filter((operation) => String(operation.type || '').toLowerCase().includes('top') || String(operation.label || '').toLowerCase().includes('пополн'))
      .map((operation) => operation.id));
    els.outboxCount.textContent = String(rows.length);
    els.outboxError.textContent = evidence.outboxError || '';
    els.outboxError.hidden = !evidence.outboxError;
    els.outboxRows.innerHTML = rows.length ? rows.map((row) => {
      const published = row.publishedAt ? formatTime(row.publishedAt) : 'Ожидает';
      const isTopup = topupIDs.has(row.operationId) || topupIDs.has(row.id);
      const label = row.scenario || (isTopup ? 'Пополнение' : row.operationId || row.id || 'Событие');
      const selected = pinnedTransfer?.operationId === row.operationId;
      return `<tr tabindex="0" data-operation="${esc(row.operationId || '')}" data-event="${esc(row.eventId || '')}" aria-selected="${selected}" aria-label="Выбрать перевод ${esc(label)}"><td><strong>${esc(label)}</strong><small class="table-sub">${esc(formatTime(row.createdAt))}</small></td><td>${esc(row.shard || '—')}</td><td>${esc(row.attempts ?? '—')}</td><td>${esc(published)}</td></tr>`;
    }).join('') : '<tr><td colspan="4" class="empty">Нет записей outbox</td></tr>';
  }
  function isRoutineRequest({ text }) {
    if (/\b(?:GET|HEAD) \/(?:health(?:z|check|-check)?|readyz?|livez?)(?:\?[^\s"]*)?(?: HTTP\/[\d.]+)?["']? (?:2\d\d|304)\b/.test(text)) return true;

    // The presenter polls both balances and histories. Keep RPC failures,
    // writes and delivery events visible even when the polling traces are hidden.
    return /\[(?:API-Gateway|Bank-Service|Analytics-Service)\] (?:(?:Starting|Calling (?:Bank|Analytics) Service) (?:GetAccount|GetAccountOperations|ListAccountOperations)|(?:GetAccount|GetAccountOperations|ListAccountOperations) completed successfully): accountId=/.test(text);
  }
  function renderLogs(evidence = {}) {
    const logs = Array.isArray(evidence.logs) ? evidence.logs : [];
    const readyAt = hasRealTime(state?.readyAt) ? new Date(state.readyAt).getTime() : NaN;
    const ready = Number.isFinite(readyAt);
    const prep = logs.filter((l) => {
      if (!ready) return true;
      const time = new Date(l.time).getTime();
      return Number.isFinite(time) && time > 0 && time < readyAt;
    });
    const prepSet = new Set(prep);
    const ordinaryLogs = logs.filter((l) => !prepSet.has(l));
    const services = [...new Set(logs.map((l) => l.service).filter(Boolean))].sort();
    const oldFilter = els.serviceFilter.value;
    const serviceGroup = els.serviceFilter.querySelector('optgroup');
    serviceGroup.replaceChildren(...services.map((service) => new Option(service, service)));
    els.serviceFilter.value = oldFilter === 'all' || services.includes(oldFilter) ? oldFilter : 'business-services';
    const selected = els.serviceFilter.value;
    function serviceMatches(log) {
      if (selected === 'business-services') return businessServices.has(log.service) && !isRoutineRequest(log);
      return selected === 'all' || log.service === selected;
    }
    const visiblePreparation = prep.filter(serviceMatches);
    const filtered = ordinaryLogs.filter((l) => serviceMatches(l) && (!pinnedTransfer || logMatches(l, pinnedTransfer)));
    const linkedPreparation = pinnedTransfer ? visiblePreparation.filter((l) => logMatches(l, pinnedTransfer)) : [];
    const visibleLogs = [...filtered, ...linkedPreparation]
      .map((log, index) => ({ log, index, time: Date.parse(log.time) }))
      .sort((a, b) => {
        const timeA = Number.isFinite(a.time) && a.time > 0 ? a.time : Number.MAX_SAFE_INTEGER;
        const timeB = Number.isFinite(b.time) && b.time > 0 ? b.time : Number.MAX_SAFE_INTEGER;
        return timeA - timeB || a.index - b.index;
      })
      .map(({ log }) => log);
    els.logRows.innerHTML = visibleLogs.length ? visibleLogs.map((l) => {
      const inPreparation = prepSet.has(l);
      return `<li><span class="log-time">${esc(formatTime(l.time))}</span><span class="log-service">${inPreparation ? 'подготовка · ' : ''}${esc(l.service || '—')}${l.instance ? ` · ${esc(l.instance)}` : ''}</span><span class="log-text">${esc(l.text || '')}</span></li>`;
    }).join('') : '<li class="empty">Нет строк для выбранного фильтра</li>';
    els.logsError.textContent = evidence.logsError || '';
    els.logsError.hidden = !evidence.logsError;
    els.prepLogs.hidden = visiblePreparation.length === 0;
    els.prepRows.innerHTML = visiblePreparation.map((l) => `<li><span class="log-time">${esc(formatTime(l.time))}</span><span class="log-service">${esc(l.service || 'setup')}</span><span class="log-text">${esc(l.text || '')}</span></li>`).join('');
    if (!paused) els.logsScroll.scrollTop = els.logsScroll.scrollHeight;
  }
  let pinnedTransfer = null;
  function logMatches(log, transfer) {
    const content = `${log.text || ''} ${log.operationId || ''} ${log.eventId || ''}`;
    return [transfer.operationId, transfer.eventId].filter(Boolean).some((id) => content.includes(id));
  }
  function render() {
    const s = state || {};
    const evidence = s.evidence || {};
    const wallets = evidence.wallets || [];
    renderWallet(wallets[0], 'a'); renderWallet(wallets[1], 'b');
    renderOutbox(evidence); renderLogs(evidence);
    const status = s.status || 'idle';
    els.stepPanel.dataset.status = status;
    els.dot.dataset.status = status;
    els.status.textContent = labels[status] || status;
    const scenarioName = Array.from(els.scenario.options).find((option) => option.value === s.step?.scenario)?.text;
    els.stepTitle.textContent = scenarioName || (status === 'complete' ? 'Итог показа' : 'Подготовка показа');
    const details = {
      idle: 'Выберите сценарий из плана тестирования или запустите полный показ T1–T5.',
      preparing: s.detail,
      ready: s.step?.expected,
      busy: s.detail,
    };
    els.detail.textContent = details[status] || '';
    els.detail.hidden = !els.detail.textContent;
    els.stepButton.hidden = !s.step;
    els.stepButton.disabled = !s.step || !['ready', 'failed'].includes(status);
    els.stepButton.textContent = status === 'failed' && s.step?.id !== 'prepare'
      ? `Повторить: ${s.step?.label}`
      : s.step?.label || '';
    const lastEvent = Array.isArray(s.events) ? s.events[s.events.length - 1] : null;
    const expected = status === 'failed' && s.step?.expected ? s.step.expected : lastEvent?.expected || '';
    const actual = status === 'failed' ? s.error || s.detail : lastEvent?.expected ? lastEvent.text : '';
    els.results.hidden = !(expected || actual);
    els.expected.textContent = expected || '—';
    els.actual.textContent = actual || '—';
    els.gateway.textContent = s.gateway || '—';
    els.session.textContent = s.session ? `Сессия ${s.session.slice(0, 8)} · v${s.version ?? 0}` : '';
    els.start.textContent = s.session && status !== 'idle' ? 'Сменить сценарий' : 'Начать показ';
    const card = evidence.card;
    const cardError = evidence.cardError;
    $('#account-a-card-meta').hidden = !card && !cardError;
    $('#account-a-card-meta').textContent = [
      card ? `Карта · ${formatMoney(card.remainingAmount)} ₽ из ${formatMoney(card.initialAmount)} ₽ · списаний ${card.chargeCount ?? 0}` : '',
      cardError ? `Последнее состояние карты · ошибка чтения: ${cardError}` : '',
    ].filter(Boolean).join(' · ');
    $('#account-b-card-meta').hidden = true;
    const shard = evidence.shardA;
    const showShard = ['T4', 'I4'].includes(s.mode) || ['T4', 'I4'].includes(s.step?.scenario);
    const shardLine = $('#shard-summary');
    shardLine.hidden = !showShard || !shard || (!shard.primary && !(shard.synchronous || []).length && !shard.error);
    if (!shardLine.hidden) {
      const current = `Мастер ${shard.primary || '—'} · Синхронная реплика ${(shard.synchronous || []).join(', ') || '—'}`;
      shardLine.textContent = shard.error ? `Последнее подтверждённое состояние: ${current} · Ошибка обновления: ${shard.error}` : current;
    }
    const warning = s.warning;
    showConnection(warning || '');
    const events = Array.isArray(s.events) ? s.events : [];
    const signature = JSON.stringify(events);
    if (signature !== lastEvents) {
      lastEvents = signature;
      els.events.innerHTML = events.slice(-5).map((e) => `<p><strong>${esc(formatTime(e.time))} · ${esc(e.scenario || 'Стенд')}</strong> — ${esc(e.text || '')}</p>`).join('');
    }
  }
  async function poll() {
    const generation = requestGeneration;
    try {
      const next = await request('/api/state');
      if (generation === requestGeneration) updateState(next, true);
      showConnection(state?.warning || '');
    }
    catch (error) { showConnection(`Нет связи с контроллером: ${error.message}`); }
    pollTimer = setTimeout(poll, 1200);
  }
  function active() { return state && state.status && state.status !== 'idle'; }
  function beginStart(mode) {
    pendingMode = mode;
    if (active()) {
      pendingGuard = { session: state.session || '', version: state.version || 0 };
      const [a, b] = initialAmounts[mode] || [0, 0];
      const title = mode === 'full' ? 'полный показ T1–T5' : mode;
      els.confirmTitle.textContent = `Начать ${title} с балансами ${a} ₽ и ${b} ₽?`;
      els.confirmCopy.textContent = `Текущий показ завершится. Стенд будет подготовлен заново для сценария ${title}.`;
      els.confirmStart.textContent = `Начать ${title}`;
      els.dialog.showModal();
    } else start(mode, false);
  }
  async function start(mode, confirm, guard = null) {
    requestGeneration++;
    els.start.disabled = true;
    try {
      const requestGuard = guard || { session: state?.session || '', version: state?.version || 0 };
      const next = await request('/api/start', { method: 'POST', body: JSON.stringify({ mode, session: requestGuard.session, version: requestGuard.version, confirm }) });
      updateState(next, true);
      els.scenario.value = mode;
      showConnection(next.warning || '');
    } catch (error) { setToast(error.message); }
    finally { els.start.disabled = false; }
  }
  async function doStep() {
    if (!state) return;
    const action = state.step?.id || (state.status === 'failed' ? 'prepare' : null);
    if (!action) return;
    requestGeneration++;
    els.stepButton.disabled = true;
    try {
      updateState(await request('/api/step', { method: 'POST', body: JSON.stringify({ session: state.session, version: state.version, action }) }));
    } catch (error) { setToast(error.message); }
    finally { if (state) render(); }
  }
  function popover(button, pinned = false) {
    const key = button.dataset.id, pop = $(`#id-popover-${key}`);
    if (!pop) return;
    if (pinnedId && pinnedId !== key) closePopover(pinnedId);
    pinnedId = pinned ? key : null;
    pop.hidden = false;
    button.setAttribute('aria-expanded', 'true');
    if (pinned) pop.dataset.pinned = 'true'; else delete pop.dataset.pinned;
  }
  function closePopover(key) {
    const pop = $(`#id-popover-${key}`), button = $(`.id-button[data-id="${key}"]`);
    if (pop) { pop.hidden = true; delete pop.dataset.pinned; }
    if (button) button.setAttribute('aria-expanded', 'false');
    if (pinnedId === key) pinnedId = null;
  }
  async function copyID(key) {
    const value = $(`.id-button[data-id="${key}"]`)?.dataset.uuid || '';
    if (!value) return setToast('UUID пока не получен');
    if (copying) return;
    copying = true;
    try { await navigator.clipboard.writeText(value); setToast('UUID скопирован'); }
    catch { setToast('Не удалось скопировать UUID'); }
    finally { copying = false; }
  }

  els.start.addEventListener('click', () => beginStart(els.scenario.value));
  els.stepButton.addEventListener('click', doStep);
  els.confirmStart.addEventListener('click', (event) => {
    if (!pendingMode) return;
    event.preventDefault();
    if (pendingGuard && (state?.session !== pendingGuard.session || Number(state?.version) !== Number(pendingGuard.version))) {
      els.dialog.close('stale');
      setToast('Показ изменился в другой вкладке. Откройте подтверждение заново.');
      return;
    }
    const mode = pendingMode, guard = pendingGuard;
    pendingMode = null;
    pendingGuard = null;
    els.dialog.close('start');
    start(mode, true, guard);
  });
  els.dialog.addEventListener('close', () => {
    if (els.dialog.returnValue !== 'start' && state?.mode) els.scenario.value = state.mode;
    if (els.dialog.returnValue !== 'start') {
      pendingMode = null;
      pendingGuard = null;
    }
  });
  document.addEventListener('click', (event) => {
    const idButton = event.target.closest('.id-button');
    const copy = event.target.closest('[data-copy]');
    if (copy) return copyID(copy.dataset.copy);
    if (idButton) { const key = idButton.dataset.id; if (pinnedId === key) closePopover(key); else popover(idButton, true); return; }
    if (pinnedId && !event.target.closest('.id-popover')) closePopover(pinnedId);
    const row = event.target.closest('#outbox-rows tr[data-operation]');
    if (row) selectTransfer(row);
  });
  document.addEventListener('focusin', (event) => { const b = event.target.closest('.id-button'); if (b && !pinnedId) popover(b, false); });
  document.addEventListener('focusout', (event) => { const b = event.target.closest('.id-button'); if (b && pinnedId !== b.dataset.id) setTimeout(() => { if (!document.activeElement?.closest('.id-popover')) closePopover(b.dataset.id); }, 80); });
  document.addEventListener('mouseover', (event) => { const b = event.target.closest('.id-button'); if (b && !pinnedId) popover(b, false); });
  document.addEventListener('mouseout', (event) => { const b = event.target.closest('.id-button'); if (b && pinnedId !== b.dataset.id) setTimeout(() => { const pop = $(`#id-popover-${b.dataset.id}`); if (!pop?.matches(':hover')) closePopover(b.dataset.id); }, 120); });
  document.addEventListener('keydown', (event) => {
    if (event.key === 'Escape') {
      const openPopover = document.querySelector('.id-popover:not([hidden])');
      if (openPopover) {
        const key = openPopover.id.endsWith('-a') ? 'a' : 'b';
        closePopover(key);
        event.stopPropagation();
        event.preventDefault();
      }
    }
    if ((event.key === 'Enter' || event.key === ' ') && event.target.matches('#outbox-rows tr[data-operation]')) { event.preventDefault(); selectTransfer(event.target); }
  });
  els.serviceFilter.addEventListener('change', () => state && renderLogs(state.evidence || {}));
  els.pause.addEventListener('click', () => { paused = !paused; els.pause.setAttribute('aria-pressed', String(paused)); els.pause.innerHTML = paused ? '▶ <span>Продолжить</span>' : 'Ⅱ <span>Пауза</span>'; });
  function selectTransfer(row) {
    const transfer = { operationId: row.dataset.operation, eventId: row.dataset.event };
    pinnedTransfer = pinnedTransfer?.operationId === transfer.operationId ? null : transfer;
    document.querySelectorAll('#outbox-rows tr').forEach((r) => r.setAttribute('aria-selected', String(r === row && !!pinnedTransfer)));
    if (pinnedTransfer) {
      els.selectedTransfer.hidden = false;
      els.selectedTransfer.innerHTML = `Связанные строки · операция <code>${esc(transfer.operationId || '—')}</code>${transfer.eventId ? ` · событие <code>${esc(transfer.eventId)}</code>` : ''} <button class="clear-selection" type="button">Сбросить</button>`;
    } else els.selectedTransfer.hidden = true;
    if (state) renderLogs(state.evidence || {});
  }
  els.selectedTransfer.addEventListener('click', (e) => { if (e.target.closest('.clear-selection')) { pinnedTransfer = null; els.selectedTransfer.hidden = true; document.querySelectorAll('#outbox-rows tr').forEach((r) => r.setAttribute('aria-selected', 'false')); if (state) renderLogs(state.evidence || {}); } });
  poll();
})();
