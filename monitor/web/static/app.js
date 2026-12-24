'use strict';

// Страница монитора. Источник правды — сервер; здесь только то, что нужно, чтобы обновление раз в 5 секунд не
// сбрасывало прокрутку, раскрытые строки и введённое. Всё пришедшее из сети выводится через textContent: имя
// токена и детали алерта задаёт кто угодно.

const S = {
  meta: null,
  state: null,
  tab: 'feed',
  feed: {rows: new Map(), cursor: null, more: false, newest: 0, key: null},
  expanded: new Set(),
  mutes: null,
  confirmRule: null,          // «сеть:адрес» правила, у которого открыто подтверждение выключения
  repeatInputs: new Map(),    // сигнал → введённые минуты, пока не применены
  estimates: new Map(),       // сигнал → текст последней оценки
  logs: {after: 0, level: '', lines: 0},
  card: null,                 // {chain, contract, alertId, form: {signals: Set, note}, formSig}
  cardData: null,
};

const TICK_MS = 5000;
const MAX_LOG_LINES = 1000;
const HEX40 = /^0x[0-9a-fA-F]{40}$/;
const HEX64 = /^0x[0-9a-fA-F]{64}$/;
const REASONS = {ignore: 'правило файла', mute: 'заглушено', cooldown: 'интервал', quarantine: 'карантин',
                 suppressed: 'отказ обогащения'};
const SOURCES = {page: 'со страницы', config: 'config.yaml', default: 'по умолчанию'};
const SIGNATURES = new WeakMap();

// ------------------------------------------------------------------ мелочи

const $ = (id) => document.getElementById(id);

function el(tag, cls, text) {
  const node = document.createElement(tag);
  if (cls) node.className = cls;
  if (text !== undefined && text !== null) node.textContent = String(text);
  return node;
}

function clear(node) {
  while (node.firstChild) node.removeChild(node.firstChild);
}

function button(text, cls, onClick, title) {
  const node = el('button', cls, text);
  node.type = 'button';
  if (title) node.title = title;
  node.addEventListener('click', (event) => {
    event.stopPropagation();
    onClick(event);
  });
  return node;
}

// Ссылка приходит из внешних API и попадает в href как есть. Схема кроме http(s) в href — исполнение кода по клику.
function safeUrl(url) {
  const value = String(url || '');
  return /^https?:\/\//i.test(value) ? value : null;
}

function link(text, url, cls) {
  const safe = safeUrl(url);
  if (!safe) return el('span', cls, text);
  const node = el('a', cls, text);
  node.href = safe;
  node.target = '_blank';
  node.rel = 'noopener noreferrer';
  node.addEventListener('click', (event) => event.stopPropagation());
  return node;
}

async function api(path, options = {}) {
  const init = {method: options.method || 'GET', headers: {}, cache: 'no-store', credentials: 'same-origin'};
  if (options.body !== undefined) {
    init.headers['Content-Type'] = 'application/json';
    init.body = JSON.stringify(options.body);
  }
  const response = await fetch(path, init);
  let data = {};
  try {
    data = await response.json();
  } catch (error) {
    // пустое тело — не беда
  }
  if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`);
  return data;
}

function query(params) {
  const result = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== '' && value !== null && value !== undefined) result.set(key, value);
  }
  return result.toString();
}

const pad = (n) => String(n).padStart(2, '0');
const nowSec = () => Date.now() / 1000;

function fmtTime(ts) {
  if (!ts) return '—';
  const d = new Date(ts * 1000);
  return `${pad(d.getDate())}.${pad(d.getMonth() + 1)} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

function fmtClock(ts) {
  const d = new Date(ts * 1000);
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

function span(seconds) {
  const s = Math.max(0, Math.round(seconds));
  const trim = (value) => value.toFixed(1).replace(/\.0$/, '');
  if (s < 60) return `${s} с`;
  if (s < 3600) return `${Math.round(s / 60)} мин`;
  if (s < 86400) return `${trim(s / 3600)} ч`;
  return `${trim(s / 86400)} дн`;
}

const ago = (ts) => (ts ? `${span(nowSec() - ts)} назад` : '—');
const term = (until) => (until === null || until === undefined ? 'навсегда' : `до ${fmtTime(until)}`);

function durationLabel(seconds) {
  if (seconds === null) return 'Навсегда';
  return {3600: '1 ч', 86400: '24 ч', 604800: '7 дн'}[seconds] || span(seconds);
}

function plural(n, one, few, many) {
  const mod10 = n % 10;
  const mod100 = n % 100;
  if (mod10 === 1 && mod100 !== 11) return one;
  if (mod10 >= 2 && mod10 <= 4 && (mod100 < 12 || mod100 > 14)) return few;
  return many;
}

function shortHash(value) {
  return value && value.length > 12 ? `${value.slice(0, 6)}…${value.slice(-4)}` : value;
}

function chainOf(slug) {
  return (S.meta && S.meta.chains.find((c) => c.slug === slug)) || null;
}

// Explorer — только из шаблона конфига и проверенного hex: ни одного символа из данных сверх 0x-значения.
function explorerUrl(slug, kind, value) {
  const chain = chainOf(slug);
  const valid = kind === 'tx' ? HEX64.test(value) : HEX40.test(value);
  return chain && valid ? chain.explorer[kind].replace('{}', value) : null;
}

const signalsText = (signals) => (signals && signals.length ? signals.join(', ') : 'все сигналы');
const dotClass = (status) => (status === 'ok' ? '' : status === 'warn' ? 'stale' : 'dead');

function toast(text, kind) {
  const box = $('toast');
  box.textContent = text;
  box.className = kind || '';
  box.hidden = false;
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => { box.hidden = true; }, 4500);
}

// Загрузчик, который не наслаивается: повторный вызов во время запроса просит ещё один проход после него.
function serial(fn) {
  let running = false;
  let again = false;
  const run = async () => {
    if (running) {
      again = true;
      return;
    }
    running = true;
    try {
      await fn();
    } catch (error) {
      console.warn(error);
    } finally {
      running = false;
      if (again) {
        again = false;
        run();
      }
    }
  };
  return run;
}

// Ряды по ключу: узлы переиспользуются и переставляются; перерисовывается только ряд, чьи данные изменились.
function syncRows(container, items, keyOf, render) {
  const existing = new Map();
  for (const node of Array.from(container.children)) {
    if (node.dataset.key === undefined) node.remove();
    else existing.set(node.dataset.key, node);
  }
  let cursor = container.firstChild;
  const seen = new Set();
  for (const item of items) {
    const key = keyOf(item);
    seen.add(key);
    let node = existing.get(key);
    if (!node) {
      node = el('div', 'rrow');
      node.dataset.key = key;
    }
    const signature = JSON.stringify(item);
    if (SIGNATURES.get(node) !== signature) {
      SIGNATURES.set(node, signature);
      render(node, item);
    }
    if (node === cursor) cursor = cursor.nextSibling;
    else container.insertBefore(node, cursor);
  }
  for (const [key, node] of existing) {
    if (!seen.has(key)) node.remove();
  }
}

function setEmpty(container, isEmpty, text) {
  const note = Array.from(container.children).find((node) => node.classList.contains('empty'));
  if (isEmpty && !note) container.appendChild(el('div', 'empty', text));
  if (!isEmpty && note) note.remove();
}

async function act(run, okText) {
  try {
    await run();
    if (okText) toast(okText, 'ok');
    if (S.card) S.card.formSig = null;      // карточка пересоберёт форму по новому состоянию
  } catch (error) {
    toast(error.message, 'bad');
  }
  loadHeader();
  TABS[S.tab].load();
  if (S.card) loadCard();
}

function contractCell(chain, contract, label) {
  const cell = el('span', 'contract-cell ell');
  if (HEX40.test(contract)) {
    cell.appendChild(button(label || shortHash(contract), 'linkish ell', () => navigateCard(chain, contract, null),
                            contract));
    if (label) cell.appendChild(el('span', 'addr', shortHash(contract)));
  } else {
    cell.appendChild(el('span', 'dim', label || contract));
  }
  return cell;
}

function chipCell(text, kind, title) {
  const cell = el('span');
  const chip = el('span', `chip ${kind || ''}`, text);
  if (title) chip.title = title;
  cell.appendChild(chip);
  return cell;
}

function stat(pairs) {
  const box = el('div', 'stat');
  for (const [key, value] of pairs) {
    box.appendChild(el('span', 'k', key));
    box.appendChild(el('span', 'v', value));
  }
  return box;
}

function signalPicker(selected, onChange) {
  const details = el('details');
  const summary = el('summary', null, pickerSummary(selected));
  details.appendChild(summary);
  const box = el('div', 'signal-picks');
  for (const signal of S.meta.signals.mutable) {
    const label = el('label', 'check');
    const input = el('input');
    input.type = 'checkbox';
    input.checked = selected.has(signal);
    input.addEventListener('change', () => {
      if (input.checked) selected.add(signal);
      else selected.delete(signal);
      summary.textContent = pickerSummary(selected);
      if (onChange) onChange();
    });
    label.appendChild(input);
    label.appendChild(document.createTextNode(signal));
    box.appendChild(label);
  }
  box.appendChild(el('div', 'never', `не глушатся никогда: ${S.meta.signals.never.join(', ')}`));
  details.appendChild(box);
  return details;
}

function pickerSummary(selected) {
  const defaults = S.meta.signals.default;
  if (selected.size === defaults.length && defaults.every((s) => selected.has(s))) {
    return `сигналы: шумные (${selected.size}), watchlist_cluster проходит — изменить`;
  }
  return `сигналы: ${Array.from(selected).join(', ') || 'не выбраны'} — изменить`;
}

// ------------------------------------------------------------------ шапка и состояние

const loadHeader = serial(async () => {
  const box = $('status');
  let state;
  try {
    state = await api('/api/state');
  } catch (error) {
    clear(box);
    box.appendChild(el('span', 'dot dead'));
    box.appendChild(el('span', null, 'монитор не отвечает'));
    return;
  }
  S.state = state;
  clear(box);
  for (const chain of state.chains) {
    const item = el('span', 'chain-dot');
    item.title = chain.updated_ago_sec === null
      ? `${chain.slug}: ingest ещё не писал`
      : `${chain.slug}: отставание ${chain.lag_blocks} бл, ${span(chain.lag_sec)}; обновлено ${span(chain.updated_ago_sec)} назад`;
    item.appendChild(el('span', `dot ${dotClass(chain.status)}`));
    item.appendChild(el('span', null, chain.slug));
    box.appendChild(item);
  }
  for (const [label, value] of [['за час', state.alerts_last_hour], ['заглушено', state.mutes.active]]) {
    box.appendChild(el('span', 'sep', '│'));
    const part = el('span', null, `${label} `);
    part.appendChild(el('b', null, value));
    box.appendChild(part);
  }
  if (S.tab === 'state') renderState(state);
});

function renderState(state) {
  const box = $('state-body');
  clear(box);
  const grid = el('div', 'state-grid');
  for (const chain of state.chains) {
    const cell = el('div');
    const title = el('h3');
    title.appendChild(el('span', `dot ${dotClass(chain.status)}`));
    title.appendChild(document.createTextNode(`${chain.slug} — ${chain.name}`));
    cell.appendChild(title);
    const rpc = chain.rpc || {};
    const errors = Object.entries(rpc.window_errors || {}).map(([host, n]) => `${host}: ${n}`).join(', ');
    cell.appendChild(stat([
      ['голова', chain.head_block ?? '—'],
      ['обработан', chain.last_block ?? '—'],
      ['отставание', chain.lag_blocks === null ? '—' : `${chain.lag_blocks} бл · ${span(chain.lag_sec)}`],
      ['обновлено', chain.updated_ago_sec === null ? 'ingest ещё не писал' : `${span(chain.updated_ago_sec)} назад`],
      ['ingest', `${chain.ingest.join(', ')}${chain.realtime_only ? ' · только realtime' : ''}`],
      ['RPC с запуска', rpc.total ?? '—'],
      ['RPC прогноз', rpc.per_day === undefined ? '—' : `~${rpc.per_day} в сутки`],
      ['ошибки окна', errors || 'нет'],
    ]));
    grid.appendChild(cell);
  }
  for (const sink of state.sinks) {
    const cell = el('div');
    cell.appendChild(el('h3', null, `канал ${sink.name}`));
    cell.appendChild(stat([
      ['в очереди', sink.queue],
      ['отправлено', sink.sent],
      ['отказов', sink.failed],
      ['последний', sink.last_status ? `${sink.last_status} · ${ago(sink.last_at)}` : '—'],
      ['ошибка', sink.last_error || '—'],
    ]));
    grid.appendChild(cell);
  }
  const misc = el('div');
  misc.appendChild(el('h3', null, 'монитор'));
  const dropped = Object.entries(state.drops.last_hour).map(([reason, n]) => `${REASONS[reason] || reason} ${n}`);
  misc.appendChild(stat([
    ['работает', span(state.uptime_sec)],
    ['страница', `127.0.0.1:${state.port}`],
    ['алертов за час', state.alerts_last_hour],
    ['заглушено', state.mutes.active],
    ['выключено правил', state.mutes.disabled_rules],
    ['отброшено за час', dropped.join(', ') || 'ничего'],
    ['журнал ждёт записи', state.drops.pending],
    ['журнал потерял', state.drops.lost],
  ]));
  grid.appendChild(misc);
  box.appendChild(grid);
}

// ------------------------------------------------------------------ лента

function feedFilters() {
  return {chain: $('feed-chain').value, signal: $('feed-signal').value,
          contract: $('feed-contract').value.trim().toLowerCase(), q: $('feed-q').value.trim()};
}

function mergeFeed(alerts) {
  for (const alert of alerts) {
    S.feed.rows.set(alert.id, alert);
    if (alert.created_at > S.feed.newest) S.feed.newest = alert.created_at;
  }
}

const loadFeed = serial(async () => {
  const filters = feedFilters();
  if (filters.contract && !HEX40.test(filters.contract)) {
    $('feed-count').textContent = 'адрес: 0x и 40 hex-символов';
    return;
  }
  const key = JSON.stringify(filters);
  if (key !== S.feed.key) {
    const data = await api(`/api/alerts?${query({...filters, limit: 100})}`);
    S.feed = {rows: new Map(), cursor: data.cursor, more: data.more, newest: 0, key};
    mergeFeed(data.alerts);
  } else {
    // since перекрывается на сервере: алерт записывается после обогащения, но со временем обнаружения.
    const data = await api(`/api/alerts?${query({...filters, since: S.feed.newest, limit: 200})}`);
    mergeFeed(data.alerts);
  }
  renderFeed();
});

async function loadMoreFeed() {
  const key = S.feed.key;
  if (!S.feed.cursor) return;
  const data = await api(`/api/alerts?${query({...feedFilters(), before: S.feed.cursor, limit: 100})}`);
  if (S.feed.key !== key) return;
  S.feed.cursor = data.cursor;
  S.feed.more = data.more;
  mergeFeed(data.alerts);
  renderFeed();
}

function renderFeed() {
  const rows = Array.from(S.feed.rows.values())
    .sort((a, b) => b.created_at - a.created_at || (a.id < b.id ? 1 : -1));
  const body = $('feed-body');
  syncRows(body, rows, (alert) => alert.id, renderFeedRow);
  setEmpty(body, rows.length === 0, 'алертов нет');
  $('feed-more').hidden = !S.feed.more;
  $('feed-count').textContent = `показано ${rows.length}`;
}

function deliveryCell(alert) {
  const cell = el('span', 'chips');
  const entries = Object.entries(alert.delivery || {});
  if (!entries.length) {
    cell.appendChild(el('span', 'dim', nowSec() - alert.created_at < 180 ? 'отправляется…' : '—'));
    return cell;
  }
  for (const [sink, info] of entries) {
    const ok = info.status === 'sent';
    // ↻ — нового сообщения не было: обновились числа в прежней карточке.
    const chip = el('span', `chip ${ok ? 'ok' : 'bad'}`, `${sink} ${ok ? (info.edited ? '↻' : '✓') : '✗'}`);
    chip.title = ok ? `${info.edited ? 'обновлена прежняя карточка' : 'доставлено'}, попыток: ${info.attempts}`
      : `не доставлено: ${info.error || 'ошибка'}`;
    cell.appendChild(chip);
  }
  return cell;
}

function renderFeedRow(node, alert) {
  clear(node);
  node.classList.add('clickable');
  node.classList.toggle('open', S.expanded.has(alert.id));
  const line = el('div', 'rline feed-cols');
  line.appendChild(el('span', 'mono dim', fmtTime(alert.created_at)));
  line.appendChild(el('span', 'dim', alert.chain));
  const title = el('span', 'ftitle ell', alert.title);
  title.title = alert.title;
  line.appendChild(title);
  line.appendChild(contractCell(alert.chain, alert.contract, alert.label));
  line.appendChild(deliveryCell(alert));
  line.addEventListener('click', () => {
    if (S.expanded.has(alert.id)) S.expanded.delete(alert.id);
    else S.expanded.add(alert.id);
    renderFeedRow(node, alert);
  });
  node.appendChild(line);
  if (S.expanded.has(alert.id)) node.appendChild(alertDetails(alert));
}

function alertDetails(alert) {
  const box = el('div', 'details');
  const kv = el('div', 'kv');
  const add = (key, value) => {
    kv.appendChild(el('span', 'k', key));
    kv.appendChild(el('span', 'v', value));
  };
  if (alert.metric) add('Метрика', alert.metric);
  const flags = Object.entries(alert.flags || {});
  if (flags.length) add('Флаги', flags.map(([k, v]) => `${k}=${v}`).join(' · '));
  for (const [key, value] of Object.entries(alert.details || {})) add(key, value);
  box.appendChild(kv);
  const links = el('div', 'links');
  for (const hash of alert.tx_hashes || []) {
    links.appendChild(link(shortHash(hash), explorerUrl(alert.chain, 'tx', hash), 'mono'));
  }
  for (const [label, url] of Object.entries(alert.links || {})) links.appendChild(link(label, url));
  if (links.childNodes.length) box.appendChild(links);
  for (const [sink, info] of Object.entries(alert.delivery || {})) {
    if (info.error) box.appendChild(el('div', 'err', `${sink}: ${info.error}`));
  }
  if (HEX40.test(alert.contract)) {
    const actions = el('div', 'actions');
    actions.appendChild(button('Карточка контракта', 'ghost', () => navigateCard(alert.chain, alert.contract, alert.id)));
    box.appendChild(actions);
  }
  return box;
}

// ------------------------------------------------------------------ шумные

const loadNoisy = serial(async () => {
  const data = await api(`/api/noisy?${query({hours: $('noisy-hours').value, limit: 100})}`);
  const body = $('noisy-body');
  syncRows(body, data.contracts, (row) => `${row.chain}:${row.contract}`, renderNoisyRow);
  setEmpty(body, data.contracts.length === 0, 'за период сообщений не было');
});

function renderNoisyRow(node, row) {
  clear(node);
  const line = el('div', 'rline noisy-cols');
  line.appendChild(contractCell(row.chain, row.contract, row.label));
  line.appendChild(el('span', 'dim', row.chain));
  line.appendChild(el('span', 'num', row.messages));
  line.appendChild(el('span', 'num', row.repeats));
  const signals = el('span', 'ell mono dim', Object.entries(row.signals).map(([s, n]) => `${s} ×${n}`).join(' · '));
  signals.title = signals.textContent;
  line.appendChild(signals);
  line.appendChild(el('span', 'dim', ago(row.last_at)));
  const status = el('span', 'chips');
  if (row.mute) status.appendChild(el('span', 'chip warn', `заглушён ${term(row.mute.until_ts)}`));
  if (row.rule) status.appendChild(el('span', `chip ${row.rule.disabled ? 'off' : ''}`,
                                      row.rule.disabled ? 'правило выключено' : 'правило файла'));
  if (!row.mute && HEX40.test(row.contract)) {
    status.appendChild(button('Заглушить…', 'ghost', () => navigateCard(row.chain, row.contract, null)));
  }
  line.appendChild(status);
  node.appendChild(line);
}

// ------------------------------------------------------------------ заглушено

const loadMutes = serial(async () => {
  S.mutes = await api('/api/mutes');
  renderMutes();
});

function renderMutes() {
  const data = S.mutes;
  if (!data) return;
  $('mutes-active-title').textContent = `Действуют · ${data.active.length}`;
  const active = $('mutes-active');
  syncRows(active, data.active, (mute) => mute.id, renderActiveMute);
  setEmpty(active, !data.active.length, 'со страницы ничего не заглушено');
  const history = $('mutes-history');
  syncRows(history, data.history, (mute) => mute.id, renderHistoryMute);
  setEmpty(history, !data.history.length, 'за 7 дней глушения не снимались и не истекали');
  const rules = data.rules.map((rule) => ({...rule, confirm: S.confirmRule === `${rule.chain}:${rule.contract}`,
                                           complete: data.drops_24h_complete}));
  const rulesBody = $('rules-body');
  syncRows(rulesBody, rules, (rule) => `${rule.chain}:${rule.contract}`, renderRule);
  setEmpty(rulesBody, !rules.length, 'в config.yaml правил ignore нет');
  $('stale-panel').hidden = !data.stale_overrides.length;
  syncRows($('stale-body'), data.stale_overrides, (item) => `${item.chain}:${item.contract}`, renderStale);
}

function renderActiveMute(node, mute) {
  clear(node);
  const line = el('div', 'rline mute-cols');
  line.appendChild(contractCell(mute.chain, mute.contract, mute.label));
  line.appendChild(el('span', 'dim', mute.chain));
  const signals = el('span', 'ell mono dim', signalsText(mute.signals));
  signals.title = signals.textContent;
  line.appendChild(signals);
  const until = el('span', null, term(mute.until_ts));
  until.title = `заглушён ${fmtTime(mute.created_at)}`;
  line.appendChild(until);
  const note = el('span', 'ell dim', mute.note || '');
  note.title = mute.note || '';
  line.appendChild(note);
  const actions = el('span', 'btns');
  for (const duration of S.meta.durations) {
    actions.appendChild(button(durationLabel(duration), 'ghost', () => act(
      () => api(`/api/mutes/${mute.id}`, {method: 'PATCH', body: {duration_sec: duration}}),
      `новый срок: ${durationLabel(duration)}`), 'новый срок от текущего момента'));
  }
  actions.appendChild(button('Снять', 'danger', () => act(
    () => api(`/api/mutes/${mute.id}`, {method: 'DELETE'}), 'глушение снято')));
  line.appendChild(actions);
  node.appendChild(line);
}

function renderHistoryMute(node, mute) {
  clear(node);
  const line = el('div', 'rline mute-cols');
  line.appendChild(contractCell(mute.chain, mute.contract, mute.label));
  line.appendChild(el('span', 'dim', mute.chain));
  const signals = el('span', 'ell mono dim', signalsText(mute.signals));
  signals.title = signals.textContent;
  line.appendChild(signals);
  const removed = mute.removed_at !== null && (mute.until_ts === null || mute.removed_at < mute.until_ts);
  line.appendChild(el('span', 'dim', `${removed ? 'снято' : 'истекло'} ${fmtTime(mute.ended_at)}`));
  const note = el('span', 'ell dim', mute.note || '');
  note.title = mute.note || '';
  line.appendChild(note);
  const actions = el('span', 'btns');
  actions.appendChild(el('span', 'muted', 'вернуть:'));
  for (const duration of S.meta.durations) {
    actions.appendChild(button(durationLabel(duration), 'ghost', () => act(
      () => api('/api/mutes', {method: 'POST', body: {chain: mute.chain, contract: mute.contract, duration_sec: duration,
                                                      signals: mute.signals, note: mute.note}}),
      `заглушено снова: ${durationLabel(duration)}`)));
  }
  line.appendChild(actions);
  node.appendChild(line);
}

function renderRule(node, rule) {
  clear(node);
  const key = `${rule.chain}:${rule.contract}`;
  const line = el('div', 'rline rule-cols');
  line.appendChild(el('span', 'dim', rule.chain));
  line.appendChild(contractCell(rule.chain, rule.contract, rule.label));
  const signals = el('span', 'ell mono dim', signalsText(rule.signals));
  signals.title = signals.textContent;
  line.appendChild(signals);
  const note = el('span', 'ell dim', rule.note || '');
  note.title = rule.note || '';
  line.appendChild(note);
  line.appendChild(chipCell(rule.disabled ? 'выключено' : 'действует', rule.disabled ? 'bad' : 'ok',
                            `за сутки заглушило: ${rule.drops_24h}`));
  const actions = el('span', 'btns');
  if (rule.disabled) {
    actions.appendChild(button('Включить обратно', 'ghost', () => act(
      () => api(`/api/ignore-overrides/${rule.chain}/${rule.contract}`, {method: 'DELETE'}), 'правило снова действует')));
  } else {
    actions.appendChild(button('Выключить…', 'danger', () => {
      S.confirmRule = key;
      renderMutes();
    }));
  }
  line.appendChild(actions);
  node.appendChild(line);
  if (rule.confirm && !rule.disabled) {
    const box = el('div', 'confirm');
    const count = rule.complete
      ? `За сутки это правило заглушило ${rule.drops_24h} ${plural(rule.drops_24h, 'алерт', 'алерта', 'алертов')}.`
      : `Данных за сутки ещё нет: журнал ведётся меньше суток (пока ${rule.drops_24h}).`;
    box.appendChild(el('span', null, `${count} После выключения они пойдут в каналы. Выключить правило для ${rule.label || rule.contract}?`));
    box.appendChild(button('Выключить', 'danger', () => {
      S.confirmRule = null;
      act(() => api(`/api/ignore-overrides/${rule.chain}/${rule.contract}`, {method: 'PUT', body: {}}),
          'правило выключено');
    }));
    box.appendChild(button('Отмена', 'ghost', () => {
      S.confirmRule = null;
      renderMutes();
    }));
    node.appendChild(box);
  }
}

function renderStale(node, item) {
  clear(node);
  const line = el('div', 'rline rule-cols');
  line.appendChild(el('span', 'dim', item.chain));
  line.appendChild(el('span', 'mono ell', item.contract));
  line.appendChild(el('span', 'ell dim', item.note || ''));
  line.appendChild(el('span', 'dim', `выключено ${fmtTime(item.disabled_at)}`));
  line.appendChild(el('span'));
  const actions = el('span', 'btns');
  actions.appendChild(button('Удалить', 'ghost', () => act(
    () => api(`/api/ignore-overrides/${item.chain}/${item.contract}`, {method: 'DELETE'}), 'устаревшее выключение удалено')));
  line.appendChild(actions);
  node.appendChild(line);
}

function buildManualMute() {
  const box = $('manual-mute');
  clear(box);
  const selected = new Set(S.meta.signals.default);
  const form = el('div', 'mute-form');
  const fields = el('div', 'line');
  const chain = el('select');
  for (const item of S.meta.chains) {
    const option = el('option', null, `${item.slug} — ${item.name}`);
    option.value = item.slug;
    chain.appendChild(option);
  }
  const address = el('input');
  address.type = 'text';
  address.placeholder = 'адрес контракта 0x…';
  address.spellcheck = false;
  address.autocomplete = 'off';
  const note = el('input');
  note.type = 'text';
  note.placeholder = 'заметка (необязательно)';
  note.maxLength = S.meta.limits.note;
  fields.append(chain, address, note);
  form.appendChild(fields);
  form.appendChild(signalPicker(selected));
  const presets = el('div', 'line');
  presets.appendChild(el('span', 'muted', 'заглушить на:'));
  for (const duration of S.meta.durations) {
    presets.appendChild(button(durationLabel(duration), duration === null ? 'ghost' : '', () => {
      const value = address.value.trim();
      if (!HEX40.test(value)) {
        toast('адрес: 0x и 40 hex-символов', 'bad');
        return;
      }
      if (!selected.size) {
        toast('выберите хотя бы один сигнал', 'bad');
        return;
      }
      act(async () => {
        await api('/api/mutes', {method: 'POST', body: {chain: chain.value, contract: value.toLowerCase(),
                                                        duration_sec: duration, signals: Array.from(selected),
                                                        note: note.value.trim() || null}});
        address.value = '';
        note.value = '';
      }, `заглушено: ${durationLabel(duration)}`);
    }));
  }
  form.appendChild(presets);
  box.appendChild(form);
}

// ------------------------------------------------------------------ повторы

const loadRepeats = serial(async () => {
  const data = await api('/api/repeats');
  const rows = data.signals.map((row) => ({...row, estimate: S.estimates.get(row.signal) || ''}));
  syncRows($('repeats-body'), rows, (row) => row.signal, renderRepeatRow);
});

// Ряд строится один раз, дальше обновляются только текстовые ячейки: поле ввода не пересоздаётся под пальцами.
function renderRepeatRow(node, row) {
  if (!node.cells) {
    const signal = row.signal;
    const cells = {
      signal: el('span', 'mono', signal),
      messages: el('span', 'num'),
      repeats: el('span', 'num'),
      interval: el('span'),
      input: el('input'),
      actions: el('span', 'btns'),
      estimate: el('span', 'dim'),
    };
    cells.input.type = 'number';
    cells.input.min = '0';
    cells.input.step = '1';
    cells.input.max = String(S.meta.limits.max_repeat_sec / 60);
    cells.input.addEventListener('input', () => {
      if (cells.input.value === '') S.repeatInputs.delete(signal);
      else S.repeatInputs.set(signal, cells.input.value);
    });
    const seconds = () => {
      const raw = cells.input.value.trim();
      if (!/^\d+(\.\d+)?$/.test(raw)) {
        toast('интервал: число минут', 'bad');
        return null;
      }
      const value = Math.round(Number(raw) * 60);
      if (value > S.meta.limits.max_repeat_sec) {
        toast(`интервал: не больше ${S.meta.limits.max_repeat_sec / 60} мин`, 'bad');
        return null;
      }
      return value;
    };
    cells.actions.appendChild(button('Оценить', 'ghost', async () => {
      const value = seconds();
      if (value === null) return;
      try {
        const result = await api(`/api/repeats/estimate?${query({signal, interval_sec: value})}`);
        const text = result.estimate === null
          ? result.note
          : `за сутки было ${result.sent_24h}, стало бы ${result.estimate}`;
        S.estimates.set(signal, text);
        cells.estimate.textContent = text;
      } catch (error) {
        toast(error.message, 'bad');
      }
    }));
    cells.actions.appendChild(button('Применить', '', () => {
      const value = seconds();
      if (value === null) return;
      act(async () => {
        await api(`/api/repeats/${signal}`, {method: 'PUT', body: {interval_sec: value}});
        S.repeatInputs.delete(signal);
        S.estimates.delete(signal);
        cells.input.value = '';
      }, `${signal}: интервал ${value ? span(value) : 'снят'}`);
    }));
    cells.reset = button('Сбросить', 'ghost', () => act(async () => {
      await api(`/api/repeats/${signal}`, {method: 'DELETE'});
      S.estimates.delete(signal);
    }, `${signal}: интервал из config.yaml`));
    cells.actions.appendChild(cells.reset);
    const line = el('div', 'rline repeat-cols');
    for (const name of ['signal', 'messages', 'repeats', 'interval', 'input', 'actions', 'estimate']) {
      line.appendChild(cells[name]);
    }
    clear(node);
    node.appendChild(line);
    node.cells = cells;
  }
  const cells = node.cells;
  cells.messages.textContent = row.messages_24h;
  cells.repeats.textContent = row.repeats_24h;
  cells.interval.textContent = `${row.interval_sec ? span(row.interval_sec) : 'без интервала'} · ${SOURCES[row.source] || row.source}`;
  cells.interval.title = `config.yaml: ${row.config_sec === null ? '—' : span(row.config_sec)}; по умолчанию: ${span(row.default_sec)}`;
  cells.input.placeholder = String(Math.round(row.interval_sec / 60));
  cells.reset.hidden = row.source !== 'page';
  cells.estimate.textContent = row.estimate;
}

// ------------------------------------------------------------------ отброшено

const loadDrops = serial(async () => {
  const data = await api(`/api/drops?${query({hours: $('drops-hours').value, reason: $('drops-reason').value,
                                              chain: $('drops-chain').value, limit: 200})}`);
  const body = $('drops-body');
  syncRows(body, data.groups, (g) => `${g.chain}:${g.contract}:${g.signal}:${g.reason}`, renderDropRow);
  setEmpty(body, !data.groups.length, 'за период ничего не отброшено');
  $('drops-totals').textContent = Object.entries(data.totals)
    .map(([reason, n]) => `${REASONS[reason] || reason} ${n}`).join(' · ');
  $('drops-foot').textContent = data.lost
    ? `журнал переполнялся: потеряно ${data.lost}, ждут записи ${data.pending}`
    : (data.pending ? `ещё ${data.pending} записей ждут сброса в базу (раз в 30 с)` : '');
});

function renderDropRow(node, group) {
  clear(node);
  const line = el('div', 'rline drop-cols');
  line.appendChild(contractCell(group.chain, group.contract, group.label));
  line.appendChild(el('span', 'dim', group.chain));
  line.appendChild(el('span', 'mono dim ell', group.signal));
  line.appendChild(chipCell(REASONS[group.reason] || group.reason,
                            group.reason === 'mute' || group.reason === 'ignore' ? 'warn' : ''));
  line.appendChild(el('span', 'num', group.count));
  line.appendChild(el('span', 'dim', ago(group.last_at)));
  const detail = el('span', 'ell dim', group.detail || '');
  detail.title = group.detail || '';
  line.appendChild(detail);
  node.appendChild(line);
}

// ------------------------------------------------------------------ лог

const loadLogs = serial(async () => {
  const level = $('logs-level').value;
  const body = $('logs-body');
  if (level !== S.logs.level) {
    S.logs = {after: 0, level, lines: 0};
    clear(body);
  }
  const data = await api(`/api/logs?${query({after: S.logs.after, level, limit: 1000})}`);
  if (!data.enabled) {
    $('logs-count').textContent = 'лог страницы выключен';
    return;
  }
  if (data.last_seq < S.logs.after) {
    S.logs.after = 0;            // монитор перезапущен: номера начались заново
    return;
  }
  const atBottom = body.scrollTop + body.clientHeight >= body.scrollHeight - 30;
  for (const item of data.lines) {
    const row = el('div', 'logline');
    row.appendChild(el('span', 't', `${fmtClock(item.ts)} `));
    row.appendChild(el('span', `lv ${item.level}`, item.level));
    row.appendChild(el('span', 'lg', `${item.logger} `));
    row.appendChild(document.createTextNode(item.text));
    body.appendChild(row);
    S.logs.after = Math.max(S.logs.after, item.seq);
  }
  while (body.childElementCount > MAX_LOG_LINES) body.firstChild.remove();
  $('logs-count').textContent = `строк ${body.childElementCount}`;
  if (data.lines.length && $('logs-follow').checked && (atBottom || S.logs.lines === 0)) {
    body.scrollTop = body.scrollHeight;
  }
  S.logs.lines = body.childElementCount;
});

// ------------------------------------------------------------------ карточка контракта

function navigateCard(chain, contract, alertId) {
  const hash = `#/c/${chain}/${contract.toLowerCase()}${alertId ? `?alert=${alertId}` : ''}`;
  if (location.hash === hash) openCard(chain, contract.toLowerCase(), alertId);
  else location.hash = hash;
}

function openCard(chain, contract, alertId) {
  const same = S.card && S.card.chain === chain && S.card.contract === contract;
  if (!same) {
    S.card = {chain, contract, alertId, form: null, formSig: null};
    S.cardData = null;
    clear($('card-body'));
    $('card-label').textContent = 'загрузка…';
    clear($('card-sub'));
  } else if (alertId) {
    S.card.alertId = alertId;
  }
  $('card').hidden = false;
  document.body.classList.add('with-card');
  loadCard();
}

function hideCard() {
  S.card = null;
  S.cardData = null;
  $('card').hidden = true;
  document.body.classList.remove('with-card');
}

function closeCard() {
  if (!S.card) return;
  hideCard();
  history.replaceState(null, '', `#/${S.tab}`);
}

const loadCard = serial(async () => {
  const card = S.card;
  if (!card) return;
  let data;
  try {
    data = await api(`/api/contract/${encodeURIComponent(card.chain)}/${card.contract}`);
  } catch (error) {
    if (S.card === card) {
      $('card-label').textContent = 'карточка не загрузилась';
      $('card-sub').textContent = error.message;
    }
    return;
  }
  if (S.card !== card) return;
  S.cardData = data;
  renderCard(card, data);
});

function renderCard(card, data) {
  $('card-label').textContent = data.label || 'без метки';
  const sub = $('card-sub');
  clear(sub);
  sub.appendChild(el('span', null, data.chain_name));
  sub.appendChild(el('span', null, data.contract));
  sub.appendChild(button('копировать', 'ghost', () => {
    navigator.clipboard.writeText(data.contract)
      .then(() => toast('адрес скопирован', 'ok'), () => toast('буфер обмена недоступен', 'bad'));
  }));
  const body = $('card-body');
  const formSig = JSON.stringify([data.mute && [data.mute.id, data.mute.until_ts, data.mute.signals, data.mute.note],
                                  data.rule]);
  // Форма пересобирается, только когда глушение изменилось: иначе опрос раз в 5 с стирал бы введённое.
  if (card.formSig !== formSig || !body.firstChild) {
    card.formSig = formSig;
    card.form = {signals: new Set(data.mute ? data.mute.signals : S.meta.signals.default),
                 note: (data.mute && data.mute.note) || ''};
    clear(body);
    body.appendChild(cardStatus(card, data));
    body.appendChild(el('div', 'card-sec card-links'));
    body.appendChild(el('div', 'card-sec card-alerts'));
    body.appendChild(el('div', 'card-sec card-drops'));
  }
  fillCardLinks(body.querySelector('.card-links'), data);
  fillCardAlerts(body.querySelector('.card-alerts'), card, data);
  fillCardDrops(body.querySelector('.card-drops'), data);
}

function cardStatus(card, data) {
  const section = el('div', 'card-sec');
  section.appendChild(el('h3', null, 'Статус'));
  if (data.rule) {
    const rule = data.rule;
    section.appendChild(el('div', 'hint', rule.disabled
      ? `Правило config.yaml (${signalsText(rule.signals)}) выключено со страницы — алерты идут.`
      : `Правило config.yaml глушит: ${signalsText(rule.signals)}${rule.note ? ` — ${rule.note}` : ''}.`));
  }
  const mute = data.mute;
  section.appendChild(el('div', mute ? null : 'dim', mute
    ? `Заглушён ${term(mute.until_ts)} · с ${fmtTime(mute.created_at)}${mute.note ? ` · ${mute.note}` : ''}`
    : 'Со страницы не заглушён.'));
  if (mute) section.appendChild(el('div', 'mono dim', signalsText(mute.signals)));
  const form = el('div', 'mute-form');
  const presets = el('div', 'line');
  presets.appendChild(el('span', 'muted', mute ? 'новый срок:' : 'заглушить на:'));
  for (const duration of S.meta.durations) {
    presets.appendChild(button(durationLabel(duration), duration === null ? 'ghost' : '', () => cardMute(duration)));
  }
  if (mute) {
    presets.appendChild(button('Снять', 'danger', () => act(
      () => api(`/api/mutes/${mute.id}`, {method: 'DELETE'}), 'глушение снято')));
  }
  form.appendChild(presets);
  form.appendChild(signalPicker(card.form.signals));
  const note = el('input');
  note.type = 'text';
  note.placeholder = 'заметка (необязательно)';
  note.maxLength = S.meta.limits.note;
  note.value = card.form.note;
  note.addEventListener('input', () => { card.form.note = note.value; });
  form.appendChild(note);
  section.appendChild(form);
  return section;
}

function cardMute(duration) {
  const card = S.card;
  const data = S.cardData;
  if (!card || !data) return;
  const signals = Array.from(card.form.signals);
  if (!signals.length) {
    toast('выберите хотя бы один сигнал', 'bad');
    return;
  }
  const note = card.form.note.trim() || null;
  if (data.mute) {
    act(() => api(`/api/mutes/${data.mute.id}`, {method: 'PATCH', body: {duration_sec: duration, signals, note}}),
        `новый срок: ${durationLabel(duration)}`);
  } else {
    act(() => api('/api/mutes', {method: 'POST', body: {chain: card.chain, contract: card.contract,
                                                        duration_sec: duration, signals, note,
                                                        alert_id: card.alertId}}),
        `заглушено: ${durationLabel(duration)}`);
  }
}

function fillCardLinks(section, data) {
  clear(section);
  section.appendChild(el('h3', null, 'Ссылки'));
  const links = el('div', 'links');
  if (data.explorer_url) links.appendChild(link('explorer', data.explorer_url));
  for (const [label, url] of Object.entries(data.links || {})) links.appendChild(link(label, url));
  if (!links.childNodes.length) links.appendChild(el('span', 'dim', 'нет'));
  section.appendChild(links);
}

function fillCardAlerts(section, card, data) {
  clear(section);
  const count = data.alerts.length;
  section.appendChild(el('h3', null, `Алерты · ${count}${count >= 50 ? '+' : ''}`));
  if (!count) {
    section.appendChild(el('div', 'dim', 'алертов по контракту нет'));
    return;
  }
  const list = el('div', 'card-list');
  for (const alert of data.alerts) {
    const item = el('div', `item${alert.id === card.alertId ? ' sel' : ''}`);
    item.appendChild(el('span', 'mono dim', fmtTime(alert.created_at)));
    const title = el('span', 'ell', alert.title);
    title.title = alert.title;
    item.appendChild(title);
    list.appendChild(item);
  }
  section.appendChild(list);
}

function fillCardDrops(section, data) {
  clear(section);
  section.appendChild(el('h3', null, 'Отброшено за 7 дней'));
  if (!data.drops.length) {
    section.appendChild(el('div', 'dim', 'ничего'));
    return;
  }
  const list = el('div', 'card-list');
  for (const group of data.drops) {
    const item = el('div', 'item');
    item.appendChild(el('span', 'mono dim', `${group.count} ×`));
    const text = el('span', 'ell', `${REASONS[group.reason] || group.reason} · ${group.signal}${group.detail ? ` · ${group.detail}` : ''}`);
    text.title = `последнее ${fmtTime(group.last_at)}`;
    item.appendChild(text);
    list.appendChild(item);
  }
  section.appendChild(list);
}

// ------------------------------------------------------------------ вкладки, адрес, опрос

const TABS = {
  feed: {load: () => loadFeed()},
  noisy: {load: () => loadNoisy()},
  mutes: {load: () => loadMutes()},
  repeats: {load: () => loadRepeats()},
  drops: {load: () => loadDrops()},
  logs: {load: () => loadLogs()},
  state: {load: () => (S.state ? renderState(S.state) : loadHeader())},
};

function showTab(name) {
  const tab = TABS[name] ? name : 'feed';
  S.tab = tab;
  for (const node of document.querySelectorAll('#tabs button')) node.classList.toggle('active', node.dataset.tab === tab);
  for (const node of document.querySelectorAll('main > .tab')) node.classList.toggle('active', node.id === `tab-${tab}`);
  if (!S.card) history.replaceState(null, '', `#/${tab}`);
  TABS[tab].load();
}

function parseHash() {
  let hash = '';
  try {
    hash = decodeURIComponent(location.hash.replace(/^#/, ''));
  } catch (error) {
    return {tab: null};
  }
  const card = hash.match(/^\/c\/([a-z0-9_-]+)\/(0x[0-9a-fA-F]{40})(?:\?alert=([0-9a-f]{32}))?$/);
  if (card) return {card: {chain: card[1], contract: card[2].toLowerCase(), alertId: card[3] || null}};
  const tab = hash.match(/^\/([a-z]+)$/);
  return {tab: tab ? tab[1] : null};
}

function applyHash() {
  const route = parseHash();
  if (route.card) {
    if (!chainOf(route.card.chain)) {
      toast(`сеть ${route.card.chain} не включена`, 'bad');
      return;
    }
    openCard(route.card.chain, route.card.contract, route.card.alertId);
    return;
  }
  if (S.card) hideCard();
  if (route.tab && TABS[route.tab] && route.tab !== S.tab) showTab(route.tab);
}

function tick() {
  if (document.visibilityState !== 'visible' || !S.meta) return;
  loadHeader();
  if (S.tab !== 'state') TABS[S.tab].load();
  if (S.card) loadCard();
}

function fillSelect(select, values, labelOf) {
  for (const value of values) {
    const option = el('option', null, labelOf ? labelOf(value) : value);
    option.value = value;
    select.appendChild(option);
  }
}

function wire() {
  for (const node of document.querySelectorAll('#tabs button')) {
    node.addEventListener('click', () => showTab(node.dataset.tab));
  }
  let feedTimer = null;
  const refeed = () => {
    clearTimeout(feedTimer);
    feedTimer = setTimeout(() => loadFeed(), 300);
  };
  $('feed-chain').addEventListener('change', refeed);
  $('feed-signal').addEventListener('change', refeed);
  $('feed-contract').addEventListener('input', refeed);
  $('feed-q').addEventListener('input', refeed);
  $('feed-more').addEventListener('click', () => loadMoreFeed().catch((error) => toast(error.message, 'bad')));
  $('noisy-hours').addEventListener('change', () => loadNoisy());
  for (const id of ['drops-hours', 'drops-reason', 'drops-chain']) $(id).addEventListener('change', () => loadDrops());
  $('logs-level').addEventListener('change', () => loadLogs());
  $('logs-clear').addEventListener('click', () => {
    clear($('logs-body'));
    $('logs-count').textContent = '';
  });
  $('card-close').addEventListener('click', closeCard);
  document.addEventListener('keydown', (event) => {
    if (event.key === 'Escape' && S.card) closeCard();
  });
  window.addEventListener('hashchange', applyHash);
  document.addEventListener('visibilitychange', () => {
    if (document.visibilityState === 'visible') tick();
  });
}

async function boot() {
  try {
    S.meta = await api('/api/meta');
  } catch (error) {
    const box = $('status');
    clear(box);
    box.appendChild(el('span', 'dot dead'));
    box.appendChild(el('span', null, 'монитор не отвечает, повтор через 3 с'));
    setTimeout(boot, 3000);
    return;
  }
  fillSelect($('feed-chain'), S.meta.chains.map((chain) => chain.slug));
  fillSelect($('drops-chain'), S.meta.chains.map((chain) => chain.slug));
  fillSelect($('feed-signal'), S.meta.signals.all);
  fillSelect($('drops-reason'), S.meta.reasons, (reason) => REASONS[reason] || reason);
  buildManualMute();
  wire();
  const route = parseHash();
  // Карточка открывается раньше вкладки: showTab без открытой карточки переписал бы адрес на #/feed.
  if (route.card) applyHash();
  showTab(route.tab || 'feed');
  loadHeader();
  setInterval(tick, TICK_MS);
}

boot();
