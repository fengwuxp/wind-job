/* 管理界面只表达意图；执行权、版本条件及结果由 Server 裁决。 */
const $ = (selector) => document.querySelector(selector);
const PAGE_SIZE = 20;
const STORAGE_KEY = 'wind.tianshu.pending.v1';
const state = { application: '', jobs: [], job: null, tab: 'overview', runs: [], run: null, shards: [], shard: null,
  attempts: [], audit: [], auditType: 'configuration-changes', more: {}, loading: {}, errors: {}, epoch: 0 };
let pending = null;
let invalidPending = false;
let writing = false;
let writeGeneration = 0;
let editor = null;
let opener = null;
const dialog = $('#editor');
const escape = (value) => String(value ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
function segment(value) {
  if (value === '.' || value === '..') throw new Error('网页路径不支持单独的 . 或 .. 标识，请使用 Java 管理入口。');
  return encodeURIComponent(value);
}
function requestId() {
  const source = globalThis.crypto;
  if (typeof source?.randomUUID === 'function') return source.randomUUID();
  if (typeof source?.getRandomValues !== 'function') throw new Error('浏览器无法生成安全请求标识，请更换支持 Web Crypto 的浏览器。');
  const bytes = source.getRandomValues(new Uint8Array(16));
  bytes[6] = (bytes[6] & 15) | 64;
  bytes[8] = (bytes[8] & 63) | 128;
  const hex = Array.from(bytes, (value) => value.toString(16).padStart(2, '0')).join('');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}
function ownedJob(value, application, name) { return value?.key?.application === application && (name === undefined || value.key.name === name); }
function ownedRun(value, application, name, id) { return value?.jobKey?.application === application && value.jobKey.name === name && (id === undefined || value.runId === id); }
function requireOwner(valid) { if (!valid) throw new Error('服务响应与当前查询对象不一致，已拒绝显示。'); }
function collectionOwner(name) {
  const application = state.application, job = state.job?.key.name, run = state.run?.runId, work = state.shard?.workItemId;
  if (name === 'jobs') return (value) => ownedJob(value, application);
  if (name === 'runs') return (value) => ownedRun(value, application, job);
  if (name === 'shards') return (value) => value?.runId === run;
  if (name === 'attempts') return (value) => value?.workItemId === work;
  return (value) => ownedJob(value?.before, application, job) && ownedJob(value?.after, application, job);
}
const rootPath = (application) => `/management/v1/applications/${segment(application)}/jobs`;
const jobPath = (application, name) => `${rootPath(application)}/${segment(name)}`;
const currentPath = () => jobPath(state.application, state.job.key.name);
const runPath = () => `${currentPath()}/runs/${segment(state.run.runId)}`;
const text = (value) => escape(value ?? '—');
const date = (value) => value ? text(new Date(value).toLocaleString('zh-CN', { hour12: false })) : '—';
const number = (value) => Number.isSafeInteger(value) ? String(value) : '超出网页可安全表示范围';
const knownStates = { ENABLED: ['已启用', 'green'], PAUSED: ['已暂停', 'amber'], RETIRED: ['已退役', ''], OPEN: ['处理中', 'blue'],
  SUCCEEDED: ['成功', 'green'], FAILED: ['失败', 'red'], CANCELLED: ['已取消', ''], UNKNOWN: ['结果未知', 'amber'],
  ABANDONED: ['已放弃', ''], READY: ['等待分配', 'blue'], CLAIMED: ['已分配', 'blue'], BLOCKED: ['待核实', 'amber'],
  GRANTED: ['等待开始许可', 'blue'], ACTIVE: ['执行授权中', 'blue'], REJECTED: ['未开始执行', ''], YIELDED: ['已让出', 'blue'],
  EXPIRED: ['授权过期', 'amber'], UNCONFIRMED: ['未确认', 'amber'] };
function badge(value) { const [label, color] = knownStates[value] ?? [value, '']; return `<span class="status ${color}">${text(label)}</span>`; }
function notice(message, kind = '') { const node = $('#notice'); node.className = kind; node.textContent = message; node.hidden = !message; }
function safeVersion(value) { if (!Number.isSafeInteger(value) || value < 1) throw new Error('版本号超出网页可安全处理范围，请使用 Java 管理入口。'); return value; }
function errorMessage(error) {
  const messages = { STATE_CONFLICT: '状态或版本冲突。请刷新当前任务／运行，核对状态后重新操作。', REQUEST_CONFLICT: '请求内容冲突或不符合约束，请核对配置与参数。',
    NOT_FOUND: '对象不存在或不属于当前应用，请刷新列表。', UNAVAILABLE: '调度服务暂不可用。', ACCESS_DENIED: '该操作被服务端拒绝。', EXECUTION_EXPIRED: '执行授权已失效，请刷新运行事实。' };
  return messages[error.code] ?? error.message ?? '请求失败，请稍后重试。';
}
async function api(path, method = 'GET', body) {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 15000);
  try {
    const response = await fetch(path, { method, signal: controller.signal, cache: 'no-store', headers: { Accept: 'application/json', ...(body ? { 'Content-Type': 'application/json' } : {}) }, body: body ? JSON.stringify(body) : undefined });
    let payload;
    try { payload = await response.json(); } catch { throw Object.assign(new Error('服务返回了无法识别的响应。'), { uncertain: true }); }
    if (!response.ok) throw Object.assign(new Error(`请求失败（HTTP ${response.status}）`), { code: payload.error, status: response.status, uncertain: response.status >= 500 || response.status === 408 });
    if (payload.version !== 1 || !Object.hasOwn(payload, 'result')) throw Object.assign(new Error('服务响应版本或内容不受支持。'), { uncertain: true });
    return payload.result;
  } catch (error) {
    if (error instanceof TypeError || error.name === 'AbortError') throw Object.assign(new Error('网络中断或请求超时。'), { uncertain: true });
    throw error;
  } finally { clearTimeout(timeout); }
}
function table(headers, rows) { return `<div class="table-wrap"><table><thead><tr>${headers.map((h) => `<th scope="col">${h}</th>`).join('')}</tr></thead><tbody>${rows.join('')}</tbody></table></div>`; }
function action(name, label, extra = '') { return `<button type="button" data-action="${name}" ${extra}>${label}</button>`; }
function busy(name) { return state.loading[name] ? '<p class="help" role="status">正在加载…</p>' : ''; }
function queryError(name, retry) { return state.errors[name] ? `<div class="inline-error" role="alert">${text(state.errors[name])}${action(retry, '重试查询')}</div>` : ''; }
function more(name) { return state.more[name] ? `<div class="pagination">${action(`more-${name}`, '加载更多', state.loading[name] ? 'disabled' : '')}</div>` : ''; }
function facts(entries) { return `<dl class="facts">${entries.map(([label, value, wide]) => `<div${wide ? ' class="wide"' : ''}><dt>${label}</dt><dd>${value}</dd></div>`).join('')}</dl>`; }
function configFacts(job) {
  const policy = job.executionPolicy;
  return facts([['处理器', text(job.handlerKey)], ['配置版本', number(job.version ?? job.definitionVersion)], ['逻辑分片', job.sharding ? text(job.sharding.count) : '旧协议工作'],
    ['计划', job.schedule ? text(job.schedule.cron) : '仅手动触发'], ['计划时区', text(job.schedule?.zoneId)], ['漏触发', job.schedule ? text({ SKIP: '跳过', FIRE_ONCE: '合并补跑一次' }[job.schedule.misfirePolicy]) : '—'],
    ['恢复范围', text({ NONE: '不自动恢复', AFTER_FAILURE: '已确认失败后', INCLUDING_UNCONFIRMED: '含未确认执行' }[policy.recoveryMode] ?? policy.recoveryMode)],
    ['尝试预算', text(policy.maxAttempts)], ['尝试期限', text(policy.attemptTimeout)], ['重试间隔', text(policy.retryDelay)], ['整轮期限', text(policy.runTimeout ?? '未设置')],
    ['安全让出', job.handlerCapability?.safeYield ? '处理器已声明支持' : '未声明'], ['业务参数', `<pre>${text(job.parameters)}</pre>`, true], ['分片参数', `<pre>${text(JSON.stringify(job.sharding?.parameters ?? {}, null, 2))}</pre>`, true]]);
}
function render() {
  const blocked = Boolean(pending || invalidPending || writing);
  $('#application').disabled = blocked;
  $('#load-application').disabled = blocked;
  $('#create-job').disabled = !state.application || blocked;
  $('#refresh-jobs').disabled = !state.application || state.loading.jobs;
  $('#scope-label').textContent = state.application ? `应用：${state.application} · 按任务名称分页` : '请选择应用范围';
  const content = $('#jobs-content');
  content.className = '';
  let rows = state.jobs.map((job) => `<tr${state.job?.key.name === job.key.name ? ' class="selected"' : ''}><td><button class="link" type="button" data-action="select-job" data-name="${escape(job.key.name)}">${text(job.key.name)}</button></td><td>${text(job.handlerKey)}</td><td>${job.schedule ? `<span class="mono">${text(job.schedule.cron)}</span><span class="cell-note">${text(job.schedule.zoneId)}</span>` : '手动触发'}</td><td>${text(job.sharding?.count ?? '旧协议')}</td><td>${badge(job.state)}</td><td>${number(job.version)}</td></tr>`);
  content.innerHTML = queryError('jobs', 'refresh-jobs') + busy('jobs') + (rows.length ? table(['任务名称', '处理器', '计划', '分片', '状态', '版本'], rows) : `<div class="empty">${state.loading.jobs ? '正在读取任务列表' : state.application ? '当前没有已加载的任务。可创建任务或刷新重试。' : '输入应用标识，加载已登记的任务。'}</div>`);
  $('#more-jobs').hidden = !state.more.jobs;
  $('#more-jobs').disabled = state.loading.jobs;
  const section = $('#detail');
  section.hidden = !state.job;
  if (state.job) {
    const job = state.job;
    const disabled = blocked ? 'disabled' : '';
    const stateAction = job.state === 'RETIRED' ? '' : action('change-state', job.state === 'ENABLED' ? '暂停任务' : '恢复任务', `${disabled} data-next="${job.state === 'ENABLED' ? 'PAUSED' : 'ENABLED'}"`);
    section.innerHTML = `<div class="detail-header"><div><h2>${text(job.key.name)} ${badge(job.state)}</h2><p>应用 ${text(state.application)} · 配置版本 ${number(job.version)}</p></div><div class="actions">${action('refresh-job', '刷新详情')}${action('trigger', '手动触发', `${disabled} class="primary" ${job.state !== 'ENABLED' ? 'disabled' : ''}`)}${stateAction}</div></div>
      <div class="tabs" role="tablist" aria-label="任务详情">${[['overview', '任务配置'], ['runs', '运行记录'], ['audit', '变更记录']].map(([tab, label]) => action('tab', label, `role="tab" aria-selected="${state.tab === tab}" data-tab="${tab}"`)).join('')}</div>
      <div class="detail-body" role="tabpanel">${queryError('job', 'refresh-job')}${state.tab === 'overview' ? `${configFacts(job)}<div class="subsection actions">${action('edit', '编辑配置', disabled)}${job.state !== 'RETIRED' ? action('retire', '退役任务', `${disabled} class="danger"`) : '<p class="muted">任务已退役，历史保留，不能恢复。</p>'}</div>` : state.tab === 'runs' ? renderRuns() : renderAudit()}</div>`;
  }
  renderPending();
}
function renderRuns() {
  const rows = state.runs.map((run) => `<tr${state.run?.runId === run.runId ? ' class="selected"' : ''}><td><button type="button" class="link mono" data-action="select-run" data-id="${escape(run.runId)}">${text(run.runId)}</button></td><td>${badge(run.state)}${run.cancelRequestedAt ? '<span class="cell-note">已请求取消，等待实际收尾</span>' : ''}</td><td>${date(run.acceptedAt)}</td><td>${text(run.trigger ?? '—')}</td></tr>`);
  return `<div class="subheading"><h3>运行历史</h3>${action('refresh-runs', '刷新运行')}</div><p class="help">按运行标识分页，不按时间排序。触发受理后，请刷新查看当前执行结果。</p>${queryError('runs', 'refresh-runs')}${busy('runs')}${rows.length ? table(['运行标识', '状态', '受理时间', '来源'], rows) : '<p class="muted">当前没有已加载的运行。</p>'}${more('runs')}${state.run ? renderRun() : ''}`;
}
function renderRun() {
  const run = state.run;
  const cancel = run.state === 'OPEN' ? action('cancel-run', '请求取消本轮', `class="danger" ${pending || invalidPending ? 'disabled' : ''}`) : '';
  return `<div class="subsection"><div class="subheading"><h3>本次运行 <span class="mono">${text(run.runId)}</span></h3><div class="actions">${action('refresh-run', '刷新本轮')}${cancel}</div></div>${queryError('run', 'refresh-run')}
    ${facts([['当前结果', badge(run.state)], ['冻结配置版本', number(run.definitionVersion)], ['受理时间', date(run.acceptedAt)], ['计划时间', date(run.scheduledAt)], ['取消请求', date(run.cancelRequestedAt)], ['逻辑分片', text(run.sharding?.count ?? '旧协议')], ['本轮参数', `<pre>${text(run.parameters)}</pre>`, true]])}
    <div class="subsection"><div class="subheading"><h3>分片明细</h3>${action('refresh-shards', '刷新分片')}</div>${queryError('shards', 'refresh-shards')}${busy('shards')}${state.shards.length ? table(['逻辑片', '分片标识', '状态', '未确认执行'], state.shards.map((shard) => `<tr${state.shard?.workItemId === shard.workItemId ? ' class="selected"' : ''}><td>${text(shard.shard?.index ?? '旧协议')}</td><td><button type="button" class="link mono" data-action="select-shard" data-id="${escape(shard.workItemId)}">${text(shard.workItemId)}</button></td><td>${badge(shard.state)}</td><td>${shard.unresolvedExecution ? '有待核实事实' : '无'}</td></tr>`)) : '<p class="muted">当前没有已加载的分片。</p>'}${more('shards')}${state.shard ? renderAttempts() : ''}</div>
    <details class="subsection"><summary>本轮取消记录</summary><div class="actions">${action('load-cancellations', '读取取消记录')}</div><div id="cancellation-history"></div></details></div>`;
}
function renderAttempts() {
  return `<div class="subsection"><div class="subheading"><h3>执行尝试 · 片 ${text(state.shard.shard?.index ?? '旧协议')}</h3>${action('refresh-attempts', '刷新尝试')}</div><p class="help">授权时间不等于业务开始时间；摘要不包含完整业务日志。</p>${queryError('attempts', 'refresh-attempts')}${busy('attempts')}${state.attempts.length ? table(['代次 / 执行标识', '状态', 'Worker', '授权 / 结束时间', '结果摘要'], state.attempts.map((attempt) => `<tr><td>${text(attempt.attemptNumber)}<span class="cell-note mono">${text(attempt.attemptId)}</span></td><td>${badge(attempt.state)}</td><td class="mono">${text(attempt.workerId)}</td><td>${date(attempt.claimedAt)}<span class="cell-note">${date(attempt.finishedAt)}</span></td><td>${text(attempt.detail)}</td></tr>`)) : '<p class="muted">当前没有已加载的执行尝试。</p>'}${more('attempts')}</div>`;
}
function renderAudit() {
  const records = state.audit;
  return `<div class="subheading"><h3>操作记录</h3><div class="actions">${action('audit-kind', '配置变更', `data-kind="configuration-changes" ${state.auditType === 'configuration-changes' ? 'disabled' : ''}`)}${action('audit-kind', '状态变更', `data-kind="state-changes" ${state.auditType === 'state-changes' ? 'disabled' : ''}`)}${action('refresh-audit', '刷新记录')}</div></div>${queryError('audit', 'refresh-audit')}${busy('audit')}${records.length ? table(['版本 / 序号', '操作者声明', '原因', '变更结果'], records.map((record) => `<tr><td>${text(record.sequence ?? record.after?.version)}</td><td>${text(record.request?.operatorId)}</td><td>${text(record.request?.reason)}</td><td>${text(record.before?.state)} → ${text(record.after?.state)}<span class="cell-note">配置版本 ${number(record.after?.version)}</span></td></tr>`)) : '<p class="muted">当前没有已加载的操作记录。</p>'}${more('audit')}`;
}
async function loadCollection(name, path, cursorKey, cursorValue, append = false) {
  if (state.loading[name]) return;
  const epoch = state.epoch;
  const belongs = collectionOwner(name);
  state.loading[name] = true; state.errors[name] = ''; render();
  try {
    const query = new URLSearchParams({ limit: String(PAGE_SIZE) });
    if (append && cursorValue != null) {
      if (['afterVersion', 'afterSequence', 'afterAttemptNumber'].includes(cursorKey) && (!Number.isSafeInteger(cursorValue) || cursorValue < 0)) {
        throw new Error('分页序号超出网页可安全处理范围，请使用 Java 管理入口。');
      }
      query.set(cursorKey, String(cursorValue));
    }
    const result = await api(`${path}?${query.toString().replace(/\+/g, '%20')}`);
    if (epoch !== state.epoch) return;
    if (!Array.isArray(result)) throw new Error('服务返回的列表格式不正确。');
    requireOwner(result.every(belongs));
    state[name] = append ? [...state[name], ...result] : result;
    state.more[name] = result.length === PAGE_SIZE;
  } catch (error) { if (epoch === state.epoch) state.errors[name] = errorMessage(error); }
  finally { if (epoch === state.epoch) { state.loading[name] = false; render(); } }
}
function loadJobs(append = false) { if (!state.application) return; return loadCollection('jobs', rootPath(state.application), 'afterName', state.jobs.at(-1)?.key.name, append); }
function loadRuns(append = false) { if (!state.job) return; return loadCollection('runs', `${currentPath()}/runs`, 'afterRunId', state.runs.at(-1)?.runId, append); }
function loadShards(append = false) { if (!state.run) return; return loadCollection('shards', `${runPath()}/shards`, 'afterWorkItemId', state.shards.at(-1)?.workItemId, append); }
function loadAttempts(append = false) { if (!state.shard) return; return loadCollection('attempts', `${runPath()}/shards/${segment(state.shard.workItemId)}/attempts`, 'afterAttemptNumber', state.attempts.at(-1)?.attemptNumber, append); }
function loadAudit(append = false) {
  const last = state.audit.at(-1);
  const key = state.auditType === 'configuration-changes' ? 'afterVersion' : 'afterSequence';
  return loadCollection('audit', `${currentPath()}/${state.auditType}`, key, last?.sequence ?? last?.after?.version, append);
}
function invalidate() { state.epoch++; state.loading = {}; state.errors = {}; }
async function selectJob(name, refresh = false) {
  if (!refresh) { invalidate(); state.job = null; state.run = null; state.shard = null; state.runs = []; state.shards = []; state.attempts = []; state.audit = []; state.more = {}; state.tab = 'overview'; }
  const epoch = state.epoch, application = state.application;
  render();
  try {
    const job = await api(jobPath(application, name));
    if (epoch !== state.epoch) return;
    requireOwner(ownedJob(job, application, name));
    state.job = job; state.errors.job = ''; render();
    if (!refresh) $('#detail').scrollIntoView({ behavior: 'instant', block: 'nearest' });
    return epoch;
  } catch (error) { if (epoch === state.epoch) { notice(errorMessage(error), 'error'); state.errors.job = errorMessage(error); render(); } }
}
async function selectRun(id, refresh = false) {
  if (!refresh) { invalidate(); state.run = null; state.shards = []; state.shard = null; state.attempts = []; state.more.shards = false; state.more.attempts = false; }
  const epoch = state.epoch, application = state.application, name = state.job.key.name;
  render();
  try {
    const run = await api(`${jobPath(application, name)}/runs/${segment(id)}`);
    if (epoch !== state.epoch) return;
    requireOwner(ownedRun(run, application, name, id));
    state.run = run; state.runs = state.runs.map((item) => item.runId === run.runId ? run : item); state.errors.run = ''; render(); await loadShards();
  } catch (error) { if (epoch === state.epoch) { state.errors.run = errorMessage(error); notice(errorMessage(error), 'error'); render(); } }
}
async function selectShard(id) { const shard = state.shards.find((s) => s.workItemId === id); requireOwner(shard && shard.runId === state.run?.runId); invalidate(); state.shard = shard; state.attempts = []; state.more.attempts = false; render(); await loadAttempts(); }
function field(name, label, value = '', options = {}) {
  const id = `field-${name}`;
  const control = options.options ? `<select id="${id}" name="${name}">${options.options.map(([key, title]) => `<option value="${escape(key)}" ${key === value ? 'selected' : ''}>${title}</option>`).join('')}</select>`
    : options.textarea ? `<textarea id="${id}" name="${name}" ${options.required ? 'required' : ''}>${escape(value)}</textarea>`
    : `<input id="${id}" name="${name}" value="${escape(value)}" ${options.required ? 'required' : ''} ${options.number ? `type="number" min="${options.min ?? 1}" max="${options.max ?? 2147483647}" step="1"` : 'type="text"'} ${options.disabled ? 'disabled' : ''}>`;
  return `<div class="field${options.wide ? ' wide' : ''}"><label for="${id}">${label}</label>${control}${options.help ? `<small>${options.help}</small>` : ''}</div>`;
}
function formConfiguration(job) {
  const policy = job?.executionPolicy ?? { maxAttempts: 1, recoveryMode: 'NONE', retryDelay: 'PT0S', attemptTimeout: 'PT1M', runTimeout: null };
  return `<div class="form-grid">${job ? '' : field('name', '任务名称', '', { required: true })}${field('handlerKey', '处理器标识', job?.handlerKey, { required: true, help: '由业务应用声明；不是 Java 类名。' })}${job ? '' : field('initialState', '初始状态', 'PAUSED', { options: [['PAUSED', '暂停'], ['ENABLED', '启用']] })}${field('shardCount', '逻辑分片数', job?.sharding?.count ?? 1, { number: true, max: 1024, required: true })}${field('parameters', '默认业务参数', job?.parameters ?? '', { textarea: true, wide: true, help: '原样传给处理器，可为空文本。' })}${field('shardParameters', '分片参数（JSON 对象）', JSON.stringify(job?.sharding?.parameters ?? {}, null, 2), { textarea: true, wide: true, help: '例如 {"0":"范围A"}；键为从 0 开始的片号，值为字符串。' })}</div>
    <h3 class="form-divider">执行与恢复</h3><div class="form-grid">${field('maxAttempts', '尝试预算', policy.maxAttempts, { number: true, required: true, help: '包含首次执行；安全让出不消耗预算。' })}${field('recoveryMode', '自动恢复范围', policy.recoveryMode, { options: [['NONE', '不自动恢复'], ['AFTER_FAILURE', '已确认失败后恢复'], ['INCLUDING_UNCONFIRMED', '包含未确认执行']], help: '不能超过处理器声明的安全上限。' })}${field('retryDelay', '失败重试间隔', policy.retryDelay, { required: true, help: 'ISO 8601 时长，例如 PT10S。' })}${field('attemptTimeout', '尝试期限', policy.attemptTimeout, { required: true, help: '自授权起算，例如 PT5M。' })}${field('runTimeout', '整轮期限', policy.runTimeout ?? '', { help: '可空；例如 PT1H。' })}</div>
    <h3 class="form-divider">调度计划</h3><div class="form-grid">${field('cron', 'Cron 表达式', job?.schedule?.cron ?? '', { help: '留空表示仅手动触发；六字段，例如 0 * * * * *。' })}${field('zoneId', '计划时区', job?.schedule?.zoneId ?? '', { help: '配置 Cron 时必须填写，例如 Asia/Shanghai。' })}${field('misfirePolicy', '错过触发时', job?.schedule?.misfirePolicy ?? 'SKIP', { options: [['SKIP', '跳过'], ['FIRE_ONCE', '合并补跑一次']] })}</div>`;
}
function governanceFields() { return `<div class="form-grid">${field('operatorId', '操作者声明', '', { required: true, help: '用于操作记录，不作为认证身份。' })}${field('reason', '操作原因', '', { required: true })}</div>`; }
function openEditor(kind, nextState) {
  if (pending || invalidPending || writing) return;
  const job = state.job;
  if (kind !== 'create' && !job) return;
  try { if (kind === 'edit' || kind === 'state') safeVersion(job.version); if (kind === 'cancel') safeVersion(state.run.version); }
  catch (error) { notice(error.message, 'error'); return; }
  if (kind === 'edit' && !job.sharding) { notice('旧协议任务不能在此转换分片，请使用原管理入口。', 'error'); return; }
  opener = document.activeElement;
  editor = { kind, application: state.application, name: job?.key.name, runId: state.run?.runId, expectedVersion: kind === 'cancel' ? state.run.version : job?.version, nextState };
  const titles = { create: '创建任务', edit: '编辑任务配置', trigger: '手动触发', state: { PAUSED: '暂停任务', ENABLED: '恢复任务', RETIRED: '退役任务' }[nextState], cancel: '请求取消本轮' };
  $('#editor-title').textContent = titles[kind];
  $('#editor-description').textContent = kind === 'create' ? `在应用 ${state.application} 中登记任务。应用启动不会覆盖此配置。` : kind === 'edit' ? `${job.key.name} · 基于版本 ${job.version} 修改，已有运行继续使用原快照。` : kind === 'trigger' ? `${job.key.name} · 受理后生成新运行，提交成功不代表业务已经完成。` : kind === 'cancel' ? `运行 ${state.run.runId} · 仅请求协作停止，已成功或未知结果不会被抹除。` : nextState === 'RETIRED' ? `${job.key.name} · 退役后不能恢复，已有运行和历史保留。请核对后确认。` : nextState === 'PAUSED' ? `${job.key.name} · 暂停阻止新运行，已有运行继续执行。` : `${job.key.name} · 恢复后按当前计划继续，不补暂停期间的周期。`;
  $('#editor-fields').innerHTML = ['create', 'edit'].includes(kind) ? formConfiguration(kind === 'edit' ? job : null) + (kind === 'edit' ? `<h3 class="form-divider">操作记录</h3>${governanceFields()}` : '') : kind === 'trigger' ? `<label class="checkbox-label"><input id="use-default" name="useDefault" type="checkbox" checked>使用任务默认参数</label><div id="override-parameters" hidden>${field('parameters', '本轮覆盖参数', '', { textarea: true, wide: true, help: '取消勾选后即使用此文本，空字符串也是明确覆盖。' })}</div>` : governanceFields();
  $('#editor-error').hidden = true;
  $('#version-conflict').hidden = true;
  $('#version-comparison').innerHTML = '';
  $('#version-confirm').checked = false;
  $('#submit-editor').textContent = kind === 'create' ? '创建任务' : kind === 'edit' ? '保存配置' : kind === 'trigger' ? '确认触发' : kind === 'cancel' ? '确认请求取消' : `确认${titles[kind]}`;
  $('#submit-editor').className = (kind === 'cancel' || nextState === 'RETIRED') ? 'danger' : 'primary';
  $('#submit-editor').disabled = false;
  $('#cancel-editor').disabled = false;
  $('#close-editor').disabled = false;
  dialog.showModal();
  if (kind === 'cancel' || nextState === 'RETIRED') $('#cancel-editor').focus();
}
function closeEditor() { if (writing) return; dialog.close(); editor = null; if (opener?.isConnected) opener.focus(); }
function readSpec(form) {
  const count = Number(form.get('shardCount'));
  const parameters = JSON.parse(form.get('shardParameters'));
  if (!parameters || Array.isArray(parameters) || typeof parameters !== 'object') throw new Error('分片参数必须为 JSON 对象。');
  for (const [key, value] of Object.entries(parameters)) {
    if (!/^(0|[1-9]\d*)$/.test(key) || Number(key) >= count || typeof value !== 'string') throw new Error('分片参数的键必须是有效片号，值必须是字符串。');
  }
  const cron = form.get('cron').trim();
  const zone = form.get('zoneId').trim();
  if (cron && !zone) throw new Error('请明确填写计划时区。');
  if (!cron && zone) throw new Error('仅手动触发时不需要计划时区，请清空时区或填写 Cron。');
  return { handlerKey: form.get('handlerKey'), parameters: form.get('parameters'), executionPolicy: { maxAttempts: Number(form.get('maxAttempts')), recoveryMode: form.get('recoveryMode'), retryDelay: form.get('retryDelay'), attemptTimeout: form.get('attemptTimeout'), runTimeout: form.get('runTimeout') || null }, sharding: { count, parameters }, schedule: cron ? { cron, zoneId: zone, misfirePolicy: form.get('misfirePolicy') } : null };
}
function endpoint(command) {
  const base = jobPath(command.application, command.name);
  if (command.kind === 'create') return rootPath(command.application);
  if (command.kind === 'edit') return `${base}/configuration`;
  if (command.kind === 'trigger') return `${base}/runs`;
  if (command.kind === 'state') return `${base}/state-changes`;
  return `${base}/runs/${segment(command.runId)}/cancellations`;
}
function commandFromForm() {
  const form = new FormData($('#editor-form'));
  const command = { schema: 1, kind: editor.kind, application: editor.application, name: editor.name ?? '', runId: editor.runId ?? null, body: {}, label: $('#editor-title').textContent };
  if (editor.kind === 'create') { command.name = form.get('name'); command.body = { name: command.name, initialState: form.get('initialState'), spec: readSpec(form) }; }
  else if (editor.kind === 'trigger') command.body = { requestId: requestId(), parameters: form.has('useDefault') ? null : form.get('parameters') };
  else {
    command.body = { expectedVersion: safeVersion(editor.expectedVersion), requestId: requestId(), operatorId: form.get('operatorId'), reason: form.get('reason') };
    if (editor.kind === 'edit') command.body.spec = readSpec(form);
    if (editor.kind === 'state') command.body.nextState = editor.nextState;
  }
  segment(command.application); segment(command.name);
  return command;
}
function validPending(value) {
  if (!value || value.schema !== 1 || !['create', 'edit', 'trigger', 'state', 'cancel'].includes(value.kind)) return false;
  if (![value.application, value.name, value.label].every((v) => typeof v === 'string' && v.length > 0 && v.length <= 256)) return false;
  if ([value.application, value.name, value.runId].some((v) => v === '.' || v === '..')) return false;
  if (!value.body || typeof value.body !== 'object' || Array.isArray(value.body)) return false;
  if (value.kind === 'cancel' && (typeof value.runId !== 'string' || !value.runId || value.runId.length > 256)) return false;
  if (value.kind !== 'create' && (typeof value.body.requestId !== 'string' || !value.body.requestId || value.body.requestId.length > 256)) return false;
  if (['edit', 'state', 'cancel'].includes(value.kind)) {
    if (!Number.isSafeInteger(value.body.expectedVersion) || value.body.expectedVersion < 1) return false;
    if (![value.body.operatorId, value.body.reason].every((v) => typeof v === 'string' && v.trim())) return false;
  }
  if (value.kind === 'trigger' && value.body.parameters !== null && typeof value.body.parameters !== 'string') return false;
  if (value.kind === 'state' && !['ENABLED', 'PAUSED', 'RETIRED'].includes(value.body.nextState)) return false;
  if (value.kind === 'create' && (value.body.name !== value.name || !['ENABLED', 'PAUSED'].includes(value.body.initialState))) return false;
  if (['create', 'edit'].includes(value.kind) && (!value.body.spec || typeof value.body.spec !== 'object' || Array.isArray(value.body.spec))) return false;
  return JSON.stringify(value).length <= 1024 * 1024;
}
function persist(command) {
  if (!validPending(command)) throw new Error('请求无法安全保存，请核对标识与内容大小。');
  sessionStorage.setItem(STORAGE_KEY, JSON.stringify(command));
  pending = command;
}
function clearPending() { sessionStorage.removeItem(STORAGE_KEY); pending = null; }
function renderPending() {
  const panel = $('#pending-panel'); panel.hidden = !pending && !invalidPending;
  if (invalidPending) { panel.innerHTML = '<h2 id="pending-title">保留的请求无法读取</h2><p>未自动发送该记录。请先在管理端核对之前的操作结果；清除本地记录不会撤销服务端操作。</p>' + action('clear-invalid', '已核对，清除无效本地记录'); return; }
  if (!pending) return;
  panel.innerHTML = `<h2 id="pending-title">${writing ? '正在提交' : '操作结果待确认'}</h2><p>${text(pending.label)} · ${text(pending.application)} / ${text(pending.name)}</p><p class="mono">请求标识：${text(pending.body.requestId ?? `任务名 ${pending.name}`)}</p><p>结果未知时不会发起新操作。重试会发送原目标、原参数和原请求身份；保留内容仅存于当前浏览器标签页会话。</p><div class="actions">${action('retry-pending', writing ? '提交中…' : '重试原请求', `class="primary" ${writing ? 'disabled' : ''}`)}</div>`;
}
function editorBusy(locked) {
  $('#editor-fields').querySelectorAll('input,textarea,select').forEach((node) => { node.disabled = locked; });
  $('#cancel-editor').disabled = writing;
  $('#close-editor').disabled = writing;
  $('#submit-editor').disabled = writing || Boolean(editor?.conflict);
  if (pending) $('#submit-editor').textContent = writing ? '提交中…' : '重试原请求';
}
async function sendPending() {
  if (!pending || writing || invalidPending) return;
  const command = pending;
  const generation = ++writeGeneration;
  invalidate();
  writing = true; render(); editorBusy(true);
  try {
    const result = await api(endpoint(command), command.kind === 'edit' ? 'PUT' : 'POST', command.body);
    const validResult = ['trigger', 'cancel'].includes(command.kind)
      ? ownedRun(result, command.application, command.name, command.kind === 'cancel' ? command.runId : undefined)
      : ownedJob(result, command.application, command.name);
    if (!validResult) throw Object.assign(new Error('操作响应与原目标不一致。'), { uncertain: true });
    clearPending(); writing = false; closeEditor();
    notice(command.kind === 'trigger' ? `已受理运行 ${result.runId}，请查看并刷新执行结果。` : command.kind === 'cancel' ? '取消请求已受理，业务仍需协作退出；请刷新本轮结果。' : '操作已受理。当前事实以刷新后的查询结果为准。');
    if (state.application !== command.application) { invalidate(); state.application = command.application; $('#application').value = command.application; state.jobs = []; }
    const refreshEpoch = state.epoch;
    await loadJobs();
    if (state.epoch !== refreshEpoch || state.application !== command.application) return;
    const selectedEpoch = await selectJob(command.name);
    if (selectedEpoch === undefined || state.epoch !== selectedEpoch) return;
    if (command.kind === 'trigger' || command.kind === 'cancel') {
      state.tab = 'runs'; await loadRuns();
      if (state.epoch !== selectedEpoch) return;
      await selectRun(command.kind === 'trigger' ? result.runId : command.runId);
    }
  } catch (error) {
    if (generation !== writeGeneration) return;
    writing = false;
    if (!error.uncertain) clearPending();
    const message = error.uncertain ? `${errorMessage(error)} 操作可能已经提交，请重试原请求确认结果。` : errorMessage(error);
    if (dialog.open) { $('#editor-error').textContent = message; $('#editor-error').hidden = false; }
    notice(message, error.uncertain ? 'warn' : 'error');
    if (error.status === 409 && editor && ['edit', 'state', 'cancel'].includes(editor.kind)) {
      editor.conflict = true;
      $('#version-conflict').hidden = false;
      $('#version-confirm').checked = false;
      $('#version-confirm').disabled = true;
      $('#version-comparison').innerHTML = '';
    }
    editorBusy(Boolean(pending));
  } finally { if (generation === writeGeneration) { writing = false; render(); } }
}
// 仅在服务端明确拒绝后的409路径重新取版本；不修改未知结果对应的原请求。
$('#reload-version').addEventListener('click', async () => {
  if (!editor || pending || writing) return;
  const currentEditor = editor;
  const button = $('#reload-version');
  button.disabled = true;
  editor.conflict = true;
  $('#submit-editor').disabled = true;
  $('#version-confirm').checked = false;
  $('#version-confirm').disabled = true;
  try {
    const base = jobPath(currentEditor.application, currentEditor.name);
    const current = await api(currentEditor.kind === 'cancel' ? `${base}/runs/${segment(currentEditor.runId)}` : base);
    if (editor !== currentEditor || pending) return;
    requireOwner(currentEditor.kind === 'cancel'
      ? ownedRun(current, currentEditor.application, currentEditor.name, currentEditor.runId)
      : ownedJob(current, currentEditor.application, currentEditor.name));
    const version = safeVersion(current.version);
    const submitted = currentEditor.kind === 'edit' ? Object.fromEntries(new FormData($('#editor-form')))
      : { nextState: currentEditor.nextState ?? '请求取消本轮', reason: $('#field-reason').value };
    const actual = currentEditor.kind === 'cancel'
      ? { version, state: current.state, cancelRequestedAt: current.cancelRequestedAt }
      : { version, state: current.state, handlerKey: current.handlerKey, parameters: current.parameters,
          sharding: current.sharding, executionPolicy: current.executionPolicy, schedule: current.schedule };
    $('#version-comparison').innerHTML = `<p class="help">原版本 ${number(currentEditor.expectedVersion)} → 当前版本 ${number(version)}。输入已保留；核对以下事实后再次确认提交，不会自动覆盖或重发。</p><details open><summary>服务端当前事实</summary><pre>${text(JSON.stringify(actual, null, 2))}</pre></details><details><summary>保留的待提交内容</summary><pre>${text(JSON.stringify(submitted, null, 2))}</pre></details>`;
    currentEditor.expectedVersion = version;
    $('#version-confirm').disabled = false;
    $('#submit-editor').textContent = `基于版本 ${version} 确认提交`;
  } catch (error) {
    if (editor === currentEditor) { $('#editor-error').textContent = errorMessage(error); $('#editor-error').hidden = false; }
  } finally { button.disabled = false; }
});
$('#version-confirm').addEventListener('change', (event) => {
  if (!editor || pending || writing || event.target.disabled) return;
  editor.conflict = !event.target.checked;
  $('#submit-editor').disabled = editor.conflict;
});
$('#scope-form').addEventListener('submit', async (event) => {
  event.preventDefault(); if (pending || invalidPending) return;
  const application = $('#application').value.trim();
  if (!application) return;
  try { segment(application); invalidate(); state.application = application; state.jobs = []; state.job = null; state.run = null; state.more = {}; notice(''); render(); await loadJobs(); }
  catch (error) { notice(errorMessage(error), 'error'); }
});
$('#editor-form').addEventListener('submit', async (event) => {
  event.preventDefault(); if (writing) return;
  if (pending) { await sendPending(); return; }
  if (editor?.conflict) return;
  try { persist(commandFromForm()); await sendPending(); }
  catch (error) { $('#editor-error').textContent = errorMessage(error); $('#editor-error').hidden = false; }
});
$('#close-editor').addEventListener('click', closeEditor);
$('#cancel-editor').addEventListener('click', closeEditor);
dialog.addEventListener('cancel', (event) => { if (writing) event.preventDefault(); });
dialog.addEventListener('close', () => { editor = null; });
$('#editor-fields').addEventListener('change', (event) => { if (event.target.id === 'use-default') $('#override-parameters').hidden = event.target.checked; });
document.addEventListener('click', async (event) => {
  const button = event.target.closest('button[data-action]'); if (!button || button.disabled) return;
  const name = button.dataset.action;
  try {
    if (name === 'refresh-jobs') await loadJobs();
    else if (name === 'more-jobs') await loadJobs(true);
    else if (name === 'select-job') await selectJob(button.dataset.name);
    else if (name === 'refresh-job') await selectJob(state.job.key.name, true);
    else if (name === 'create') openEditor('create');
    else if (name === 'edit') openEditor('edit');
    else if (name === 'trigger') openEditor('trigger');
    else if (name === 'change-state') openEditor('state', button.dataset.next);
    else if (name === 'retire') openEditor('state', 'RETIRED');
    else if (name === 'cancel-run') openEditor('cancel');
    else if (name === 'tab') { state.tab = button.dataset.tab; render(); if (state.tab === 'runs') await loadRuns(); if (state.tab === 'audit') await loadAudit(); }
    else if (name === 'refresh-runs') await loadRuns();
    else if (name === 'more-runs') await loadRuns(true);
    else if (name === 'select-run') await selectRun(button.dataset.id);
    else if (name === 'refresh-run') await selectRun(state.run.runId, true);
    else if (name === 'refresh-shards') await loadShards();
    else if (name === 'more-shards') await loadShards(true);
    else if (name === 'select-shard') await selectShard(button.dataset.id);
    else if (name === 'refresh-attempts') await loadAttempts();
    else if (name === 'more-attempts') await loadAttempts(true);
    else if (name === 'audit-kind') { invalidate(); state.auditType = button.dataset.kind; state.audit = []; state.more.audit = false; await loadAudit(); }
    else if (name === 'refresh-audit') await loadAudit();
    else if (name === 'more-audit') await loadAudit(true);
    else if (name === 'retry-pending') await sendPending();
    else if (name === 'clear-invalid') { sessionStorage.removeItem(STORAGE_KEY); invalidPending = false; render(); }
    else if (name === 'load-cancellations') {
      const epoch = state.epoch, application = state.application, job = state.job.key.name, run = state.run.runId; button.disabled = true;
      try { const records = await api(`${runPath()}/cancellations?limit=100`); if (epoch !== state.epoch) return; requireOwner(Array.isArray(records) && records.every((record) => ownedRun(record.after, application, job, run) && record.request?.runId === run)); $('#cancellation-history').innerHTML = records.length ? `<pre>${text(JSON.stringify(records, null, 2))}</pre><p class="help">最多显示100条，完整历史请使用管理接口分页查询。</p>` : '<p class="help">没有取消记录。</p>'; }
      finally { if (button.isConnected) button.disabled = false; }
    }
  } catch (error) { notice(errorMessage(error), 'error'); }
});
try { const stored = sessionStorage.getItem(STORAGE_KEY); if (stored) { const value = JSON.parse(stored); if (!validPending(value)) throw new Error('invalid pending'); pending = value; } }
catch { invalidPending = true; }
render();
