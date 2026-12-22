import { AttemptLogs } from './AttemptLogs';
import { useLayoutEffect, useRef, useState } from 'react';
import type { ReactNode } from 'react';
import { Alert, Button, Input, Tabs } from 'antd';
import JobEditor from './JobEditor';
import RerunEditor from './RerunEditor';
import WorkerPanel from './WorkerPanel';
import type { Attempt, AuditRecord, CancellationRecord, Command, EditorTarget, Job, JobState, ResolutionAction, ResolutionRecord, RerunRecord, Run, RunPage, Shard } from './types';
import { api, ApiError, clearPending, commandEndpoint, errorMessage, jobPath, ownedJob, ownedRun, ownedShard, PAGE_SIZE, pageQuery, readPending, requireOwner, rootPath, safeVersion, savePending, segment, shardPath } from './api';

type Tab = 'overview' | 'runs' | 'audit';
type ListName = 'jobs' | 'runs' | 'shards' | 'attempts' | 'audit' | 'cancellations' | 'resolutions';
type QueryName = ListName | 'job' | 'run' | 'shard' | 'rerun';
interface RunFilter { state: string; acceptedFrom: string; acceptedUntil: string }
interface RunFilterDraft { state: string; fromLocal: string; untilLocal: string }
const emptyRunFilter = (): RunFilter => ({ state: '', acceptedFrom: '', acceptedUntil: '' });
const emptyRunDraft = (): RunFilterDraft => ({ state: '', fromLocal: '', untilLocal: '' });
interface View {
  application: string;
  jobs: Job[];
  job: Job | null;
  tab: Tab;
  runs: Run[];
  runFilter: RunFilter;
  runCursor: string | null;
  runRetryAppend: boolean;
  run: Run | null;
  requestedRunId: string | null;
  rerun: RerunRecord | null;
  shards: Shard[];
  shard: Shard | null;
  requestedShardId: string | null;
  resolutions: ResolutionRecord[] | null;
  attempts: Attempt[];
  audit: AuditRecord[];
  cancellations: CancellationRecord[] | null;
  auditType: 'configuration-changes' | 'state-changes';
  more: Partial<Record<ListName, boolean>>;
  loading: Partial<Record<QueryName, boolean>>;
  errors: Partial<Record<QueryName, string>>;
}
const initialView = (): View => ({ application: '', jobs: [], job: null, tab: 'overview', runs: [], run: null, requestedRunId: null, rerun: null,
  runFilter: emptyRunFilter(), runCursor: null, runRetryAppend: false, shards: [], shard: null, requestedShardId: null,
  resolutions: null, attempts: [], audit: [], cancellations: null, auditType: 'configuration-changes', more: {}, loading: {}, errors: {} });
const labels: Record<string, [string, string]> = {
  ENABLED: ['已启用', 'green'], PAUSED: ['已暂停', 'amber'], RETIRED: ['已退役', ''], OPEN: ['处理中', 'blue'], SUCCEEDED: ['成功', 'green'],
  FAILED: ['失败', 'red'], CANCELLED: ['已取消', ''], UNKNOWN: ['结果未知', 'amber'], ABANDONED: ['已放弃', ''], READY: ['等待分配', 'blue'],
  CLAIMED: ['已分配', 'blue'], BLOCKED: ['待核实', 'amber'], GRANTED: ['等待开始许可', 'blue'], ACTIVE: ['执行授权中', 'blue'],
  REJECTED: ['未开始执行', ''], YIELDED: ['已让出', 'blue'], EXPIRED: ['授权过期', 'amber'], UNCONFIRMED: ['未确认', 'amber'],
};
const resolutionLabels: Record<ResolutionAction, string> = {
  CONFIRM_SUCCEEDED: '确认业务成功', CONFIRM_FAILED: '确认业务失败', CONFIRM_EXECUTION_SAFE: '解除旧执行风险',
  RETRY: '重试本工作', ABANDON: '放弃本工作',
};
const text = (value: unknown) => value == null ? '—' : String(value);
const date = (value: string | null | undefined) => value ? new Date(value).toLocaleString('zh-CN', { hour12: false }) : '—';
const number = (value: number) => Number.isSafeInteger(value) ? String(value) : '超出网页可安全表示范围';
const localTimeZone = Intl.DateTimeFormat().resolvedOptions().timeZone;
function queryInstant(value: string): string {
  if (!value) return '';
  const parsed = new Date(value);
  if (!Number.isFinite(parsed.getTime())) throw new Error('受理时间无效，请重新选择。');
  const parts = value.split(/[-T:]/).map(Number);
  const sameLocalTime = parsed.getFullYear() === parts[0] && parsed.getMonth() + 1 === parts[1] && parsed.getDate() === parts[2]
    && parsed.getHours() === parts[3] && parsed.getMinutes() === parts[4] && parsed.getSeconds() === (parts[5] ?? 0);
  if (!sameLocalTime) throw new Error('此本地时间不存在或已被调整，请选择有效时间。');
  return parsed.toISOString();
}
function Status({ value }: { value: string }) {
  const [label, color] = labels[value] ?? [value, ''];
  return <span className={`status ${color}`}>{label}</span>;
}
function Grid({ headers, children }: { headers: string[]; children: ReactNode }) {
  return <div className="table-wrap"><table><thead><tr>{headers.map(label => <th key={label} scope="col">{label}</th>)}</tr></thead><tbody>{children}</tbody></table></div>;
}
function DetailList({ entries }: { entries: [string, ReactNode, boolean?][] }) {
  return <dl className="detail-list">{entries.map(([label, value, wide]) => <div key={label} className={wide ? 'wide' : undefined}><dt>{label}</dt><dd>{value}</dd></div>)}</dl>;
}
function JobConfigurationDetails({ job }: { job: Job }) {
  const policy = job.executionPolicy;
  const recovery = { NONE: '不自动恢复', AFTER_FAILURE: '已确认失败后', INCLUDING_UNCONFIRMED: '含未确认执行' };
  return <DetailList entries={[
    ['处理器', job.handlerKey], ['配置版本', number(job.version)], ['逻辑分片', job.sharding?.count ?? '旧协议工作'],
    ['计划', job.schedule?.cron ?? '仅手动触发'], ['计划时区', text(job.schedule?.zoneId)], ['漏触发', job.schedule ? (job.schedule.misfirePolicy === 'SKIP' ? '跳过' : '合并补跑一次') : '—'],
    ['恢复范围', recovery[policy.recoveryMode] ?? policy.recoveryMode], ['尝试预算', policy.maxAttempts], ['尝试期限', policy.attemptTimeout],
    ['重试间隔', policy.retryDelay], ['整轮期限', policy.runTimeout ?? '未设置'], ['安全让出', job.handlerCapability?.safeYield ? '处理器已声明支持' : '未声明'],
    ['业务参数', <pre>{job.parameters}</pre>, true], ['分片参数', <pre>{JSON.stringify(job.sharding?.parameters ?? {}, null, 2)}</pre>, true],
  ]} />;
}

/** 单页工作台只持有选择与查询结果；异步代次封装迟到响应，不参与服务端规则裁决。 */
export default function App() {
  const [view, setView] = useState<View>(initialView);
  const current = useRef(view);
  const epoch = useRef(0);
  const tickets = useRef<Partial<Record<QueryName, number>>>({});
  const inFlight = useRef(false);
  const [applicationInput, setApplicationInput] = useState('');
  const [runDraft, setRunDraft] = useState<RunFilterDraft>(emptyRunDraft);
  const [runFilterError, setRunFilterError] = useState('');
  const [storage, setStorage] = useState(readPending);
  const [writing, setWriting] = useState(false);
  const [editor, setEditor] = useState<EditorTarget | null>(null);
  const editorIntent = useRef(0);
  const [rerunConflictDraft, setRerunConflictDraft] = useState<Command | null>(null);
  const [notice, setNotice] = useState<{ message: string; type: 'success' | 'warning' | 'error' } | null>(null);
  const opener = useRef<HTMLElement | null>(null);
  const detail = useRef<HTMLElement>(null);
  const scrollTarget = useRef<{ application: string; name: string; epoch: number } | null>(null);
  const blocked = Boolean(storage.pending || storage.invalid || writing);

  // 仅在已选任务的 DOM 提交后定位详情；切换范围后的旧请求不得移动视口。
  useLayoutEffect(() => {
    const target = scrollTarget.current;
    if (!target || target.epoch !== epoch.current || target.application !== view.application || target.name !== view.job?.key.name) return;
    scrollTarget.current = null;
    detail.current?.scrollIntoView({ behavior: 'instant', block: 'nearest' });
  }, [view.application, view.job]);

  function update(patch: Partial<View>) {
    current.current = { ...current.current, ...patch };
    setView(current.current);
  }
  function invalidate() {
    epoch.current++;
    scrollTarget.current = null;
    tickets.current = {};
    update({ loading: {}, errors: {} });
    return epoch.current;
  }
  function beginQuery(key: QueryName) {
    const ticket = (tickets.current[key] ?? 0) + 1;
    tickets.current[key] = ticket;
    const scope = epoch.current;
    update({ loading: { ...current.current.loading, [key]: true }, errors: { ...current.current.errors, [key]: '' } });
    return () => scope === epoch.current && tickets.current[key] === ticket;
  }
  function showFailure(failure: unknown) { setNotice({ message: errorMessage(failure), type: 'error' }); }

  async function loadList<T>(key: ListName, path: string, belongs: (item: T) => boolean, apply: (items: T[]) => Partial<View>, limit = PAGE_SIZE) {
    if (current.current.loading[key]) return;
    const isCurrent = beginQuery(key);
    try {
      const rows = await api<T[]>(path);
      if (!isCurrent()) return;
      requireOwner(Array.isArray(rows) && rows.every(belongs));
      update({ ...apply(rows), more: { ...current.current.more, [key]: rows.length === limit } });
    } catch (failure) {
      if (isCurrent()) update({ errors: { ...current.current.errors, [key]: errorMessage(failure) } });
    } finally {
      if (isCurrent()) update({ loading: { ...current.current.loading, [key]: false } });
    }
  }
  async function loadJobs(append = false) {
    const snapshot = current.current;
    if (!snapshot.application) return;
    const path = rootPath(snapshot.application) + pageQuery('afterName', append ? snapshot.jobs.at(-1)?.key.name : null);
    await loadList<Job>('jobs', path, item => ownedJob(item, snapshot.application), rows => ({ jobs: append ? [...current.current.jobs, ...rows] : rows }));
  }
  async function loadRuns(append = false) {
    const { application, job, runFilter, runCursor, loading } = current.current;
    if (!job || loading.runs || (append && runCursor === null)) return;
    const query = new URLSearchParams({ order: 'acceptedAtDesc', limit: String(PAGE_SIZE) });
    if (runFilter.state) query.set('state', runFilter.state);
    if (runFilter.acceptedFrom) query.set('acceptedFrom', runFilter.acceptedFrom);
    if (runFilter.acceptedUntil) query.set('acceptedUntil', runFilter.acceptedUntil);
    if (append) query.set('cursor', runCursor!);
    const isCurrent = beginQuery('runs');
    try {
      const page = await api<RunPage>(`${jobPath(application, job.key.name)}/runs?${query.toString()}`);
      if (!isCurrent()) return;
      requireOwner(Array.isArray(page?.items) && page.items.every(item => ownedRun(item, application, job.key.name)));
      if (page.nextCursor !== null && (typeof page.nextCursor !== 'string' || !page.nextCursor)) {
        throw new Error('运行查询返回了无法识别的分页游标。');
      }
      update({ runs: append ? [...current.current.runs, ...page.items] : page.items, runCursor: page.nextCursor,
        runRetryAppend: false, more: { ...current.current.more, runs: page.nextCursor !== null } });
    } catch (failure) {
      if (isCurrent()) update({ runRetryAppend: append, errors: { ...current.current.errors, runs: errorMessage(failure) } });
    } finally {
      if (isCurrent()) update({ loading: { ...current.current.loading, runs: false } });
    }
  }
  function applyRunFilter(reset = false) {
    try {
      let filter = emptyRunFilter();
      if (!reset) {
        filter = { state: runDraft.state, acceptedFrom: queryInstant(runDraft.fromLocal), acceptedUntil: queryInstant(runDraft.untilLocal) };
        if (filter.acceptedFrom && filter.acceptedUntil && Date.parse(filter.acceptedFrom) >= Date.parse(filter.acceptedUntil)) {
          throw new Error('受理起始时间必须早于截止时间。');
        }
      }
      if (reset) setRunDraft(emptyRunDraft());
      setRunFilterError('');
      invalidate();
      update({ runs: [], runFilter: filter, runCursor: null, runRetryAppend: false, more: { ...current.current.more, runs: false } });
      void loadRuns();
    } catch (failure) { setRunFilterError(errorMessage(failure)); }
  }
  async function loadShards(append = false) {
    const { application, job, run, shards } = current.current;
    if (!job || !run) return;
    await loadList<Shard>('shards', `${jobPath(application, job.key.name)}/runs/${segment(run.runId)}/shards${pageQuery('afterWorkItemId', append ? shards.at(-1)?.workItemId : null)}`,
      item => item?.runId === run.runId, rows => ({ shards: append ? [...current.current.shards, ...rows] : rows }));
  }
  async function loadAttempts(append = false) {
    const { application, job, run, shard, attempts } = current.current;
    if (!job || !run || !shard) return;
    await loadList<Attempt>('attempts', `${jobPath(application, job.key.name)}/runs/${segment(run.runId)}/shards/${segment(shard.workItemId)}/attempts${pageQuery('afterAttemptNumber', append ? attempts.at(-1)?.attemptNumber : null)}`,
      item => item?.workItemId === shard.workItemId, rows => ({ attempts: append ? [...current.current.attempts, ...rows] : rows }));
  }
  async function loadResolutions(append = false) {
    const { application, job, run, shard, resolutions } = current.current;
    if (!job || !run || !shard) return;
    const path = shardPath(application, job.key.name, run.runId, shard.workItemId);
    await loadList<ResolutionRecord>('resolutions', `${path}/resolutions${pageQuery('afterVersion', append ? resolutions?.at(-1)?.result.version : null)}`,
      item => item?.request?.workItemId === shard.workItemId && ownedShard(item?.result, run.runId, shard.workItemId),
      rows => ({ resolutions: append ? [...(current.current.resolutions ?? []), ...rows] : rows }));
  }
  async function loadAudit(append = false) {
    const { application, job, audit, auditType } = current.current;
    if (!job) return;
    const last = audit.at(-1);
    const key = auditType === 'configuration-changes' ? 'afterVersion' : 'afterSequence';
    await loadList<AuditRecord>('audit', `${jobPath(application, job.key.name)}/${auditType}${pageQuery(key, append ? last?.sequence ?? last?.after?.version : null)}`,
      item => ownedJob(item?.before, application, job.key.name) && ownedJob(item?.after, application, job.key.name), rows => ({ audit: append ? [...current.current.audit, ...rows] : rows }));
  }
  async function loadCancellations() {
    const { application, job, run } = current.current;
    if (!job || !run) return;
    await loadList<CancellationRecord>('cancellations', `${jobPath(application, job.key.name)}/runs/${segment(run.runId)}/cancellations${pageQuery(undefined, undefined, 100)}`,
      item => ownedRun(item?.before, application, job.key.name, run.runId) && ownedRun(item?.after, application, job.key.name, run.runId), rows => ({ cancellations: rows }), 100);
  }
  async function loadRerun() {
    const { application, job, run } = current.current;
    if (!job || !run || (!run.sourceRunId && run.trigger !== 'RERUN')) return;
    const isCurrent = beginQuery('rerun');
    try {
      const record = await api<RerunRecord>(`${jobPath(application, job.key.name)}/runs/${segment(run.runId)}/rerun`);
      if (!isCurrent()) return;
      requireOwner(ownedRun(record?.run, application, job.key.name, run.runId));
      requireOwner(record?.request?.jobKey?.application === application && record.request.jobKey.name === job.key.name);
      requireOwner(Boolean(run.sourceRunId) && record.request.sourceRunId === run.sourceRunId && record.run.sourceRunId === run.sourceRunId);
      update({ rerun: record });
    } catch (failure) {
      if (isCurrent()) {
        const message = failure instanceof ApiError && failure.status === 404
          ? '此运行声明了重跑来源，但未查到来源受理审计；不能视为普通运行，请核对服务端记录。' : errorMessage(failure);
        update({ errors: { ...current.current.errors, rerun: message } });
      }
    } finally {
      if (isCurrent()) update({ loading: { ...current.current.loading, rerun: false } });
    }
  }
  async function selectJob(name: string, refresh = false) {
    invalidate();
    if (!refresh) {
      setEditor(null);
      setRunDraft(emptyRunDraft()); setRunFilterError('');
      update({ job: null, run: null, requestedRunId: null, rerun: null, shard: null, requestedShardId: null, resolutions: null, runs: [],
        runFilter: emptyRunFilter(), runCursor: null, runRetryAppend: false, shards: [], attempts: [], audit: [], cancellations: null, more: {}, tab: 'overview' });
    }
    const application = current.current.application;
    const isCurrent = beginQuery('job');
    try {
      const job = await api<Job>(jobPath(application, name));
      if (!isCurrent()) return;
      requireOwner(ownedJob(job, application, name));
      if (!refresh) scrollTarget.current = { application, name, epoch: epoch.current };
      update({ job });
      return epoch.current;
    } catch (failure) {
      if (isCurrent()) { update({ errors: { ...current.current.errors, job: errorMessage(failure) } }); showFailure(failure); }
    } finally {
      if (isCurrent()) update({ loading: { ...current.current.loading, job: false } });
    }
  }
  async function selectRun(id: string) {
    const { application, job } = current.current;
    if (!job) return;
    invalidate();
    setEditor(null);
    update({ run: null, rerun: null, requestedRunId: id, shard: null, requestedShardId: null, resolutions: null, shards: [], attempts: [], cancellations: null, more: { ...current.current.more, shards: false, attempts: false, resolutions: false } });
    const isCurrent = beginQuery('run');
    try {
      const run = await api<Run>(`${jobPath(application, job.key.name)}/runs/${segment(id)}`);
      if (!isCurrent()) return;
      requireOwner(ownedRun(run, application, job.key.name, id));
      update({ run, runs: current.current.runs.map(item => item.runId === id ? run : item) });
      await Promise.all([loadShards(), loadRerun()]);
      if (isCurrent()) return epoch.current;
    } catch (failure) {
      if (isCurrent()) { update({ errors: { ...current.current.errors, run: errorMessage(failure) } }); showFailure(failure); }
    } finally {
      if (isCurrent()) update({ loading: { ...current.current.loading, run: false } });
    }
  }
  async function selectShard(id: string) {
    const { application, job, run } = current.current;
    if (!job || !run) return;
    invalidate();
    update({ shard: null, requestedShardId: id, attempts: [], resolutions: null,
      more: { ...current.current.more, attempts: false, resolutions: false } });
    const isCurrent = beginQuery('shard');
    try {
      const shard = await api<Shard>(shardPath(application, job.key.name, run.runId, id));
      if (!isCurrent()) return;
      requireOwner(ownedShard(shard, run.runId, id));
      update({ shard, shards: current.current.shards.map(item => item.workItemId === id ? shard : item) });
      await Promise.all([loadAttempts(), loadResolutions()]);
    } catch (failure) {
      if (isCurrent()) { update({ errors: { ...current.current.errors, shard: errorMessage(failure) } }); showFailure(failure); }
    } finally {
      if (isCurrent()) update({ loading: { ...current.current.loading, shard: false } });
    }
  }
  function closeEditor() {
    if (inFlight.current) return;
    editorIntent.current++;
    setEditor(null);
    requestAnimationFrame(() => { if (opener.current?.isConnected) opener.current.focus(); });
  }
  function openEditor(kind: EditorTarget['kind'], nextState?: JobState, resolutionAction?: ResolutionAction) {
    if (blocked) return;
    const { application, job, run, shard } = current.current;
    if (kind !== 'create' && !job) return;
    try {
      if (kind === 'edit' || kind === 'state') safeVersion(job!.version);
      if (kind === 'cancel') { if (!run) return; safeVersion(run.version); }
      if (kind === 'rerun') { if (!run || !run.sharding || run.state === 'OPEN') return; safeVersion(job!.version); }
      if (kind === 'resolve') { if (!run || !shard) return; safeVersion(shard.version); }
      if (kind === 'edit' && !job?.sharding) throw new Error('旧协议任务不能在此转换分片，请使用原管理入口。');
      editorIntent.current++;
      opener.current = document.activeElement as HTMLElement;
      setEditor({ kind, application, job, run, nextState, shard: shard ?? undefined, resolutionAction });
    } catch (failure) { showFailure(failure); }
  }

  async function reopenRerunDraft(command: Command) {
    if (blocked) return;
    const scope = invalidate();
    const intent = ++editorIntent.current;
    const isCurrent = () => scope === epoch.current && intent === editorIntent.current;
    const base = jobPath(command.application, command.name);
    try {
      const [job, run] = await Promise.all([api<Job>(base), api<Run>(`${base}/runs/${segment(command.runId!)}`)]);
      if (!isCurrent()) return;
      requireOwner(ownedJob(job, command.application, command.name));
      requireOwner(ownedRun(run, command.application, command.name, command.runId!));
      opener.current = document.activeElement as HTMLElement;
      setEditor({ kind: 'rerun', application: command.application, job, run, rerunDraft: command });
    } catch (failure) { if (isCurrent()) showFailure(failure); }
  }

  async function send(command: Command) {
    if (inFlight.current) return;
    // 先保存，再发送；刷新与组件重建不会生成新身份。
    try { savePending(command); }
    catch (failure) { showFailure(failure); throw failure; }
    setStorage({ pending: command, invalid: false });
    inFlight.current = true; setWriting(true);
    const writeScope = invalidate();
    let result: Job | Run | Shard;
    try {
      result = await api<Job | Run | Shard>(commandEndpoint(command), command.kind === 'edit' ? 'PUT' : 'POST', command.body);
      let belongs: boolean;
      if (command.kind === 'resolve') belongs = ownedShard(result as Shard, command.runId!, command.workItemId!);
      else if (command.kind === 'trigger' || command.kind === 'cancel' || command.kind === 'rerun') {
        belongs = ownedRun(result as Run, command.application, command.name, command.kind === 'cancel' ? command.runId! : undefined);
        if (command.kind === 'rerun') belongs = belongs && (result as Run).sourceRunId === command.runId;
      } else belongs = ownedJob(result as Job, command.application, command.name);
      if (!belongs) throw new ApiError('操作响应与原目标不一致。', undefined, undefined, true);
      try { clearPending(); }
      catch { throw new ApiError('操作已返回，但本地待确认记录无法清除。', undefined, undefined, true); }
      setStorage({ pending: null, invalid: false });
    } catch (failure) {
      if (!(failure instanceof ApiError && failure.uncertain)) {
        try { clearPending(); setStorage({ pending: null, invalid: false }); }
        catch { setStorage({ pending: command, invalid: false }); }
      }
      const uncertain = failure instanceof ApiError && failure.uncertain;
      if (command.kind === 'rerun' && failure instanceof ApiError && failure.status === 409) setRerunConflictDraft(command);
      setNotice({ message: errorMessage(failure) + (uncertain ? ' 操作可能已经提交，请重试原请求确认结果。' : ''), type: uncertain ? 'warning' : 'error' });
      inFlight.current = false; setWriting(false);
      throw failure;
    }
    inFlight.current = false; setWriting(false); setEditor(null);
    if (command.kind === 'rerun') setRerunConflictDraft(null);
    let message = '操作已受理。当前事实以刷新后的查询结果为准。';
    if (command.kind === 'trigger') message = `已受理运行 ${(result as Run).runId}，请查看并刷新执行结果。`;
    else if (command.kind === 'rerun') message = `历史重跑已受理，新运行 ${(result as Run).runId}；业务结果请查看当前运行状态，来源审计另行查询。`;
    else if (command.kind === 'cancel') message = '取消请求已受理，业务仍需协作退出；请刷新本轮结果。';
    else if (command.kind === 'resolve') message = '处置已记录，请核对刷新后的调度状态、执行风险和核实历史；受理不代表新的执行已经完成。';
    setNotice({ type: 'success', message });
    // 写入已完成；后续读取失败不能把命令重新标记成未知，也不能导航到新的用户选择中。
    if (epoch.current !== writeScope) return;
    if (current.current.application !== command.application) {
      update({ ...initialView(), application: command.application }); setApplicationInput(command.application);
    }
    try {
      await loadJobs();
      if (epoch.current !== writeScope) return;
      const selectedEpoch = await selectJob(command.name);
      if (selectedEpoch === undefined || epoch.current !== selectedEpoch) return;
      if (command.kind === 'trigger' || command.kind === 'cancel' || command.kind === 'resolve' || command.kind === 'rerun') {
        update({ tab: 'runs' }); await loadRuns();
        if (epoch.current !== selectedEpoch) return;
        const runEpoch = await selectRun(command.kind === 'trigger' || command.kind === 'rerun' ? (result as Run).runId : command.runId!);
        if (command.kind === 'resolve' && runEpoch !== undefined && epoch.current === runEpoch) await selectShard(command.workItemId!);
      }
    } catch (failure) { if (current.current.application === command.application) showFailure(failure); }
  }
  function invoke(action: () => void | Promise<unknown>) {
    try { void Promise.resolve(action()).catch(showFailure); }
    catch (failure) { showFailure(failure); }
  }
  function feedback(key: QueryName, retry: () => void | Promise<unknown>) {
    return <>{view.errors[key] && <Alert className="inline-error" type="error" showIcon description={view.errors[key]}
      action={<Button onClick={() => invoke(retry)}>重试查询</Button>} role="alert" />}
      {view.loading[key] && <p className="help" role="status">正在加载…</p>}</>;
  }
  function more(key: ListName, load: () => Promise<unknown>, label = '加载更多') {
    return view.more[key] ? <div className="pagination"><Button id={key === 'jobs' ? 'more-jobs' : undefined} data-action={`more-${key}`} disabled={view.loading[key]} onClick={() => invoke(load)}>{label}</Button></div> : null;
  }

  const job = view.job;
  const run = view.run;
  const shard = view.shard;
  let lastBusinessConfirmation: ResolutionRecord | undefined;
  for (const item of view.resolutions ?? []) {
    if (item.request.action === 'CONFIRM_SUCCEEDED' || item.request.action === 'CONFIRM_FAILED') lastBusinessConfirmation = item;
  }
  return <>
    <a className="skip-link" href="#workspace">跳到任务工作台</a>
    <aside className="sidebar" aria-label="主导航"><div className="brand"><span className="brand-mark" aria-hidden="true">枢</span><span>天枢<small>WIND TIANSHU</small></span></div>
      <div className="nav-item" aria-current="page">任务管理</div><p className="sidebar-note">定义任务，观察执行，<br />让每一次运行有迹可循。</p><span className="sidebar-foot">分布式任务调度</span></aside>
    <main id="workspace" tabIndex={-1}>
      <header className="page-header"><div><h1>任务工作台</h1><p>查看运行结果，管理任务配置与执行。</p></div><span className="environment">内网管理</span></header>
      <form className="scope-bar" id="scope-form" onSubmit={event => {
        event.preventDefault(); if (blocked) return;
        invoke(async () => { const application = applicationInput.trim(); if (!application) return; segment(application); invalidate(); setEditor(null); update({ ...initialView(), application }); setNotice(null); await loadJobs(); });
      }}>
        <label htmlFor="application">应用标识</label><Input id="application" name="application" value={applicationInput} onChange={event => setApplicationInput(event.target.value)} disabled={blocked} autoComplete="off" maxLength={256} placeholder="输入应用声明的标识" required />
        <Button type="primary" htmlType="submit" id="load-application" disabled={blocked}>加载任务</Button><span className="scope-hint">与业务应用声明保持一致</span>
      </form>
      {notice && <Alert id="notice" type={notice.type} showIcon description={notice.message} role="status" />}
      {(storage.pending || storage.invalid) && <section id="pending-panel" className="pending-panel" aria-labelledby="pending-title">
        {storage.invalid ? <><h2 id="pending-title">保留的请求无法读取</h2><p>未自动发送该记录。请先在管理端核对之前的操作结果；清除本地记录不会撤销服务端操作。</p><Button data-action="clear-invalid" onClick={() => invoke(() => { clearPending(); setStorage({ pending: null, invalid: false }); })}>已核对，清除无效本地记录</Button></>
          : <><h2 id="pending-title">{writing ? '正在提交' : '操作结果待确认'}</h2><p>{storage.pending!.label} · {storage.pending!.application} / {storage.pending!.name}</p><p className="mono">{storage.pending!.kind === 'rerun' && <>来源运行：{storage.pending!.runId}<br />所选片：{Object.keys(storage.pending!.body.sourceShardVersions as Record<string, number>).join('、')}<br /></>}{storage.pending!.kind === 'resolve' && <>运行：{storage.pending!.runId}<br />分片：{storage.pending!.workItemId}<br /></>}请求标识：{String(storage.pending!.body.requestId ?? `任务名 ${storage.pending!.name}`)}</p><p>结果未知时不会发起新操作。重试会发送原目标、原参数和原请求身份；保留内容仅存于当前浏览器标签页会话。</p><Button type="primary" data-action="retry-pending" disabled={writing} onClick={() => { void send(storage.pending!).catch(() => {}); }}>{writing ? '提交中…' : '重试原请求'}</Button></>}
      </section>}
      {rerunConflictDraft && !storage.pending && editor?.kind !== 'rerun' && <section className="pending-panel" id="rerun-conflict-draft" aria-label="保留的重跑冲突草稿">
        <h2>重跑请求被拒绝，输入已保留</h2><p>{rerunConflictDraft.application} / {rerunConflictDraft.name} · 来源 {rerunConflictDraft.runId}</p>
        <p>重读原目标与所选片后确认新请求。此草稿保留在当前页面，刷新页面前请先核对。</p>
        <Button data-action="reopen-rerun-draft" disabled={blocked} onClick={() => invoke(() => reopenRerunDraft(rerunConflictDraft))}>打开原重跑草稿并核对</Button>
      </section>}
      <section className="section" aria-labelledby="jobs-title">
        <div className="section-heading"><div><h2 id="jobs-title">任务列表</h2><p id="scope-label">{view.application ? `应用：${view.application} · 按任务名称分页` : '请选择应用范围'}</p></div>
          <div className="actions"><Button id="refresh-jobs" data-action="refresh-jobs" disabled={!view.application || view.loading.jobs} onClick={() => invoke(() => loadJobs())}>刷新</Button><Button id="create-job" data-action="create" type="primary" disabled={!view.application || blocked} onClick={() => openEditor('create')}>创建任务</Button></div></div>
        <div id="jobs-content">{feedback('jobs', () => loadJobs())}{view.jobs.length ? <Grid headers={['任务名称', '处理器', '计划', '分片', '状态', '版本']}>
          {view.jobs.map(item => <tr key={item.key.name} className={job?.key.name === item.key.name ? 'selected' : undefined}><td><Button type="link" className="link" data-action="select-job" data-name={item.key.name} onClick={() => invoke(() => selectJob(item.key.name))}>{item.key.name}</Button></td><td>{item.handlerKey}</td><td>{item.schedule ? <><span className="mono">{item.schedule.cron}</span><span className="cell-note">{item.schedule.zoneId}</span></> : '手动触发'}</td><td>{item.sharding?.count ?? '旧协议'}</td><td><Status value={item.state} /></td><td>{number(item.version)}</td></tr>)}
        </Grid> : <div className="empty">{view.loading.jobs ? '正在读取任务列表' : view.application ? '当前没有已加载的任务。可创建任务或刷新重试。' : '输入应用标识，加载已登记的任务。'}</div>}</div>
        {more('jobs', () => loadJobs(true), '加载更多任务')}
      </section>
      {view.application && <WorkerPanel key={view.application} application={view.application} />}
      {job && <section id="detail" className="section detail" aria-label="任务详情" ref={detail}>
        <div className="detail-header"><div><h2>{job.key.name} <Status value={job.state} /></h2><p>应用 {view.application} · 配置版本 {number(job.version)}</p></div><div className="actions">
          <Button data-action="refresh-job" onClick={() => invoke(() => selectJob(job.key.name, true))}>刷新详情</Button>
          <Button data-action="trigger" type="primary" disabled={blocked || job.state !== 'ENABLED'} onClick={() => openEditor('trigger')}>手动触发</Button>
          {job.state !== 'RETIRED' && <Button data-action="change-state" disabled={blocked} onClick={() => openEditor('state', job.state === 'ENABLED' ? 'PAUSED' : 'ENABLED')}>{job.state === 'ENABLED' ? '暂停任务' : '恢复任务'}</Button>}
        </div></div>
        {feedback('job', () => selectJob(job.key.name, true))}
        <Tabs className="detail-tabs" activeKey={view.tab} destroyOnHidden
          ref={tabs => { tabs?.nativeElement?.querySelector('[role="tablist"]')?.setAttribute('aria-label', '任务详情'); }}
          items={[
            { key: 'overview', label: <span data-tab="overview">任务配置</span>, children: <div className="detail-body"><JobConfigurationDetails job={job} /><div className="subsection actions"><Button data-action="edit" disabled={blocked} onClick={() => openEditor('edit')}>编辑配置</Button>{job.state !== 'RETIRED' ? <Button data-action="retire" danger disabled={blocked} onClick={() => openEditor('state', 'RETIRED')}>退役任务</Button> : <p className="muted">任务已退役，历史保留，不能恢复。</p>}</div></div> },
            { key: 'runs', label: <span data-tab="runs">运行记录</span>, children: <div className="detail-body">
            <div className="subheading"><h3>近期运行</h3><Button data-action="refresh-runs" onClick={() => invoke(() => loadRuns())}>刷新运行</Button></div>
            <form id="run-filter" className="run-filter" onSubmit={event => { event.preventDefault(); applyRunFilter(); }}>
              <div className="field"><label htmlFor="run-state">调度状态</label>
                <select id="run-state" value={runDraft.state} onChange={event => setRunDraft(previous => ({ ...previous, state: event.target.value }))}>
                  <option value="">全部状态</option><option value="FAILED">失败</option><option value="UNKNOWN">结果未知</option>
                  <option value="OPEN">处理中</option><option value="SUCCEEDED">成功</option><option value="CANCELLED">已取消</option><option value="ABANDONED">已放弃</option>
                </select>
              </div>
              <div className="field"><label htmlFor="run-accepted-from">受理起始（含）</label>
                <Input id="run-accepted-from" type="datetime-local" step={1} value={runDraft.fromLocal} onChange={event => setRunDraft(previous => ({ ...previous, fromLocal: event.target.value }))} />
              </div>
              <div className="field"><label htmlFor="run-accepted-until">受理截止（不含）</label>
                <Input id="run-accepted-until" type="datetime-local" step={1} value={runDraft.untilLocal} onChange={event => setRunDraft(previous => ({ ...previous, untilLocal: event.target.value }))} />
              </div>
              <div className="actions"><Button id="apply-run-filter" type="primary" htmlType="submit">应用筛选</Button><Button id="reset-run-filter" htmlType="button" onClick={() => applyRunFilter(true)}>清除筛选</Button></div>
            </form>
            {runFilterError && <Alert id="run-filter-error" className="inline-error" type="error" showIcon description={runFilterError} role="alert" />}
            <p className="help">时间输入使用本机时区 {localTimeZone}，查询受理时刻而非失败时刻。按受理时间倒序，同刻按运行标识倒序；结果未知不等于尚未核实。</p>
            <p id="applied-run-filter" className="help">已应用：{view.runFilter.state ? labels[view.runFilter.state]?.[0] ?? view.runFilter.state : '全部状态'}；受理时间 [{view.runFilter.acceptedFrom || '不限'}, {view.runFilter.acceptedUntil || '不限'})，时间点以 UTC 表示。各页读取不构成全局快照。</p>
            {feedback('runs', () => loadRuns(view.runRetryAppend))}{feedback('run', () => { if (view.requestedRunId) return selectRun(view.requestedRunId); })}
            {view.runs.length ? <Grid headers={['运行标识', '调度状态', '受理时间', '来源']}>{view.runs.map(item => <tr key={item.runId} className={run?.runId === item.runId ? 'selected' : undefined}><td><Button type="link" className="link mono" data-action="select-run" data-id={item.runId} onClick={() => invoke(() => selectRun(item.runId))}>{item.runId}</Button></td><td><Status value={item.state} />{item.cancelRequestedAt && <span className="cell-note">已请求取消，等待实际收尾</span>}</td><td>{date(item.acceptedAt)}</td><td>{item.trigger}</td></tr>)}</Grid> : <p className="muted">{view.loading.runs ? '正在读取符合条件的运行。' : view.errors.runs ? '运行查询失败，请重试；当前没有可显示的结果。' : '本次查询未返回符合条件的运行。'}</p>}
            {more('runs', () => loadRuns(true))}
            {run && <div className="subsection"><div className="subheading"><h3>本次运行 <span className="mono">{run.runId}</span></h3><div className="actions"><Button data-action="refresh-run" onClick={() => invoke(() => selectRun(run.runId))}>刷新本轮</Button>{run.state !== 'OPEN' && run.sharding && <Button data-action="rerun-run" danger disabled={blocked} onClick={() => openEditor('rerun')}>历史重跑</Button>}{run.state === 'OPEN' && <Button data-action="cancel-run" danger disabled={blocked} onClick={() => openEditor('cancel')}>请求取消本轮</Button>}</div></div>
              <p className="help">下方为独立打开的运行详情，列表筛选不会隐藏它；当前运行不一定属于上方筛选结果。</p>
              <DetailList entries={[
                ['当前结果', <Status value={run.state} />], ['冻结配置版本', number(run.definitionVersion)], ['受理时间', date(run.acceptedAt)], ['计划时间', date(run.scheduledAt)],
                ['来源运行', run.sourceRunId ? <Button type="link" className="link mono" data-action="select-source-run" onClick={() => invoke(() => selectRun(run.sourceRunId!))}>{run.sourceRunId}</Button> : '无历史重跑来源'],
                ['取消请求', date(run.cancelRequestedAt)], ['逻辑分片', run.sharding?.count ?? '旧协议'], ['本轮参数', <pre>{run.parameters}</pre>, true],
              ]} />
              {(run.sourceRunId || run.trigger === 'RERUN') ? <section id="rerun-audit" className="subsection" aria-labelledby="rerun-audit-title">
                <div className="subheading"><h3 id="rerun-audit-title">来源受理审计</h3><Button data-action="refresh-rerun-audit" disabled={view.loading.rerun} onClick={() => invoke(loadRerun)}>刷新来源审计</Button></div>
                {feedback('rerun', loadRerun)}
                {view.rerun ? <><DetailList entries={[
                  ['操作者声明', view.rerun.request.operatorId], ['重跑原因', view.rerun.request.reason], ['存储受理时间', date(view.rerun.recordedAt)],
                  ['请求标识', view.rerun.request.requestId], ['受理时核对的当前定义版本', number(view.rerun.request.expectedDefinitionVersion)],
                  ['所选来源片 / 工作版本', <pre>{JSON.stringify(view.rerun.request.sourceShardVersions, null, 2)}</pre>, true],
                ]} /><p className="help">这是首次受理记录，不替代上方运行当前状态。操作者是内网声明身份。</p>
                <details><summary>首次受理的运行快照</summary><pre>{JSON.stringify(view.rerun.run, null, 2)}</pre></details></>
                  : <p className="help">来源审计尚未读取成功。</p>}
              </section> : <p className="help">普通运行没有历史重跑受理审计。</p>}
              <div className="subsection"><div className="subheading"><h3>分片明细</h3><Button data-action="refresh-shards" onClick={() => invoke(() => loadShards())}>刷新分片</Button></div>{feedback('shards', () => loadShards())}
                {view.shards.length ? <Grid headers={['逻辑片', '分片标识', '状态', '未确认执行']}>{view.shards.map(item => <tr key={item.workItemId} className={shard?.workItemId === item.workItemId ? 'selected' : undefined}><td>{item.shard?.index ?? '旧协议'}</td><td><Button type="link" className="link mono" data-action="select-shard" data-id={item.workItemId} onClick={() => invoke(() => selectShard(item.workItemId))}>{item.workItemId}</Button></td><td><Status value={item.state} /></td><td>{item.unresolvedExecution ? '有待核实事实' : '无'}</td></tr>)}</Grid> : <p className="muted">当前没有已加载的分片。</p>}
                {more('shards', () => loadShards(true))}
                {feedback('shard', () => { if (view.requestedShardId) return selectShard(view.requestedShardId); })}
                {shard && <div className="subsection"><div className="subheading"><h3>执行尝试 · 片 {shard.shard?.index ?? '旧协议'}</h3><Button data-action="refresh-attempts" onClick={() => invoke(() => loadAttempts())}>刷新尝试</Button></div><p className="help">授权时间不等于业务开始时间；摘要不包含完整业务日志。</p>{feedback('attempts', () => loadAttempts())}
                  <section id="resolution-panel" className="resolution-panel" aria-labelledby="resolution-title">
                    <div className="subheading"><h3 id="resolution-title">核实与处置</h3><div className="actions">
                      <Button data-action="refresh-shard" onClick={() => invoke(() => selectShard(shard.workItemId))}>刷新分片与记录</Button>
                      {['UNKNOWN', 'BLOCKED'].includes(shard.state) && <Button data-action="resolve-shard" danger disabled={blocked || view.loading.shard} onClick={() => openEditor('resolve')}>核实业务结果{shard.state === 'BLOCKED' ? ' / 处置' : ' / 更正'}</Button>}
                      {shard.unresolvedExecution && shard.state !== 'CLAIMED' && <Button data-action="confirm-execution-safe" danger disabled={blocked || view.loading.shard} onClick={() => openEditor('resolve', undefined, 'CONFIRM_EXECUTION_SAFE')}>解除旧执行风险</Button>}
                    </div></div>
                    <DetailList entries={[
                      ['调度状态', <Status value={shard.state} />], ['工作版本', number(shard.version)], ['旧执行风险', shard.unresolvedExecution ? '仍需核实' : '无未核实风险'],
                    ]} />
                    <p className="help">业务确认与旧执行风险分别记录。UNKNOWN 保留本轮结束调度时的未知事实；后验确认不改写运行和执行尝试，也不自动重跑。</p>
                    <div className="subheading"><h3>核实历史</h3><Button data-action="refresh-resolutions" disabled={view.loading.resolutions} onClick={() => invoke(() => loadResolutions())}>刷新核实历史</Button></div>
                    {feedback('resolutions', () => loadResolutions())}
                    {view.resolutions !== null && <p id="resolution-summary" className="help">已加载记录中的最后业务确认：{lastBusinessConfirmation ? resolutionLabels[lastBusinessConfirmation.request.action] : '未发现业务确认'}。{view.more.resolutions ? '仍有后续记录，不能据此判断最新结论，请继续加载。' : '已到本次分页末尾；各页读取不构成全局快照。'}风险解除记录不会覆盖业务确认。</p>}
                    {view.resolutions?.length ? <Grid headers={['版本 / 时间', '处置动作', '操作者声明', '原因 / 依据', '当时调度状态 / 风险']}>
                      {view.resolutions.map(item => <tr key={item.result.version} data-resolution-version={item.result.version}>
                        <td>{number(item.result.version)}<span className="cell-note">{date(item.resolvedAt)}</span></td>
                        <td>{resolutionLabels[item.request.action] ?? item.request.action}<span className="cell-note mono">{item.request.requestId}</span></td>
                        <td>{item.request.operatorId}</td><td>{item.request.reason}<span className="cell-note resolution-evidence">{item.request.evidence}</span></td>
                        <td><Status value={item.result.state} /><span className="cell-note">{item.result.unresolvedExecution ? '旧执行风险仍待核实' : '无未核实风险'}</span></td>
                      </tr>)}
                    </Grid> : <p className="help">{view.resolutions === null ? '核实记录尚未读取成功。' : '本次查询没有已加载的核实记录。'}</p>}
                    {more('resolutions', () => loadResolutions(true), '加载更多核实记录')}
                  </section>
                  {view.attempts.length ? <Grid headers={['代次 / 执行标识', '状态', 'Worker', '授权 / 结束时间', '结果摘要', '业务日志']}>{view.attempts.map(item => <tr key={item.attemptId}><td>{item.attemptNumber}<span className="cell-note mono">{item.attemptId}</span></td><td><Status value={item.state} /></td><td className="mono">{item.workerId}</td><td>{date(item.claimedAt)}<span className="cell-note">{date(item.finishedAt)}</span></td><td>{text(item.detail)}</td><td><AttemptLogs application={view.application} jobName={job.key.name} runId={run.runId} workItemId={shard.workItemId} attemptId={item.attemptId} /></td></tr>)}</Grid> : <p className="muted">当前没有已加载的执行尝试。</p>}{more('attempts', () => loadAttempts(true))}
                </div>}
              </div>
              <details className="subsection"><summary>本轮取消记录</summary><div className="actions"><Button data-action="load-cancellations" disabled={view.loading.cancellations} onClick={() => invoke(loadCancellations)}>读取取消记录</Button></div>{feedback('cancellations', loadCancellations)}<div id="cancellation-history">{view.cancellations && (view.cancellations.length ? <><pre>{JSON.stringify(view.cancellations, null, 2)}</pre><p className="help">最多显示100条，完整历史请使用管理接口分页查询。</p></> : <p className="help">没有取消记录。</p>)}</div></details>
            </div>}
          </div> },
            { key: 'audit', label: <span data-tab="audit">变更记录</span>, children: <div className="detail-body">
            <div className="subheading"><h3>操作记录</h3><div className="actions">{[['configuration-changes', '配置变更'], ['state-changes', '状态变更']].map(([kind, label]) => <Button key={kind} data-action="audit-kind" data-kind={kind} disabled={view.auditType === kind} onClick={() => { invalidate(); update({ auditType: kind as View['auditType'], audit: [], more: { ...current.current.more, audit: false } }); invoke(() => loadAudit()); }}>{label}</Button>)}<Button data-action="refresh-audit" onClick={() => invoke(() => loadAudit())}>刷新记录</Button></div></div>
            {feedback('audit', () => loadAudit())}{view.audit.length ? <Grid headers={['版本 / 序号', '操作者声明', '原因', '变更结果']}>{view.audit.map(item => <tr key={item.sequence ?? item.after.version}><td>{text(item.sequence ?? item.after.version)}</td><td>{item.request.operatorId}</td><td>{item.request.reason}</td><td>{item.before.state} → {item.after.state}<span className="cell-note">配置版本 {number(item.after.version)}</span></td></tr>)}</Grid> : <p className="muted">当前没有已加载的操作记录。</p>}{more('audit', () => loadAudit(true))}
          </div> },
          ]}
          onChange={key => {
            invalidate(); update({ tab: key as Tab });
            if (key === 'runs') invoke(() => loadRuns());
            if (key === 'audit') invoke(() => loadAudit());
          }} />
      </section>}
      <footer className="page-footer">任务与运行状态来自调度服务。结果摘要不等于完整业务日志。</footer>
    </main>
    {editor?.kind === 'rerun' ? <RerunEditor key={`${editor.application}/${editor.job!.key.name}/${editor.run!.runId}`} target={editor} pending={storage.pending} writing={writing} onSubmit={send} onClose={closeEditor} /> : editor && <JobEditor target={editor} pending={storage.pending} writing={writing} onSubmit={send} onClose={closeEditor} />}
  </>;
}
