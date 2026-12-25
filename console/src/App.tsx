import { useCallback, useEffect, useState } from 'react';
import type { FormEvent } from 'react';
import { Alert, Button, Input, Modal, Select } from 'antd';
import {
  errorMessage,
  fetchSession,
  getOperatorSignature,
  loginConsole,
  logoutConsole,
  namespaceAppsPath,
  onUnauthorized,
  scopePath,
  setOperatorSignature,
} from './api';
import Listing, { Status, Time, useDebouncedValue, useQuery } from './Listing';
import AppPanel from './AppPanel';
import WorkerPanel from './WorkerPanel';
import JobEditor from './JobEditor';
import CommandEditor from './CommandEditor';
import RunPanel, { triggerTypes } from './RunPanel';
import type {
  AppOverview,
  Command,
  OperationAudit,
  RunStatus,
  Schedule,
  SessionState,
  WindJobRunView,
  WindJobView,
} from './types';

const panels = {
  apps: {
    title: '应用管理',
    description: '统筹当前命名空间下的应用元数据、负责人、在线节点健康度与失败运行巡检。',
    icon: 'M4 4h6v6H4zM14 4h6v6h-6zM4 14h6v6H4zM17 14v6M14 17h6',
  },
  jobs: {
    title: '任务管理',
    description: '管理任务触发计划、分片拓扑与失败容错策略。',
    icon: 'M4 5h7v6H4zM13 5h7v6h-7zM4 13h7v6H4zM13 13h7v6h-7z',
  },
  runs: {
    title: '运行历史',
    description: '检索历史运行批次，下钻查看分片、尝试代次与执行日志。',
    icon: 'M12 4a8 8 0 1 1-6.9 4M4 4v4h4M12 8v4.5l3 1.8',
  },
  workers: {
    title: '在线 Worker',
    description: '观察当前命名空间与应用下的在线节点、并发容量及注册处理器。',
    icon: 'M3 5h18v5H3zM3 14h18v5H3zM7 7.5h1.5M7 16.5h1.5',
  },
  audits: {
    title: '操作审计',
    description: '追溯人工新建、改配、启停、触发、取消与重跑实名审计记录。',
    icon: 'M8 4H5v16h14V4h-3M8 2.5h8v3H8zM8.5 11h7M8.5 15h4.5',
  },
};

type WorkspacePanel = Exclude<keyof typeof panels, 'apps'>;

type Panel = keyof typeof panels;

const modeNames = { STANDALONE: '单机', SHARDING: '静态分片', BROADCAST: '广播' };
const scheduleNames: Record<Schedule, string> = {
  CRON: 'Cron',
  FIXED_DELAY: '完成后延迟',
  FIXED_RATE: '固定频率',
  MANUAL: '仅手动',
};

const actionNames: Record<string, string> = {
  SAVE_APP: '保存应用',
  DELETE_APP: '删除应用',
  SAVE: '保存任务',
  ENABLE: '启用任务',
  DISABLE: '停用任务',
  DELETE: '删除任务',
  TRIGGER: '手动触发',
  CANCEL: '取消运行',
  RERUN: '故障重跑',
};

const jobEnabledOptions = [
  { value: '', label: '全部启用状态' },
  { value: 'true', label: '已启用' },
  { value: 'false', label: '已停用' },
];

const jobTriggerOptions = [
  { value: '', label: '全部触发方式' },
  { value: 'CRON', label: 'Cron 表达式' },
  { value: 'FIXED_RATE', label: '固定频率' },
  { value: 'FIXED_DELAY', label: '完成后延迟' },
  { value: 'MANUAL', label: '仅手动触发' },
];

const runStatusOptions: { value: '' | RunStatus; label: string }[] = [
  { value: '', label: '全部运行状态' },
  { value: 'RUNNING', label: '运行中' },
  { value: 'FAILED', label: '失败' },
  { value: 'SUCCEEDED', label: '成功' },
  { value: 'CANCELLED', label: '已取消' },
];

function LoginForm({
  consoleUsersConfigured,
  defaultUsername,
  onAuthenticated,
}: {
  consoleUsersConfigured: boolean;
  defaultUsername: string;
  onAuthenticated: () => void;
}) {
  const [username, setUsername] = useState(defaultUsername);
  const [password, setPassword] = useState('');
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');

  async function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (submitting) return;
    setError('');
    setSubmitting(true);
    try {
      await loginConsole(username, password);
      setPassword('');
      onAuthenticated();
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <form onSubmit={handleSubmit} autoComplete="off">
      <fieldset disabled={submitting} className="stack">
        <label>
          {consoleUsersConfigured ? '登录账号' : '操作人署名（用于审计留痕）'}
          <Input
            name="username"
            required
            maxLength={128}
            value={username}
            onChange={e => setUsername(e.target.value)}
            placeholder={consoleUsersConfigured ? '请输入控制台账号' : '例如 wuxp / oncall'}
          />
        </label>
        <label>
          {consoleUsersConfigured ? '登录口令' : '服务访问令牌'}
          <Input.Password
            name="password"
            required
            value={password}
            onChange={e => setPassword(e.target.value)}
            placeholder={consoleUsersConfigured ? '请输入控制台口令' : '输入 WIND_JOB_AUTH_TOKEN（无需 Bearer）'}
          />
          <small>
            认证通过后签发 8 小时短期会话票据（仅存于当前浏览器标签页，关闭后自动清除）。
          </small>
        </label>
      </fieldset>
      {error && <Alert type="error" showIcon title={error} />}
      <div className="dialog-actions" style={{ borderTop: 0, paddingTop: 6 }}>
        <Button type="primary" htmlType="submit" loading={submitting} block>
          进入璇玑观星台
        </Button>
      </div>
    </form>
  );
}

function LoginGate({
  session,
  onAuthenticated,
}: {
  session: SessionState;
  onAuthenticated: () => void;
}) {
  const initialUser = getOperatorSignature() === 'console' ? '' : getOperatorSignature();
  return (
    <div className="login-backdrop">
      <svg className="login-orbit-svg" viewBox="0 0 600 600" fill="none" aria-hidden="true">
        <circle cx="300" cy="300" r="240" stroke="#1E7296" strokeOpacity="0.28" strokeWidth="1.2" strokeDasharray="12 8" />
        <circle cx="300" cy="300" r="175" stroke="#D49B38" strokeOpacity="0.2" strokeWidth="1" />
        <ellipse cx="300" cy="300" rx="240" ry="92" stroke="#D49B38" strokeOpacity="0.18" strokeWidth="1.1" transform="rotate(-24 300 300)" />
      </svg>
      <section className="login-card" aria-label="璇玑控制台登录">
        <div className="login-brand">
          <img src="/favicon.svg" alt="" width={46} height={46} />
          <div>
            <h1>璇玑 · 观星台</h1>
            <p>Wind Job 分布式任务调度控制台</p>
          </div>
        </div>
        <LoginForm
          consoleUsersConfigured={session.consoleUsersConfigured}
          defaultUsername={initialUser}
          onAuthenticated={onAuthenticated}
        />
      </section>
    </div>
  );
}

interface WorkspaceProps {
  namespace: string;
  appCode: string;
  panel: WorkspacePanel;
  exactJobCode: string;
  runStatusFilter: '' | RunStatus;
  traceUrlTemplate: string | null;
  onSelectPanel: (panel: WorkspacePanel, status?: '' | RunStatus) => void;
  onViewJobHistory: (jobCode: string) => void;
  onChangeRunStatus: (status: '' | RunStatus) => void;
  onReloadScope: () => void;
}

function Workspace({
  namespace,
  appCode,
  panel,
  exactJobCode,
  runStatusFilter,
  traceUrlTemplate,
  onSelectPanel,
  onViewJobHistory,
  onChangeRunStatus,
  onReloadScope,
}: WorkspaceProps) {
  const [command, setCommand] = useState<Command>();
  const [runId, setRunId] = useState<string>();
  const [jobKeyword, setJobKeyword] = useState('');
  const [jobEnabled, setJobEnabled] = useState('');
  const [jobTriggerType, setJobTriggerType] = useState('');
  const [runKeyword, setRunKeyword] = useState('');
  const [notice, setNotice] = useState('');
  const [revision, setRevision] = useState(0);

  const debouncedJobKeyword = useDebouncedValue(jobKeyword.trim());
  const debouncedRunKeyword = useDebouncedValue(runKeyword.trim());

  const base = scopePath(namespace, appCode);
  const overview = useQuery<AppOverview>(base + '/overview', revision);
  const editingJob = command?.kind === 'edit' ? command.job : undefined;

  const jobParams = new URLSearchParams();
  if (debouncedJobKeyword) jobParams.set('keyword', debouncedJobKeyword);
  if (jobEnabled) jobParams.set('enabled', jobEnabled);
  if (jobTriggerType) jobParams.set('triggerType', jobTriggerType);
  const jobsPath = base + '/jobs' + (jobParams.size ? '?' + jobParams : '');
  const hasJobFilters = Boolean(debouncedJobKeyword || jobEnabled || jobTriggerType);

  const runParams = new URLSearchParams();
  if (exactJobCode) runParams.set('jobCode', exactJobCode);
  if (debouncedRunKeyword) runParams.set('keyword', debouncedRunKeyword);
  if (runStatusFilter) runParams.set('status', runStatusFilter);
  const runsPath = base + '/runs' + (runParams.size ? '?' + runParams : '');
  const hasRunFilters = Boolean(exactJobCode || debouncedRunKeyword || runStatusFilter);

  const editor = {
    namespace,
    appCode,
    onClose() {
      if (command?.kind === 'edit') setRevision(n => n + 1);
      setCommand(undefined);
    },
    onSuccess(message: string, accepted?: string) {
      setCommand(undefined);
      setNotice(message);
      setRevision(n => n + 1);
      setRunId(accepted);
      if (command?.kind === 'create' || command?.kind === 'delete') {
        onReloadScope();
      }
    },
  };

  const stats = overview.data;

  return (
    <>
      <section className="overview-grid" aria-label="当前空间四象运行态势">
        <button type="button" className="overview-card" onClick={() => onSelectPanel('jobs')}>
          <span className="overview-label">任务定义总数</span>
          <div className="overview-value-row">
            <span className="overview-value">{stats ? stats.totalJobs : '—'}</span>
            <span className="overview-meta">已启用 {stats ? stats.enabledJobs : '—'}</span>
          </div>
        </button>
        <button type="button" className="overview-card tone-gold" onClick={() => onSelectPanel('runs', 'RUNNING')}>
          <span className="overview-label">当前运行中</span>
          <div className="overview-value-row">
            <span className="overview-value">{stats ? stats.runningRuns : '—'}</span>
            <span className="overview-meta">在途批次</span>
          </div>
        </button>
        <button
          type="button"
          className={'overview-card tone-cinnabar' + (stats && stats.failedRuns > 0 ? ' has-alert' : '')}
          onClick={() => onSelectPanel('runs', 'FAILED')}
        >
          <span className="overview-label">失败运行</span>
          <div className="overview-value-row">
            <span className="overview-value">{stats ? stats.failedRuns : '—'}</span>
            <span className="overview-meta">{stats && stats.failedRuns > 0 ? '点击排查 →' : '留存期内无异常'}</span>
          </div>
        </button>
        <button type="button" className="overview-card tone-jade" onClick={() => onSelectPanel('workers')}>
          <span className="overview-label">在线 Worker 节点</span>
          <div className="overview-value-row">
            <span className="overview-value">{stats ? stats.onlineWorkers : '—'}</span>
            <span className="overview-meta">总并发容量 {stats ? stats.totalCapacity : '—'}</span>
          </div>
        </button>
      </section>

      {notice && <Alert type="success" title={notice} closable={{ onClose: () => setNotice('') }} showIcon />}

      {panel === 'jobs' && (
        <Listing<WindJobView>
          refreshKey={revision}
          path={jobsPath}
          title="任务列表"
          subtitle={
            <span className="scope-tag">
              {namespace} / {appCode}
            </span>
          }
          actions={
            <>
              <Input
                allowClear
                aria-label="搜索任务名称或标识"
                placeholder="搜索任务名称或标识…"
                value={jobKeyword}
                onChange={e => setJobKeyword(e.target.value)}
                style={{ width: 220 }}
              />
              <Select
                aria-label="按启用状态筛选"
                value={jobEnabled}
                options={jobEnabledOptions}
                onChange={value => setJobEnabled(value)}
                style={{ minWidth: 128 }}
              />
              <Select
                aria-label="按触发方式筛选"
                value={jobTriggerType}
                options={jobTriggerOptions}
                onChange={value => setJobTriggerType(value)}
                style={{ minWidth: 136 }}
              />
              <Button type="primary" onClick={() => setCommand({ kind: 'create' })}>
                ＋ 新建任务
              </Button>
            </>
          }
          empty={
            hasJobFilters
              ? '未找到匹配当前搜索或筛选条件的任务。'
              : '当前命名空间与应用下暂无任务，可点击「新建任务」或启动业务 Worker 自动同步。'
          }
          emptyAction={
            hasJobFilters ? (
              <Button
                onClick={() => {
                  setJobKeyword('');
                  setJobEnabled('');
                  setJobTriggerType('');
                }}
              >
                清空搜索与筛选条件
              </Button>
            ) : undefined
          }
          columns={['任务名称 / 标识', '处理器', '触发计划', '分发模式', '状态', '下次触发时间', '操作']}
          row={job => {
            const def = job.definition;
            const dispatch = def.dispatch;
            return (
              <tr key={def.jobCode}>
                <td>
                  <div className="cell-primary">{def.name}</div>
                  <div className="cell-meta">
                    <code className="code-id" title={def.jobCode}>
                      {def.jobCode}
                    </code>
                    <span className="tabular">v{job.version}</span>
                  </div>
                </td>
                <td>
                  <code className="code-id" title={def.handlerName}>
                    {def.handlerName}
                  </code>
                </td>
                <td>
                  <div>{scheduleNames[def.trigger.type] ?? def.trigger.type}</div>
                  {def.trigger.expression && (
                    <small>
                      <code className="cron-expr">{def.trigger.expression}</code>
                    </small>
                  )}
                </td>
                <td className="tabular">
                  {modeNames[dispatch.mode]}
                  {dispatch.mode === 'SHARDING' && ' × ' + dispatch.shardCount}
                </td>
                <td>
                  <Status value={def.enabled ? 'ENABLED' : 'DISABLED'} />
                </td>
                <td>
                  <Time value={job.nextTriggerAt} />
                  {job.bufferedTriggerAt && (
                    <small>
                      已缓冲 <Time value={job.bufferedTriggerAt} />
                    </small>
                  )}
                </td>
                <td>
                  <div className="row-actions">
                    <Button type="link" onClick={() => setCommand({ kind: 'trigger', job })}>
                      立即触发
                    </Button>
                    <Button type="link" onClick={() => onViewJobHistory(def.jobCode)}>
                      运行历史
                    </Button>
                    <Button type="link" onClick={() => setCommand({ kind: 'edit', job })}>
                      编辑
                    </Button>
                    <Button
                      type="link"
                      onClick={() => setCommand({ kind: def.enabled ? 'disable' : 'enable', job })}
                    >
                      {def.enabled ? '停用' : '启用'}
                    </Button>
                    <Button type="link" danger onClick={() => setCommand({ kind: 'delete', job })}>
                      删除
                    </Button>
                  </div>
                </td>
              </tr>
            );
          }}
        />
      )}

      {panel === 'runs' && (
        <Listing<WindJobRunView>
          refreshKey={revision}
          path={runsPath}
          title="运行记录"
          subtitle={
            <>
              <span className="scope-tag">
                {namespace} / {appCode}
              </span>
              {exactJobCode && (
                <span className="scope-tag">
                  限定任务：<code>{exactJobCode}</code>
                </span>
              )}
            </>
          }
          empty={hasRunFilters ? '未找到匹配当前筛选条件的运行记录。' : '当前应用尚无任何运行历史。'}
          emptyAction={
            hasRunFilters ? (
              <Button
                onClick={() => {
                  setRunKeyword('');
                  onChangeRunStatus('');
                  onViewJobHistory('');
                }}
              >
                清空搜索与筛选条件
              </Button>
            ) : undefined
          }
          actions={
            <>
              <Input
                allowClear
                aria-label="按任务名称或标识搜索运行历史"
                placeholder="搜索任务名称或标识…"
                value={runKeyword}
                onChange={e => setRunKeyword(e.target.value)}
                style={{ width: 220 }}
              />
              <Select
                aria-label="按运行状态筛选"
                value={runStatusFilter}
                options={runStatusOptions}
                onChange={value => onChangeRunStatus(value)}
                style={{ minWidth: 132 }}
              />
              {exactJobCode && <Button onClick={() => onViewJobHistory('')}>查看全部任务</Button>}
            </>
          }
          columns={['任务名称 / 标识', '运行号 / 来源', '状态', '计划时间窗', '创建 / 完成时间', '操作']}
          row={run => (
            <tr key={run.runId}>
              <td>
                <div className="cell-primary">{run.jobName || run.jobCode}</div>
                <div className="cell-meta">
                  <code className="code-id" title={run.jobCode}>
                    {run.jobCode}
                  </code>
                </div>
              </td>
              <td>
                <div>{triggerTypes[run.triggerType]}</div>
                <small>
                  <code title={run.runId}>{run.runId}</code>
                </small>
              </td>
              <td>
                <Status value={run.status} />
                {run.cancelRequested && <small>已请求取消</small>}
              </td>
              <td>
                <Time value={run.scheduledAt} />
              </td>
              <td>
                <Time value={run.createdAt} />
                <small>
                  <Time value={run.completedAt} />
                </small>
              </td>
              <td>
                <div className="row-actions">
                  <Button type="link" onClick={() => setRunId(run.runId)}>
                    分片明细
                  </Button>
                  {run.status === 'RUNNING' ? (
                    <Button
                      danger
                      type="link"
                      disabled={run.cancelRequested}
                      onClick={() => setCommand({ kind: 'cancel', run })}
                    >
                      取消运行
                    </Button>
                  ) : (
                    <Button type="link" onClick={() => setCommand({ kind: 'rerun', run })}>
                      重跑
                    </Button>
                  )}
                </div>
              </td>
            </tr>
          )}
        />
      )}

      {panel === 'workers' && <WorkerPanel path={base + '/workers'} />}

      {panel === 'audits' && (
        <Listing<OperationAudit>
          refreshKey={revision}
          path={base + '/audits'}
          title="操作审计记录"
          subtitle={
            <span className="scope-tag">
              {namespace} / {appCode}
            </span>
          }
          empty="当前命名空间与应用下暂无人工操作审计记录。"
          columns={['操作时间', '动作', '操作人', '任务标识', '关联运行号', '备注 / 原因']}
          row={(audit, index) => (
            <tr key={index}>
              <td>
                <Time value={audit.createdAt} />
              </td>
              <td>{actionNames[audit.action] ?? audit.action}</td>
              <td>
                <strong>{audit.operator}</strong>
              </td>
              <td>
                {audit.jobCode && audit.jobCode !== '-' ? (
                  <code className="code-id" title={audit.jobCode}>
                    {audit.jobCode}
                  </code>
                ) : (
                  <span className="muted">—</span>
                )}
              </td>
              <td>
                {audit.runId ? (
                  <button type="button" className="run-link" onClick={() => setRunId(audit.runId!)}>
                    {audit.runId}
                  </button>
                ) : (
                  <span className="muted">—</span>
                )}
              </td>
              <td>{audit.reason || '—'}</td>
            </tr>
          )}
        />
      )}

      {command &&
        (command.kind === 'create' || command.kind === 'edit' ? (
          <JobEditor {...editor} job={editingJob} />
        ) : (
          <CommandEditor {...editor} command={command} />
        ))}

      {runId && (
        <RunPanel
          namespace={namespace}
          appCode={appCode}
          runId={runId}
          traceUrlTemplate={traceUrlTemplate}
          onClose={() => {
            setRunId(undefined);
            setRevision(n => n + 1);
          }}
        />
      )}
    </>
  );
}

function ConsoleShell({
  session,
  onLogout,
  onOperatorUpdated,
}: {
  session: SessionState;
  onLogout: () => void;
  onOperatorUpdated: (nextOperator: string) => void;
}) {
  const namespacesQuery = useQuery<string[]>('/namespaces');
  const [selectedNs, setSelectedNs] = useState('default');
  const appsQuery = useQuery<string[]>(namespaceAppsPath(selectedNs));
  const [selectedApp, setSelectedApp] = useState('');
  const [panel, setPanel] = useState<Panel>('apps');
  const [exactJobCode, setExactJobCode] = useState('');
  const [runStatusFilter, setRunStatusFilter] = useState<'' | RunStatus>('');
  const [operatorModalOpen, setOperatorModalOpen] = useState(false);
  const [modalError, setModalError] = useState('');

  const availableNamespaces = Array.from(new Set(['default', ...(namespacesQuery.data ?? []), selectedNs]));
  const availableApps = (appsQuery.data ?? []).filter(code => code !== '.' && code !== '..');
  const effectiveApp =
    selectedApp && availableApps.includes(selectedApp)
      ? selectedApp
      : availableApps[0] ?? '';
  const appOptions = availableApps;

  function handleNamespaceChange(nextNs: string) {
    setSelectedNs(nextNs);
    setExactJobCode('');
  }

  function handleAppChange(nextApp: string) {
    setSelectedApp(nextApp);
    setExactJobCode('');
    if (panel === 'apps') {
      setPanel('jobs');
    }
  }

  function submitOperatorSignature(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    try {
      const form = new FormData(event.currentTarget);
      const next = String(form.get('operator') ?? '');
      setOperatorSignature(next);
      onOperatorUpdated(getOperatorSignature());
      setModalError('');
      setOperatorModalOpen(false);
    } catch (cause) {
      setModalError(errorMessage(cause));
    }
  }

  const displayOperator = session.authRequired
    ? session.operator || getOperatorSignature()
    : getOperatorSignature();

  return (
    <>
      <aside className="xj-sidebar">
        <div className="brand">
          <img src="/favicon.svg" alt="" width={38} height={38} />
          <div>
            <div className="brand-title">璇玑</div>
            <div className="brand-sub">WIND JOB</div>
          </div>
        </div>
        <nav className="xj-nav" aria-label="调度管理主导航">
          {(Object.keys(panels) as Panel[]).map(key => (
            <button
              key={key}
              type="button"
              aria-current={panel === key ? 'page' : undefined}
              onClick={() => {
                setPanel(key);
                setExactJobCode('');
                if (key !== 'runs') setRunStatusFilter('');
              }}
            >
              <svg
                viewBox="0 0 24 24"
                fill="none"
                stroke="currentColor"
                strokeWidth="1.75"
                strokeLinejoin="round"
                strokeLinecap="round"
                aria-hidden="true"
              >
                <path d={panels[key].icon} />
              </svg>
              {panels[key].title}
            </button>
          ))}
        </nav>
        <svg className="xj-armillary-watermark" viewBox="0 0 200 200" fill="none" aria-hidden="true">
          <circle cx="80" cy="120" r="92" stroke="#D49B38" strokeOpacity="0.14" strokeWidth="1.2" />
          <circle cx="80" cy="120" r="64" stroke="#1E7296" strokeOpacity="0.22" strokeWidth="1.1" strokeDasharray="8 6" />
          <ellipse cx="80" cy="120" rx="92" ry="36" stroke="#D49B38" strokeOpacity="0.12" strokeWidth="1" transform="rotate(-28 80 120)" />
        </svg>
        <footer>
          权威显示时区
          <small>{Intl.DateTimeFormat().resolvedOptions().timeZone}</small>
        </footer>
      </aside>

      <main className="xj-main">
        <header className="xj-topbar">
          <div className="xj-topbar-heading">
            <h1>{panels[panel].title}</h1>
            <p>{panels[panel].description}</p>
          </div>
          <div className="xj-scope-controls">
            <div className="xj-scope-field">
              <span className="field-label">命名空间</span>
              <Select
                aria-label="选择命名空间"
                value={selectedNs}
                options={availableNamespaces.map(ns => ({ value: ns, label: ns }))}
                onChange={handleNamespaceChange}
                style={{ minWidth: 112 }}
              />
            </div>
            <div className="xj-scope-field">
              <span className="field-label">应用</span>
              <Select
                aria-label="选择应用"
                value={effectiveApp || undefined}
                placeholder={appOptions.length ? '选择应用' : '暂无应用'}
                disabled={appOptions.length === 0}
                options={appOptions.map(app => ({ value: app, label: app }))}
                onChange={handleAppChange}
                style={{ minWidth: 146 }}
              />
            </div>
            <Button
              onClick={() => {
                namespacesQuery.refresh();
                appsQuery.refresh();
              }}
              loading={namespacesQuery.loading || appsQuery.loading}
              aria-label="刷新命名空间与应用列表"
              title="刷新命名空间与应用列表"
            >
              ↻
            </Button>
            {session.authRequired ? (
              <div className="actions">
                <span className="xj-operator-pill" title="当前已认证操作人">
                  <span className="xj-operator-dot" aria-hidden="true" />
                  {displayOperator}
                </span>
                <Button onClick={onLogout}>退出</Button>
              </div>
            ) : (
              <button
                type="button"
                className="xj-operator-pill"
                onClick={() => {
                  setModalError('');
                  setOperatorModalOpen(true);
                }}
                title="设置操作审计署名"
              >
                <span className="xj-operator-dot" aria-hidden="true" />
                审计署名 · <strong>{displayOperator}</strong>
              </button>
            )}
          </div>
        </header>

        {(namespacesQuery.error || appsQuery.error) && (
          <Alert type="error" showIcon title={namespacesQuery.error || appsQuery.error} />
        )}

        {panel === 'apps' ? (
          <AppPanel
            key={selectedNs}
            namespace={selectedNs}
            activeAppCode={effectiveApp}
            onEnterApp={(targetNs, targetApp, targetPanel = 'jobs', status = '') => {
              setSelectedNs(targetNs);
              setSelectedApp(targetApp);
              setExactJobCode('');
              setRunStatusFilter(status);
              setPanel(targetPanel);
            }}
            onScopeChanged={(nextNs, nextApp) => {
              if (nextNs) setSelectedNs(nextNs);
              if (nextApp) setSelectedApp(nextApp);
              namespacesQuery.refresh();
              appsQuery.refresh();
            }}
          />
        ) : effectiveApp ? (
          <Workspace
            key={selectedNs + '::' + effectiveApp}
            namespace={selectedNs}
            appCode={effectiveApp}
            panel={panel}
            exactJobCode={exactJobCode}
            runStatusFilter={runStatusFilter}
            traceUrlTemplate={session.traceUrlTemplate}
            onSelectPanel={(nextPanel, status) => {
              setPanel(nextPanel);
              if (status !== undefined) setRunStatusFilter(status);
            }}
            onViewJobHistory={code => {
              setExactJobCode(code);
              setPanel('runs');
            }}
            onChangeRunStatus={setRunStatusFilter}
            onReloadScope={() => {
              namespacesQuery.refresh();
              appsQuery.refresh();
            }}
          />
        ) : (
          !appsQuery.loading &&
          !appsQuery.error && (
            <div className="welcome">
              <img src="/favicon.svg" width={54} height={54} alt="" />
              <h2>命名空间「{selectedNs}」下尚无应用记录</h2>
              <p>可启动对应环境的业务 Worker 自动发现，或前往「应用管理」预登记首个应用。</p>
              <div className="empty-actions">
                <Button type="primary" onClick={() => setPanel('apps')}>
                  前往应用管理新建应用
                </Button>
              </div>
            </div>
          )
        )}
      </main>

      {operatorModalOpen && (
        <Modal open title="设置操作审计署名" footer={null} onCancel={() => setOperatorModalOpen(false)}>
          <form onSubmit={submitOperatorSignature}>
            <fieldset className="stack">
              <label>
                操作人署名
                <Input name="operator" required maxLength={128} defaultValue={displayOperator} placeholder="例如 wuxp" />
                <small>当前处于内网免密模式；设置署名后，您执行的新建、改配、触发、取消与重跑操作将以该实名记入操作审计。</small>
              </label>
            </fieldset>
            {modalError && <Alert type="error" showIcon title={modalError} />}
            <div className="dialog-actions">
              <Button onClick={() => setOperatorModalOpen(false)}>取消</Button>
              <Button type="primary" htmlType="submit">
                保存署名
              </Button>
            </div>
          </form>
        </Modal>
      )}
    </>
  );
}

export default function App() {
  const [session, setSession] = useState<SessionState | null>(null);
  const [probeError, setProbeError] = useState('');
  const [reauthOpen, setReauthOpen] = useState(false);

  const loadSession = useCallback(() => {
    setProbeError('');
    fetchSession()
      .then(state => {
        if (!state.authRequired && state.operator && getOperatorSignature() === 'console') {
          try {
            setOperatorSignature(state.operator);
          } catch {
            // 保持默认署名
          }
        }
        setSession(state);
        setReauthOpen(false);
      })
      .catch(cause => {
        setProbeError(errorMessage(cause));
      });
  }, []);

  useEffect(() => {
    loadSession();
  }, [loadSession]);

  useEffect(() => {
    onUnauthorized(() => {
      if (session?.authenticated) {
        setReauthOpen(true);
      } else {
        loadSession();
      }
    });
    return () => onUnauthorized(null);
  }, [session, loadSession]);

  if (probeError && !session) {
    return (
      <div className="login-backdrop">
        <section className="login-card">
          <div className="login-brand">
            <img src="/favicon.svg" alt="" width={44} height={44} />
            <div>
              <h1>璇玑 · 观星台</h1>
              <p>连接调度服务失败</p>
            </div>
          </div>
          <Alert type="error" showIcon title={probeError} />
          <div className="dialog-actions" style={{ borderTop: 0 }}>
            <Button type="primary" onClick={loadSession} block>
              重新连接
            </Button>
          </div>
        </section>
      </div>
    );
  }

  if (!session) {
    return (
      <div className="login-backdrop">
        <div style={{ color: '#DCE7F7', fontSize: 14 }} role="status">
          正在连接璇玑调度中心…
        </div>
      </div>
    );
  }

  if (session.authRequired && !session.authenticated) {
    return <LoginGate session={session} onAuthenticated={loadSession} />;
  }

  return (
    <>
      <ConsoleShell
        session={session}
        onLogout={() => {
          logoutConsole();
          loadSession();
        }}
        onOperatorUpdated={next => setSession(prev => (prev ? { ...prev, operator: next } : prev))}
      />
      {reauthOpen && (
        <Modal
          open
          title="会话已过期，请重新认证"
          footer={null}
          mask={{ closable: false }}
          closable={false}
          keyboard={false}
        >
          <p className="note" style={{ marginTop: 0 }}>
            当前页面的命名空间、应用与未提交表单草稿已为您保留，完成认证后可继续操作。
          </p>
          <LoginForm
            consoleUsersConfigured={session.consoleUsersConfigured}
            defaultUsername={session.operator ?? getOperatorSignature()}
            onAuthenticated={loadSession}
          />
        </Modal>
      )}
    </>
  );
}
