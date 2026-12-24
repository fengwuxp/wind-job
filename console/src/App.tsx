import { useState } from 'react';
import type { FormEvent } from 'react';
import { Alert, Button, Input, Modal, Select } from 'antd';
import { appPath, errorMessage, identifier, setAccessToken } from './api';
import Listing, { Status, Time, useQuery } from './Listing';
import WorkerPanel from './WorkerPanel';
import JobEditor from './JobEditor';
import CommandEditor from './CommandEditor';
import RunPanel, { triggerTypes } from './RunPanel';
import type { Command, OperationAudit, RunStatus, WindJobRunView, WindJobView } from './types';

const panels = {
  jobs: { title: '作业管理', description: '配置触发计划、分发方式和失败重试策略。', icon: 'M4 4h6v6H4zM14 4h6v6h-6zM4 14h6v6H4zM14 14h6v6h-6z' },
  runs: { title: '运行历史', description: '跟踪执行进度，查看分片、尝试和运行日志。', icon: 'M3 12a9 9 0 1 0 3-6.7L3 8M3 3v5h5M12 7v5l3 2' },
  workers: { title: '在线 Worker', description: '查看当前应用的执行节点和处理器能力。', icon: 'M3 4h18v6H3zM3 14h18v6H3zM7 7h1M7 17h1' },
  audits: { title: '操作审计', description: '查阅调度服务已受理的人工操作。', icon: 'M8 4H5v17h14V4h-3M8 2h8v4H8zM9 11h6M9 15h4' },
};
type Panel = keyof typeof panels;

const modeNames = { STANDALONE: '单机', SHARDING: '静态分片', BROADCAST: '广播' };
const scheduleNames = { CRON: 'Cron', FIXED_DELAY: '完成后延迟', FIXED_RATE: '固定频率', MANUAL: '手动' };
const runStatusOptions: { value: '' | RunStatus; label: string }[] = [
  { value: '', label: '全部状态' },
  { value: 'RUNNING', label: '运行中' },
  { value: 'FAILED', label: '失败' },
  { value: 'SUCCEEDED', label: '成功' },
  { value: 'CANCELLED', label: '已取消' },
];

interface WorkspaceProps {
  appCode: string;
  panel: Panel;
  filter: string;
  history: (jobCode: string) => void;
  reloadApps: () => void;
}

function Workspace({ appCode, panel, filter, history, reloadApps }: WorkspaceProps) {
  const [command, setCommand] = useState<Command>();
  const [runId, setRunId] = useState<string>();
  const [statusFilter, setStatusFilter] = useState<'' | RunStatus>('');
  const [notice, setNotice] = useState('');
  const [revision, setRevision] = useState(0);
  const base = appPath(appCode);
  const editingJob = command?.kind === 'edit' ? command.job : undefined;
  const runParams = new URLSearchParams();
  if (filter) runParams.set('jobCode', filter);
  if (statusFilter) runParams.set('status', statusFilter);
  const runsPath = base + '/runs' + (runParams.size ? '?' + runParams : '');
  const editor = {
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
      if (command?.kind === 'create' || command?.kind === 'delete') reloadApps();
    },
  };
  return <>
    {notice && <Alert type="success" title={notice} closable={{ onClose: () => setNotice('') }} showIcon />}
    {panel === 'jobs' && <Listing<WindJobView> refreshKey={revision} path={base + '/jobs'} title="作业列表"
      actions={<Button type="primary" onClick={() => setCommand({ kind: 'create' })}>＋ 新建作业</Button>}
      empty="当前应用暂无作业。新建作业或由 Worker 同步代码中的定义。"
      columns={['作业 / 标识', '处理器', '触发计划', '分发模式', '状态', '下次触发', '操作']}
      row={job => {
        const def = job.definition;
        const dispatch = def.dispatch;
        return <tr key={def.jobCode}>
          <td><strong>{def.name}</strong><small><code>{def.jobCode}</code> · v{job.version}</small></td>
          <td><code>{def.handlerName}</code></td>
          <td>{scheduleNames[def.trigger.type] ?? def.trigger.type}<small>{def.trigger.expression}</small></td>
          <td>{modeNames[dispatch.mode]}{dispatch.mode === 'SHARDING' && ' × ' + dispatch.shardCount}</td>
          <td><Status value={def.enabled ? 'ENABLED' : 'DISABLED'} /></td>
          <td><Time value={job.nextTriggerAt} />{job.bufferedTriggerAt && <small>已缓冲 <Time value={job.bufferedTriggerAt} /></small>}</td>
          <td><div className="row-actions">
            <Button type="link" onClick={() => setCommand({ kind: 'trigger', job })}>立即触发</Button>
            <Button type="link" onClick={() => history(def.jobCode)}>运行历史</Button>
            <Button type="link" onClick={() => setCommand({ kind: 'edit', job })}>编辑</Button>
            <Button type="link" onClick={() => setCommand({ kind: def.enabled ? 'disable' : 'enable', job })}>{def.enabled ? '停用' : '启用'}</Button>
            <Button type="link" danger onClick={() => setCommand({ kind: 'delete', job })}>删除</Button>
          </div></td>
        </tr>;
      }} />}
    {panel === 'runs' && <Listing<WindJobRunView> key={runsPath} refreshKey={revision} path={runsPath}
      title={filter || '全部运行'} empty="暂无符合筛选条件的运行记录。"
      actions={<>
        <Select aria-label="按运行状态筛选" value={statusFilter} options={runStatusOptions}
          onChange={value => setStatusFilter(value)} style={{ minWidth: 120 }} />
        {filter && <Button onClick={() => history('')}>查看全部作业</Button>}
      </>}
      columns={['作业 / 运行标识', '来源', '状态', '计划时间', '创建 / 完成时间', '操作']}
      row={run => <tr key={run.runId}>
        <td><strong>{run.jobCode}</strong><small><code>{run.runId}</code></small></td>
        <td>{triggerTypes[run.triggerType]}</td>
        <td><Status value={run.status} />{run.cancelRequested && <small>已请求取消</small>}</td>
        <td><Time value={run.scheduledAt} /></td>
        <td><Time value={run.createdAt} /><small><Time value={run.completedAt} /></small></td>
        <td><div className="row-actions">
          <Button type="link" onClick={() => setRunId(run.runId)}>分片明细</Button>
          {run.status === 'RUNNING'
            ? <Button danger type="link" disabled={run.cancelRequested} onClick={() => setCommand({ kind: 'cancel', run })}>取消运行</Button>
            : <Button type="link" onClick={() => setCommand({ kind: 'rerun', run })}>重跑</Button>}
        </div></td>
      </tr>} />}
    {panel === 'workers' && <WorkerPanel path={base + '/workers'} />}
    {panel === 'audits' && <Listing<OperationAudit> path={base + '/audits'} title="操作记录" empty="暂无人工操作。"
      columns={['操作时间', '操作', '操作人', '作业标识', '运行标识', '原因']}
      row={(audit, index) => <tr key={index}>
        <td><Time value={audit.createdAt} /></td><td>{audit.action}</td><td>{audit.operator}</td><td>{audit.jobCode}</td>
        <td>{audit.runId ? <button className="run-link" onClick={() => setRunId(audit.runId!)}>{audit.runId}</button> : '—'}</td>
        <td>{audit.reason || '—'}</td>
      </tr>} />}
    {command && (command.kind === 'create' || command.kind === 'edit'
      ? <JobEditor {...editor} job={editingJob} />
      : <CommandEditor {...editor} command={command} />)}
    {runId && <RunPanel runId={runId} appCode={appCode} onClose={() => { setRunId(undefined); setRevision(n => n + 1); }} />}
  </>;
}

function Console({ configured, onEditToken }: { configured: boolean; onEditToken: () => void }) {
  const apps = useQuery<string[]>('/apps');
  const [selection, setSelection] = useState('');
  const [filter, setFilter] = useState('');
  const [panel, setPanel] = useState<Panel>('jobs');
  const [error, setError] = useState('');
  const first = apps.data?.find(code => code !== '.' && code !== '..');
  const appCode = selection || first || '';

  function switchApp(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    try {
      const code = identifier(String(new FormData(event.currentTarget).get('app')), '应用标识');
      setError('');
      setSelection(code);
      setFilter('');
    } catch (cause) { setError(errorMessage(cause)); }
  }

  return <>
    <aside>
      <div className="brand"><img src="/favicon.svg" alt="" width={38} height={38} /><span>天枢<small>WIND TIANSHU</small></span></div>
      <nav aria-label="调度管理">
        {(Object.keys(panels) as Panel[]).map(key => <button key={key} aria-current={panel === key ? 'page' : undefined}
          onClick={() => { setPanel(key); setFilter(''); }}>
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.7" strokeLinejoin="round" strokeLinecap="round" aria-hidden="true">
            <path d={panels[key].icon} />
          </svg>
          {panels[key].title}
        </button>)}
      </nav>
      <footer>显示时区<small>{Intl.DateTimeFormat().resolvedOptions().timeZone}</small></footer>
    </aside>
    <main>
      <header>
        <div><h1>{panels[panel].title}</h1><p>{panels[panel].description}</p></div>
        <form className="scope" onSubmit={switchApp}>
          <label htmlFor="app">应用</label>
          <Input key={appCode} id="app" name="app" required list="applications" defaultValue={appCode} placeholder="输入或选择应用标识" />
          <datalist id="applications">{apps.data?.map(app => <option key={app} value={app} />)}</datalist>
          <Button htmlType="submit" type="primary">切换</Button>
          <Button onClick={() => { setSelection(appCode); apps.refresh(); }} loading={apps.loading} title="刷新应用列表" aria-label="刷新应用列表">↻</Button>
          <Button className="token-button" onClick={onEditToken}>访问令牌{configured && ' · 已设置'}</Button>
        </form>
      </header>
      {(apps.error || error) && <Alert type="error" title={error || apps.error} showIcon />}
      {appCode ? <>
        <p className="scope-label">当前应用 <code>{appCode}</code></p>
        <Workspace key={JSON.stringify([appCode, panel])} appCode={appCode} panel={panel} filter={filter}
          history={code => { setFilter(code); setPanel('runs'); }} reloadApps={() => { setSelection(appCode); apps.refresh(); }} />
      </> : !apps.loading && !apps.error && <div className="welcome">
        <img src="/favicon.svg" width={54} height={54} alt="" />
        <h2>选择一个应用开始</h2>
        <p>输入应用标识并点击「切换」，即可管理该应用下的作业与节点。</p>
      </div>}
    </main>
  </>;
}

export default function App() {
  const [session, setSession] = useState({ id: 0, configured: false });
  const [editing, setEditing] = useState(false);
  const [error, setError] = useState('');

  function updateToken(value: string) {
    try {
      setAccessToken(value);
      // 切换凭证后卸载旧查询及明细，只重新读取数据，不重放管理操作。
      setSession({ id: session.id + 1, configured: !!value });
      setEditing(false);
    } catch (cause) { setError(errorMessage(cause)); }
  }

  function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    updateToken(String(new FormData(event.currentTarget).get('token')));
  }

  return <>
    <Console key={session.id} configured={session.configured} onEditToken={() => { setError(''); setEditing(true); }} />
    {editing && <Modal open title="访问令牌" footer={null} onCancel={() => setEditing(false)}>
      <form onSubmit={save} autoComplete="off">
        <fieldset className="stack">
          <label>访问令牌
            <Input type="password" name="token" autoComplete="off" required placeholder="只输入令牌，无需 Bearer 前缀" />
            <small>仅保存在当前页面内存中，刷新或关闭页面后清除。更新令牌后将重新读取应用列表。</small>
          </label>
        </fieldset>
        {error && <Alert type="error" title={error} showIcon />}
        <div className="dialog-actions">
          {session.configured && <Button danger onClick={() => updateToken('')}>清除令牌</Button>}
          <Button onClick={() => setEditing(false)}>取消</Button>
          <Button type="primary" htmlType="submit">保存令牌</Button>
        </div>
      </form>
    </Modal>}
  </>;
}
