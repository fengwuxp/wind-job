import { useState } from 'react';
import type { FormEvent } from 'react';
import { Alert, Button, Input, Modal } from 'antd';
import {
  api,
  errorMessage,
  identifier,
  namespaceAppsPath,
  namespaceAppSummariesPath,
  scopePath,
  validateNamespace,
} from './api';
import Listing, { useDebouncedValue, useQuery } from './Listing';
import type { AppSummary, Page, RunStatus } from './types';

interface AppPanelProps {
  namespace: string;
  activeAppCode: string;
  onEnterApp: (
    namespace: string,
    appCode: string,
    targetPanel?: 'jobs' | 'runs' | 'workers',
    runStatus?: '' | RunStatus,
  ) => void;
  onScopeChanged: (nextNamespace?: string, nextAppCode?: string) => void;
}

type ModalMode =
  | { kind: 'create' }
  | { kind: 'edit'; app: AppSummary }
  | { kind: 'delete'; app: AppSummary };

export default function AppPanel({
  namespace,
  activeAppCode,
  onEnterApp,
  onScopeChanged,
}: AppPanelProps) {
  const [keyword, setKeyword] = useState('');
  const [revision, setRevision] = useState(0);
  const [notice, setNotice] = useState('');
  const [modal, setModal] = useState<ModalMode>();
  const [submitting, setSubmitting] = useState(false);
  const [submitError, setSubmitError] = useState('');

  const debouncedKeyword = useDebouncedValue(keyword.trim());
  const summaryBase = namespaceAppSummariesPath(namespace);
  const aggregateQuery = useQuery<Page<AppSummary>>(summaryBase + '?page=1&size=200', revision);

  const listParams = new URLSearchParams();
  if (debouncedKeyword) listParams.set('keyword', debouncedKeyword);
  const listPath = summaryBase + (listParams.size ? '?' + listParams : '');

  const allItems = aggregateQuery.data?.items ?? [];
  const totalApps = aggregateQuery.data?.total ?? 0;
  let totalJobs = 0;
  let enabledJobs = 0;
  let runningRuns = 0;
  let failedRuns = 0;
  let onlineWorkers = 0;
  let totalCapacity = 0;
  let offlineWarningApps = 0;
  for (const item of allItems) {
    totalJobs += item.totalJobs;
    enabledJobs += item.enabledJobs;
    runningRuns += item.runningRuns;
    failedRuns += item.failedRuns;
    onlineWorkers += item.onlineWorkers;
    totalCapacity += item.totalCapacity;
    if (item.enabledJobs > 0 && item.onlineWorkers === 0) {
      offlineWarningApps += 1;
    }
  }
  const statsReady = Boolean(aggregateQuery.data);

  function openModal(next: ModalMode) {
    setSubmitError('');
    setModal(next);
  }

  function closeModal() {
    if (submitting) return;
    setModal(undefined);
    setSubmitError('');
  }

  async function handleUpsert(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!modal || modal.kind === 'delete' || submitting) return;
    setSubmitError('');
    const form = new FormData(event.currentTarget);
    let targetNamespace = namespace;
    let targetAppCode = modal.kind === 'edit' ? modal.app.appCode : '';
    let appName = '';
    let owner = '';
    let description = '';
    try {
      if (modal.kind === 'create') {
        targetNamespace = validateNamespace(String(form.get('namespace') ?? ''));
        targetAppCode = identifier(String(form.get('appCode') ?? ''), '应用标识');
      }
      appName = String(form.get('appName') ?? '').trim();
      owner = String(form.get('owner') ?? '').trim();
      description = String(form.get('description') ?? '').trim();
      if (Array.from(appName).length > 256) {
        throw new Error('应用名称不能超过 256 个字符。');
      }
      if (Array.from(owner).length > 256) {
        throw new Error('负责人不能超过 256 个字符。');
      }
      if (Array.from(description).length > 512) {
        throw new Error('职责说明不能超过 512 个字符。');
      }
    } catch (cause) {
      setSubmitError(errorMessage(cause));
      return;
    }

    setSubmitting(true);
    try {
      if (modal.kind === 'create') {
        const saved = await api<AppSummary>(namespaceAppsPath(targetNamespace), 'POST', {
          appCode: targetAppCode,
          appName: appName || targetAppCode,
          owner: owner || null,
          description: description || null,
        });
        setModal(undefined);
        setNotice(`应用 ${saved.appName}（${targetNamespace} / ${saved.appCode}）已创建。`);
        setRevision(n => n + 1);
        onScopeChanged(targetNamespace, saved.appCode);
      } else {
        const saved = await api<AppSummary>(scopePath(namespace, targetAppCode), 'PUT', {
          appCode: targetAppCode,
          appName: appName || targetAppCode,
          owner: owner || null,
          description: description || null,
        });
        setModal(undefined);
        setNotice(`应用 ${saved.appName}（${saved.appCode}）信息已更新。`);
        setRevision(n => n + 1);
        onScopeChanged();
      }
    } catch (cause) {
      setSubmitError(errorMessage(cause));
    } finally {
      setSubmitting(false);
    }
  }

  async function handleDelete() {
    if (!modal || modal.kind !== 'delete' || submitting) return;
    const target = modal.app;
    setSubmitError('');
    setSubmitting(true);
    try {
      await api<null>(scopePath(namespace, target.appCode), 'DELETE');
      setModal(undefined);
      setNotice(`已移除退役空应用 ${target.appName}（${namespace} / ${target.appCode}）。`);
      setRevision(n => n + 1);
      onScopeChanged();
    } catch (cause) {
      setSubmitError(errorMessage(cause));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <>
      <section className="overview-grid" aria-label="当前命名空间全局态势">
        <div className="overview-card">
          <span className="overview-label">已接入应用总数</span>
          <div className="overview-value-row">
            <span className="overview-value">{statsReady ? totalApps : '—'}</span>
            <span className="overview-meta">
              {statsReady && offlineWarningApps > 0 ? `无节点预警 ${offlineWarningApps} 个` : `命名空间 ${namespace}`}
            </span>
          </div>
        </div>
        <div className="overview-card tone-gold">
          <span className="overview-label">空间任务总数</span>
          <div className="overview-value-row">
            <span className="overview-value">{statsReady ? totalJobs : '—'}</span>
            <span className="overview-meta">已启用 {statsReady ? enabledJobs : '—'}</span>
          </div>
        </div>
        <div className={'overview-card tone-cinnabar' + (statsReady && failedRuns > 0 ? ' has-alert' : '')}>
          <span className="overview-label">空间失败运行</span>
          <div className="overview-value-row">
            <span className="overview-value">{statsReady ? failedRuns : '—'}</span>
            <span className="overview-meta">在途运行 {statsReady ? runningRuns : '—'} 批</span>
          </div>
        </div>
        <div className="overview-card tone-jade">
          <span className="overview-label">空间在线 Worker</span>
          <div className="overview-value-row">
            <span className="overview-value">{statsReady ? onlineWorkers : '—'}</span>
            <span className="overview-meta">总并发容量 {statsReady ? totalCapacity : '—'}</span>
          </div>
        </div>
      </section>

      {notice && <Alert type="success" title={notice} closable={{ onClose: () => setNotice('') }} showIcon />}

      <Listing<AppSummary>
        refreshKey={revision}
        path={listPath}
        title="应用治理名录"
        subtitle={<span className="scope-tag">命名空间：{namespace}</span>}
        actions={
          <>
            <Input
              allowClear
              aria-label="搜索应用名称、标识或负责人"
              placeholder="搜索应用名称、标识或负责人…"
              value={keyword}
              onChange={e => setKeyword(e.target.value)}
              style={{ width: 248 }}
            />
            <Button type="primary" onClick={() => openModal({ kind: 'create' })}>
              ＋ 新建应用
            </Button>
          </>
        }
        empty={
          debouncedKeyword
            ? '未找到匹配当前关键字的应用。'
            : `命名空间「${namespace}」下尚无应用，可点击「新建应用」预登记，或直接启动业务 Worker 自动发现。`
        }
        emptyAction={
          debouncedKeyword ? (
            <Button onClick={() => setKeyword('')}>清空搜索关键字</Button>
          ) : (
            <Button type="primary" onClick={() => openModal({ kind: 'create' })}>
              ＋ 新建首个应用
            </Button>
          )
        }
        columns={[
          '应用名称 / 标识',
          '负责人',
          '任务（启用 / 总数）',
          '在线节点 / 容量',
          '运行态势',
          '操作',
        ]}
        row={app => {
          const isCurrent = app.appCode === activeAppCode;
          const noOnlineWorkerWarning = app.enabledJobs > 0 && app.onlineWorkers === 0;
          return (
            <tr key={app.appCode} className={isCurrent ? 'active' : undefined}>
              <td>
                <div className="cell-primary">
                  <button
                    type="button"
                    className="app-title-link"
                    onClick={() => onEnterApp(namespace, app.appCode, 'jobs')}
                  >
                    {app.appName}
                  </button>
                </div>
                <div className="cell-meta">
                  <code className="code-id" title={app.appCode}>
                    {app.appCode}
                  </code>
                  {isCurrent && <span className="current-app-badge">当前选定</span>}
                </div>
                {app.description && (
                  <small className="app-desc" title={app.description}>
                    {app.description}
                  </small>
                )}
              </td>
              <td>{app.owner ? <span>{app.owner}</span> : <span className="muted">—</span>}</td>
              <td className="tabular">
                <strong>{app.enabledJobs}</strong> / {app.totalJobs}
              </td>
              <td>
                {noOnlineWorkerWarning ? (
                  <>
                    <span className="status PENDING">
                      <span className="status-glyph" aria-hidden="true">
                        ▲
                      </span>
                      无在线节点
                    </span>
                    <small>含 {app.enabledJobs} 个已启用任务</small>
                  </>
                ) : app.onlineWorkers > 0 ? (
                  <>
                    <button
                      type="button"
                      className="inline-badge-btn"
                      onClick={() => onEnterApp(namespace, app.appCode, 'workers')}
                    >
                      <span className="status ENABLED">
                        <span className="status-glyph" aria-hidden="true">
                          ●
                        </span>
                        {app.onlineWorkers} 节点在线
                      </span>
                    </button>
                    <small>总并发容量 {app.totalCapacity}</small>
                  </>
                ) : (
                  <span className="muted">0 节点</span>
                )}
              </td>
              <td>
                <div className="app-run-badges">
                  {app.failedRuns > 0 && (
                    <button
                      type="button"
                      className="inline-badge-btn"
                      onClick={() => onEnterApp(namespace, app.appCode, 'runs', 'FAILED')}
                      title="点击查看该应用的失败运行记录"
                    >
                      <span className="status FAILED">
                        <span className="status-glyph" aria-hidden="true">
                          ✕
                        </span>
                        失败 {app.failedRuns}
                      </span>
                    </button>
                  )}
                  {app.runningRuns > 0 && (
                    <button
                      type="button"
                      className="inline-badge-btn"
                      onClick={() => onEnterApp(namespace, app.appCode, 'runs', 'RUNNING')}
                      title="点击查看该应用的在途运行记录"
                    >
                      <span className="status RUNNING">
                        <span className="status-glyph" aria-hidden="true">
                          ◉
                        </span>
                        运行中 {app.runningRuns}
                      </span>
                    </button>
                  )}
                  {app.failedRuns === 0 && app.runningRuns === 0 && <span className="muted">平稳无异常</span>}
                </div>
              </td>
              <td>
                <div className="row-actions">
                  <Button type="link" onClick={() => onEnterApp(namespace, app.appCode, 'jobs')}>
                    任务管理
                  </Button>
                  <Button type="link" onClick={() => openModal({ kind: 'edit', app })}>
                    编辑
                  </Button>
                  <Button type="link" danger onClick={() => openModal({ kind: 'delete', app })}>
                    删除
                  </Button>
                </div>
              </td>
            </tr>
          );
        }}
      />

      {modal && (modal.kind === 'create' || modal.kind === 'edit') && (
        <Modal
          open
          title={modal.kind === 'create' ? '新建应用' : `编辑应用 · ${modal.app.appCode}`}
          footer={null}
          onCancel={closeModal}
        >
          <form onSubmit={handleUpsert} autoComplete="off">
            <fieldset disabled={submitting} className="stack">
              {modal.kind === 'create' ? (
                <>
                  <label>
                    所属命名空间（如 default、dev、sit、uat、prod）
                    <Input
                      name="namespace"
                      required
                      maxLength={64}
                      defaultValue={namespace}
                      placeholder="1..64 位字母、数字或 ._-"
                    />
                    <small>可直接输入尚未出现过的新命名空间编码，保存后该命名空间即自动生效。</small>
                  </label>
                  <label>
                    应用标识（appCode）
                    <Input
                      name="appCode"
                      required
                      maxLength={256}
                      placeholder="例如 payment-core 或 nobe（与业务服务 wind.job.app-code 一致）"
                    />
                  </label>
                </>
              ) : (
                <div className="identity">
                  <span>
                    命名空间 <code>{namespace}</code>
                  </span>
                  <span>
                    应用标识 <code>{modal.app.appCode}</code>
                  </span>
                </div>
              )}
              <label>
                应用名称（中文展示名）
                <Input
                  name="appName"
                  maxLength={256}
                  defaultValue={modal.kind === 'edit' ? modal.app.appName : ''}
                  placeholder="例如：Nobe 虚拟卡核心（留空默认同应用标识）"
                />
              </label>
              <label>
                负责人 / 承责团队
                <Input
                  name="owner"
                  maxLength={256}
                  defaultValue={modal.kind === 'edit' ? (modal.app.owner ?? '') : ''}
                  placeholder="例如：wuxp / 支付清结算组"
                />
              </label>
              <label>
                职责说明
                <Input.TextArea
                  name="description"
                  rows={3}
                  maxLength={512}
                  defaultValue={modal.kind === 'edit' ? (modal.app.description ?? '') : ''}
                  placeholder="简要说明该应用承载的调度业务范围与值班注意事项"
                />
              </label>
            </fieldset>
            {submitError && <Alert type="error" showIcon title={submitError} />}
            <div className="dialog-actions">
              <Button onClick={closeModal} disabled={submitting}>
                取消
              </Button>
              <Button type="primary" htmlType="submit" loading={submitting}>
                {modal.kind === 'create' ? '创建应用' : '保存变更'}
              </Button>
            </div>
          </form>
        </Modal>
      )}

      {modal && modal.kind === 'delete' && (
        <Modal open title="删除退役应用" footer={null} onCancel={closeModal}>
          <div className="stack">
            <div className="identity">
              <span>
                应用 <strong>{modal.app.appName}</strong>（<code>{modal.app.appCode}</code>）
              </span>
              <span>
                命名空间 <code>{namespace}</code>
              </span>
            </div>
            <p className="note" style={{ margin: 0 }}>
              仅当该应用下<strong>无任何任务定义、无在途运行且无在线 Worker 节点</strong>时允许删除应用记录；历史已终结的运行批次与操作审计仍按留存策略保留。
            </p>
            {(modal.app.totalJobs > 0 || modal.app.runningRuns > 0 || modal.app.onlineWorkers > 0) && (
              <Alert
                type="warning"
                showIcon
                title={`当前应用仍有 ${modal.app.totalJobs} 个任务定义、${modal.app.runningRuns} 个在途运行、${modal.app.onlineWorkers} 个在线节点，请先清理任务并停机下线节点。`}
              />
            )}
            {submitError && <Alert type="error" showIcon title={submitError} />}
          </div>
          <div className="dialog-actions">
            <Button onClick={closeModal} disabled={submitting}>
              取消
            </Button>
            <Button
              danger
              type="primary"
              loading={submitting}
              disabled={modal.app.totalJobs > 0 || modal.app.runningRuns > 0 || modal.app.onlineWorkers > 0}
              onClick={handleDelete}
            >
              确认删除应用
            </Button>
          </div>
        </Modal>
      )}
    </>
  );
}
