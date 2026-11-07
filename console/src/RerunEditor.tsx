import { useEffect, useRef, useState } from 'react';
import { Alert, Button, Checkbox, Input, Modal } from 'antd';
import type { Command, EditorTarget, Job, Shard } from './types';
import { api, ApiError, errorMessage, jobPath, ownedJob, ownedShard, pageQuery, requestId, requireOwner, safeVersion, segment, shardPath } from './api';

interface Props {
  target: EditorTarget;
  pending: Command | null;
  writing: boolean;
  onSubmit: (command: Command) => Promise<void>;
  onClose: () => void;
}
const SOURCE_PAGE_SIZE = 100;
const MAX_SELECTION = 1024;

/** 历史重跑冻结显式来源集合；是否可受理由 Store 原子裁决。 */
export default function RerunEditor({ target, pending, writing, onSubmit, onClose }: Props) {
  const job = target.job!;
  const run = target.run!;
  const base = jobPath(target.application, job.key.name);
  const draft = target.rerunDraft?.body;
  const originalDefinitionVersion = Number(draft?.expectedDefinitionVersion ?? job.version);
  const mounted = useRef(false);
  const sequence = useRef(0);
  const querying = useRef(false);
  const [rows, setRows] = useState<Shard[]>([]);
  const [complete, setComplete] = useState(false);
  const [selected, setSelected] = useState<Set<number>>(() => new Set(Object.keys(draft?.sourceShardVersions ?? {}).map(Number)));
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const [selectionNote, setSelectionNote] = useState('');
  const [operatorId, setOperatorId] = useState(String(draft?.operatorId ?? ''));
  const [reason, setReason] = useState(String(draft?.reason ?? ''));
  const [confirmed, setConfirmed] = useState(false);
  const [conflict, setConflict] = useState(Boolean(draft));
  const [currentJob, setCurrentJob] = useState(job);
  const [refreshed, setRefreshed] = useState(false);
  const locked = Boolean(pending || writing);
  const selectionLocked = locked || loading || conflict;
  const chosen = rows.filter(row => selected.has(row.shard!.index));

  useEffect(() => {
    mounted.current = true;
    void loadSource(false);
    return () => { mounted.current = false; sequence.current++; querying.current = false; };
  }, []);

  function validateRows(items: Shard[], previous: Shard[]) {
    requireOwner(Array.isArray(items) && items.every(item => item?.runId === run.runId));
    const ids = new Set(previous.map(item => item.workItemId));
    const indices = new Set(previous.map(item => item.shard!.index));
    for (const item of items) {
      const shard = item.shard;
      if (!shard || !Number.isInteger(shard.index) || shard.index < 0 || shard.index > 2147483647 || shard.count !== run.sharding?.count) {
        throw new Error('来源工作缺少一致的正式分片信息，不能在网页推测重跑范围。');
      }
      if (ids.has(item.workItemId) || indices.has(shard.index)) throw new Error('来源分页包含重复工作或片号，未应用本次选择，请重新查询。');
      safeVersion(item.version);
      ids.add(item.workItemId); indices.add(shard.index);
    }
  }

  async function loadSource(selectAll: boolean) {
    if (querying.current || locked || (conflict && selectAll)) return;
    querying.current = true;
    const ticket = ++sequence.current;
    const isCurrent = () => mounted.current && ticket === sequence.current;
    setLoading(true); setError(''); setConfirmed(false); setSelectionNote('');
    try {
      // 全选从第一页重新取证；失败不会将已读部分误称为全部。
      let collected = selectAll ? [] : rows;
      let ended = false;
      do {
        const cursor = collected.at(-1)?.workItemId;
        const page = await api<Shard[]>(`${base}/runs/${segment(run.runId)}/shards${pageQuery('afterWorkItemId', cursor, SOURCE_PAGE_SIZE)}`);
        if (!isCurrent()) return;
        validateRows(page, collected);
        collected = [...collected, ...page];
        ended = page.length < SOURCE_PAGE_SIZE;
        if (collected.length > MAX_SELECTION && selectAll) break;
      } while (selectAll && !ended);
      setRows(collected); setComplete(ended);
      if (selectAll) {
        if (collected.length > MAX_SELECTION) {
          setSelected(new Set());
          setSelectionNote('来源超过单次 1024 片的边界，未全选。请明确选择至多 1024 片；可继续分页查找，不能把已加载部分当成全部。');
        } else {
          setSelected(new Set(collected.map(item => item.shard!.index)));
          setSelectionNote(`已读完直接来源的实际工作集合，共 ${collected.length} 片；不会扩回最初的全部逻辑片。`);
        }
      }
    } catch (failure) {
      if (isCurrent()) {
        setError(errorMessage(failure));
        if (selectAll) {
          setSelected(new Set()); setComplete(false);
          setSelectionNote('读取全部未完成，未应用全选。请重试读取全部，或明确勾选已加载的片。');
        }
      }
    } finally {
      if (isCurrent()) { querying.current = false; setLoading(false); }
    }
  }

  function toggle(index: number, checked: boolean) {
    setSelected(previous => {
      const next = new Set(previous);
      if (checked) next.add(index); else next.delete(index);
      return next;
    });
    setConfirmed(false); setSelectionNote('已使用明确勾选的来源片。');
  }

  async function reloadConflict() {
    if (querying.current || locked || !chosen.length || chosen.length !== selected.size) return;
    querying.current = true;
    const ticket = ++sequence.current;
    const isCurrent = () => mounted.current && sequence.current === ticket;
    setLoading(true); setConfirmed(false); setRefreshed(false); setError('');
    try {
      const latestJob = await api<Job>(base);
      if (!isCurrent()) return;
      requireOwner(ownedJob(latestJob, target.application, job.key.name));
      safeVersion(latestJob.version);
      const latest: Shard[] = [];
      // 限制查询并发；只有全部所选工作都读回，才开放再次确认。
      for (let offset = 0; offset < chosen.length; offset += 10) {
        const batch = chosen.slice(offset, offset + 10);
        const results = await Promise.all(batch.map(item => api<Shard>(shardPath(target.application, job.key.name, run.runId, item.workItemId))));
        if (!isCurrent()) return;
        for (let index = 0; index < results.length; index++) {
          requireOwner(ownedShard(results[index], run.runId, batch[index].workItemId) && results[index].shard?.index === batch[index].shard!.index);
        }
        validateRows(results, latest);
        latest.push(...results);
      }
      const byId = new Map(latest.map(item => [item.workItemId, item]));
      setRows(previous => previous.map(item => byId.get(item.workItemId) ?? item));
      setCurrentJob(latestJob); setRefreshed(true);
    } catch (failure) { if (isCurrent()) setError(errorMessage(failure)); }
    finally { if (isCurrent()) { querying.current = false; setLoading(false); } }
  }

  async function submit() {
    if (writing || loading) return;
    try {
      if (pending) { await onSubmit(pending); return; }
      if (!confirmed || (conflict && !refreshed)) throw new Error('请核对来源、所选片及当前事实后确认。');
      if (chosen.length < 1 || chosen.length > MAX_SELECTION || chosen.length !== selected.size) throw new Error('单次重跑须读回并明确选择 1 至 1024 片。');
      const sourceShardVersions = Object.fromEntries(chosen.map(item => [String(item.shard!.index), safeVersion(item.version)]));
      await onSubmit({ schema: 1, kind: 'rerun', application: target.application, name: job.key.name, runId: run.runId,
        label: '历史重跑', body: { expectedDefinitionVersion: safeVersion(currentJob.version), sourceShardVersions,
          requestId: requestId(), operatorId, reason } });
    } catch (failure) {
      if (!mounted.current) return;
      const uncertain = failure instanceof ApiError && failure.uncertain;
      setError(errorMessage(failure) + (uncertain ? ' 可能已经受理，只能重试原请求确认结果。' : ''));
      if (failure instanceof ApiError && failure.status === 409) {
        setConflict(true); setRefreshed(false); setConfirmed(false);
      }
    }
  }

  return <Modal open title={<span id="editor-title">历史重跑</span>} footer={null} width={820} maskClosable={false}
    onCancel={() => { if (!writing) onClose(); }} keyboard={!writing} closable={!writing}>
    <div id="editor" className="rerun-editor">
      <p id="editor-description" className="muted">{job.key.name} · 直接来源 <span className="mono">{run.runId}</span></p>
      <Alert type="warning" showIcon description="这是一次新的业务执行，成功片也会再次产生副作用。请确认业务幂等或已完成风险评估；受理不等于业务完成，也不会恢复旧代码二进制。" />
      <p className="help">来源须已结束；所选片不能仍有有效授权或未解除的旧执行风险，UNKNOWN 还须已有最新业务成功 / 失败确认。当前任务须启用，最终由服务端复核安全条件。</p>
      <details className="subsection" open><summary>来源运行的冻结输入</summary>
        <p>冻结定义版本 {run.definitionVersion} · 原逻辑总片数 {run.sharding?.count} · 处理器 {run.handlerKey}</p>
        <p>原计划时刻：{run.scheduledAt}</p><pre>{run.parameters}</pre>
        <details><summary>分片参数与执行规则</summary><pre>{JSON.stringify({ sharding: run.sharding, executionPolicy: run.executionPolicy, schedule: run.schedule }, null, 2)}</pre></details>
      </details>
      <form id="editor-form" onSubmit={event => { event.preventDefault(); void submit(); }}>
        <div className="subheading"><h3>选择来源片</h3><div className="actions">
          <Button id="rerun-select-all" disabled={selectionLocked} onClick={() => void loadSource(true)}>读取全部并选择</Button>
          <Button disabled={selectionLocked} onClick={() => { setSelected(new Set()); setConfirmed(false); setSelectionNote(''); }}>清空选择</Button>
        </div></div>
        <p id="rerun-selection-summary" className="help">已加载 {rows.length} 片，{complete ? '已到分页末尾' : '尚未读完来源集合'}；已选择 {selected.size} 片 / 上限 1024。原逻辑总片数不等于此来源实际工作数。</p>
        {selectionNote && <p id="rerun-selection-note" className="help">{selectionNote}</p>}
        {loading && <p role="status">正在读取来源与版本…</p>}
        <div className="table-wrap rerun-shards"><table><thead><tr><th>选择 / 原片号</th><th>调度状态</th><th>工作版本</th><th>旧执行风险</th><th>原片参数</th></tr></thead><tbody>
          {rows.map(item => <tr key={item.workItemId}><td><Checkbox aria-label={`选择来源片 ${item.shard!.index}`} checked={selected.has(item.shard!.index)}
            disabled={selectionLocked || (!selected.has(item.shard!.index) && selected.size >= MAX_SELECTION)} onChange={event => toggle(item.shard!.index, event.target.checked)}>
            {item.shard!.index} / {item.shard!.count}</Checkbox></td><td>{item.state}</td><td>{item.version}</td><td>{item.unresolvedExecution ? '待解除' : '无未核实风险'}</td><td>{item.shard!.parameter ?? '—'}</td></tr>)}
        </tbody></table></div>
        {!complete && <div className="pagination"><Button id="rerun-more-shards" disabled={locked || loading} onClick={() => void loadSource(false)}>加载更多来源片</Button></div>}
        <fieldset disabled={locked}><div className="form-grid subsection">
          <div className="field"><label htmlFor="field-operatorId">操作者声明</label><Input id="field-operatorId" name="operatorId" value={operatorId} maxLength={256} required onChange={event => { setOperatorId(event.target.value); setConfirmed(false); }} /><small>用于审计，不作为认证身份。</small></div>
          <div className="field"><label htmlFor="field-reason">重跑原因</label><Input.TextArea id="field-reason" name="reason" rows={2} value={reason} required onChange={event => { setReason(event.target.value); setConfirmed(false); }} /></div>
        </div></fieldset>
        {error && <Alert id="editor-error" type="error" showIcon description={error} role="alert" />}
        {conflict && <section id="version-conflict" className="subsection" aria-label="重跑版本冲突核对">
          <p>原选择与输入已保留。须重读当前定义和所有所选源工作，再确认新请求；不能修改旧请求身份重放。</p>
          {chosen.length !== selected.size && <p className="help">原选择中仍有未加载的片，请继续加载来源分页，全部定位后才能核对当前版本。</p>}
          <Button id="reload-version" disabled={locked || loading || !chosen.length || chosen.length !== selected.size} onClick={() => void reloadConflict()}>读取当前定义和所选片版本</Button>
          {refreshed && <p id="version-comparison">定义版本 {originalDefinitionVersion} → {currentJob.version}，当前状态 {currentJob.state}；上表所选片已更新为当前版本与执行风险。核对后重新勾选确认。</p>}
        </section>}
        <p className="help">提交使用当前定义版本 {currentJob.version} 防止并发变更，业务输入仍使用上述来源快照。各页不是原子快照，最终版本由服务端复核。</p>
        <Checkbox id="rerun-confirm" checked={confirmed} disabled={locked || loading || !chosen.length || chosen.length !== selected.size || (conflict && !refreshed)} onChange={event => setConfirmed(event.target.checked)}>
          已核对原参数、所选 {selected.size} 片及安全前提，确认再次执行业务并承担重复副作用的影响
        </Checkbox>
        <div className="dialog-actions"><Button id="cancel-editor" disabled={writing} onClick={onClose}>返回</Button>
          <Button id="submit-editor" type="primary" danger htmlType="submit" loading={writing} disabled={writing || loading || (!pending && (!confirmed || !chosen.length || (conflict && !refreshed)))}>{pending ? '重试原请求' : '确认受理历史重跑'}</Button></div>
      </form>
    </div>
  </Modal>;
}
