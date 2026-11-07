import { useEffect, useRef, useState } from 'react';
import { Alert, Button, Checkbox, Input, Modal } from 'antd';
import type { Command, EditorTarget, Job, JobSpec, ResolutionAction, Run, Shard } from './types';
import { api, ApiError, errorMessage, jobPath, ownedJob, ownedRun, ownedShard, requestId, requireOwner, safeVersion, segment, shardPath } from './api';

interface Props {
  target: EditorTarget;
  pending: Command | null;
  writing: boolean;
  onSubmit: (command: Command) => Promise<void>;
  onClose: () => void;
}
interface FieldProps {
  name: string;
  label: string;
  value?: string | number;
  required?: boolean;
  help?: string;
  wide?: boolean;
  multiline?: boolean;
  number?: boolean;
  max?: number;
  options?: [string, string][];
}

function Field({ name, label, value = '', required, help, wide, multiline, number, max, options }: FieldProps) {
  const id = `field-${name}`;
  return <div className={`field${wide ? ' wide' : ''}`}>
    <label htmlFor={id}>{label}</label>
    {options ? <select id={id} name={name} defaultValue={value} required={required}>
      {options.map(([key, title]) => <option key={key} value={key}>{title}</option>)}
    </select> : multiline ? <Input.TextArea id={id} name={name} defaultValue={value} required={required} rows={3} />
      : <Input id={id} name={name} defaultValue={value} required={required} type={number ? 'number' : 'text'} min={number ? 1 : undefined} max={max} step={number ? 1 : undefined} />}
    {help && <small>{help}</small>}
  </div>;
}

function ConfigurationFields({ job }: { job: Job | null }) {
  const policy = job?.executionPolicy ?? { maxAttempts: 1, recoveryMode: 'NONE', retryDelay: 'PT0S', attemptTimeout: 'PT1M', runTimeout: null };
  return <>
    <div className="form-grid">
      {!job && <Field name="name" label="任务名称" required />}
      <Field name="handlerKey" label="处理器标识" value={job?.handlerKey} required help="由业务应用声明；不是 Java 类名。" />
      {!job && <Field name="initialState" label="初始状态" value="PAUSED" options={[["PAUSED", "暂停"], ["ENABLED", "启用"]]} />}
      <Field name="shardCount" label="逻辑分片数" value={job?.sharding?.count ?? 1} number max={1024} required />
      <Field name="parameters" label="默认业务参数" value={job?.parameters} multiline wide help="原样传给处理器，可为空文本。" />
      <Field name="shardParameters" label="分片参数（JSON 对象）" value={JSON.stringify(job?.sharding?.parameters ?? {}, null, 2)} multiline wide help={'例如 {"0":"范围A"}；键为从 0 开始的片号，值为字符串。'} />
    </div>
    <h3 className="form-divider">执行与恢复</h3>
    <div className="form-grid">
      <Field name="maxAttempts" label="尝试预算" value={policy.maxAttempts} number max={2147483647} required help="包含首次执行；安全让出不消耗预算。" />
      <Field name="recoveryMode" label="自动恢复范围" value={policy.recoveryMode} options={[["NONE", "不自动恢复"], ["AFTER_FAILURE", "已确认失败后恢复"], ["INCLUDING_UNCONFIRMED", "包含未确认执行"]]} help="不能超过处理器声明的安全上限。" />
      <Field name="retryDelay" label="失败重试间隔" value={policy.retryDelay} required help="ISO 8601 时长，例如 PT10S。" />
      <Field name="attemptTimeout" label="尝试期限" value={policy.attemptTimeout} required help="自授权起算，例如 PT5M。" />
      <Field name="runTimeout" label="整轮期限" value={policy.runTimeout ?? ''} help="可空；例如 PT1H。" />
    </div>
    <h3 className="form-divider">调度计划</h3>
    <div className="form-grid">
      <Field name="cron" label="Cron 表达式" value={job?.schedule?.cron} help="留空表示仅手动触发；六字段，例如 0 * * * * *。" />
      <Field name="zoneId" label="计划时区" value={job?.schedule?.zoneId} help="配置 Cron 时必须填写，例如 Asia/Shanghai。" />
      <Field name="misfirePolicy" label="错过触发时" value={job?.schedule?.misfirePolicy ?? 'SKIP'} options={[["SKIP", "跳过"], ["FIRE_ONCE", "合并补跑一次"]]} />
    </div>
  </>;
}

const valueOf = (form: FormData, name: string) => String(form.get(name) ?? '');
function readSpec(form: FormData): JobSpec {
  const count = Number(valueOf(form, 'shardCount'));
  const parameters: unknown = JSON.parse(valueOf(form, 'shardParameters'));
  if (!parameters || Array.isArray(parameters) || typeof parameters !== 'object') throw new Error('分片参数必须为 JSON 对象。');
  for (const [key, value] of Object.entries(parameters)) {
    if (!/^(0|[1-9]\d*)$/.test(key) || Number(key) >= count || typeof value !== 'string') throw new Error('分片参数的键必须是有效片号，值必须是字符串。');
  }
  const cron = valueOf(form, 'cron').trim();
  const zone = valueOf(form, 'zoneId').trim();
  if (cron && !zone) throw new Error('请明确填写计划时区。');
  if (!cron && zone) throw new Error('仅手动触发时不需要计划时区，请清空时区或填写 Cron。');
  return {
    handlerKey: valueOf(form, 'handlerKey'), parameters: valueOf(form, 'parameters'),
    executionPolicy: { maxAttempts: Number(valueOf(form, 'maxAttempts')), recoveryMode: valueOf(form, 'recoveryMode') as JobSpec['executionPolicy']['recoveryMode'], retryDelay: valueOf(form, 'retryDelay'), attemptTimeout: valueOf(form, 'attemptTimeout'), runTimeout: valueOf(form, 'runTimeout') || null },
    sharding: { count, parameters: parameters as Record<string, string> },
    schedule: cron ? { cron, zoneId: zone, misfirePolicy: valueOf(form, 'misfirePolicy') as 'SKIP' | 'FIRE_ONCE' } : null,
  };
}

/** 只保存当前弹窗草稿和冲突核对状态；未知命令的身份与重放由工作台统一管理。 */
export default function JobEditor({ target, pending, writing, onSubmit, onClose }: Props) {
  const { kind, job, run, shard, nextState } = target;
  const form = useRef<HTMLFormElement>(null);
  const mounted = useRef(true);
  const reloadSequence = useRef(0);
  const [useDefault, setUseDefault] = useState(true);
  const [resolutionAction, setResolutionAction] = useState<ResolutionAction | ''>(target.resolutionAction ?? '');
  const [actionConfirmed, setActionConfirmed] = useState(false);
  const [error, setError] = useState('');
  const [conflict, setConflict] = useState(false);
  const [confirmed, setConfirmed] = useState(false);
  const [reloading, setReloading] = useState(false);
  const [current, setCurrent] = useState<Job | Run | Shard | null>(null);
  let originalVersion = job?.version;
  if (kind === 'cancel') originalVersion = run?.version;
  if (kind === 'resolve') originalVersion = shard?.version;
  const [expectedVersion, setExpectedVersion] = useState(originalVersion);
  const titles = { create: '创建任务', edit: '编辑任务配置', trigger: '手动触发', rerun: '历史重跑', state: nextState === 'RETIRED' ? '退役任务' : nextState === 'PAUSED' ? '暂停任务' : '恢复任务', cancel: '请求取消本轮', resolve: target.resolutionAction === 'CONFIRM_EXECUTION_SAFE' ? '解除旧执行风险' : '核实业务结果 / 处置' };
  const title = titles[kind];
  const danger = kind === 'cancel' || kind === 'resolve' || nextState === 'RETIRED';
  const locked = Boolean(pending || writing);
  let description = `${job?.key.name ?? ''} · 恢复后按当前计划继续，不补暂停期间的周期。`;
  if (kind === 'create') description = `在应用 ${target.application} 中登记任务。应用启动不会覆盖此配置。`;
  else if (kind === 'edit') description = `${job!.key.name} · 基于版本 ${originalVersion} 修改，已有运行继续使用原快照。`;
  else if (kind === 'trigger') description = `${job!.key.name} · 受理后生成新运行，提交成功不代表业务已经完成。`;
  else if (kind === 'resolve') description = `${job!.key.name} · 运行 ${run!.runId} · 分片 ${shard!.workItemId} · 基于工作版本 ${originalVersion}。`;
  else if (kind === 'cancel') description = `运行 ${run!.runId} · 仅请求协作停止，已成功或未知结果不会被抹除。`;
  else if (nextState === 'RETIRED') description = `${job!.key.name} · 退役后不能恢复，已有运行和历史保留。请核对后确认。`;
  else if (nextState === 'PAUSED') description = `${job!.key.name} · 暂停阻止新运行，已有运行继续执行。`;

  const consequences: Record<ResolutionAction, string> = {
    CONFIRM_SUCCEEDED: '确认业务目标已经完成。UNKNOWN 仅追加后验结论，原调度状态保持；BLOCKED 会转为成功。此操作不解除旧执行风险、不触发新执行。',
    CONFIRM_FAILED: '确认业务目标未完成并结束该工作的处理。UNKNOWN 仅追加后验结论，原调度状态保持；BLOCKED 会转为失败。此操作不证明旧执行已经退出。',
    CONFIRM_EXECUTION_SAFE: '你须已核实所有未确认尝试及迟到下游副作用不会继续产生冲突。此操作仅解除旧执行风险，不确认业务成功或失败；租约过期、心跳消失都不是退出证据。',
    RETRY: '请求在原运行和工作范围内重试；仍受原预算、期限、取消与安全条件限制。接受后不代表业务已执行，不是创建历史重跑。',
    ABANDON: '停止继续处理该 BLOCKED 工作并保留历史；不声明业务未发生，也不证明旧执行已经退出。',
  };
  const resolutionOptions: [ResolutionAction, string][] = [['CONFIRM_SUCCEEDED', '确认业务成功'], ['CONFIRM_FAILED', '确认业务失败']];
  if (shard?.state === 'BLOCKED') resolutionOptions.push(['RETRY', '重试本工作'], ['ABANDON', '放弃本工作']);

  useEffect(() => {
    mounted.current = true;
    return () => { mounted.current = false; reloadSequence.current++; };
  }, []);

  async function submit() {
    if (writing || (conflict && !confirmed)) return;
    try {
      if (pending) { await onSubmit(pending); return; }
      if (kind === 'resolve' && (!resolutionAction || !actionConfirmed)) throw new Error('请选择处置动作并确认已核对其影响与依据。');
      const data = new FormData(form.current!);
      const name = kind === 'create' ? valueOf(data, 'name') : job!.key.name;
      segment(target.application); segment(name);
      const command: Command = { schema: 1, kind, application: target.application, name, runId: run?.runId ?? null, label: title, body: {} };
      if (kind === 'resolve') { command.workItemId = shard!.workItemId; segment(shard!.workItemId); segment(run!.runId); }
      if (kind === 'create') command.body = { name, initialState: valueOf(data, 'initialState'), spec: readSpec(data) };
      else if (kind === 'trigger') command.body = { requestId: requestId(), parameters: useDefault ? null : valueOf(data, 'parameters') };
      else {
        command.body = { expectedVersion: safeVersion(expectedVersion!), requestId: requestId(), operatorId: valueOf(data, 'operatorId'), reason: valueOf(data, 'reason') };
        if (kind === 'edit') command.body.spec = readSpec(data);
        if (kind === 'state') command.body.nextState = nextState;
        if (kind === 'resolve') { command.body.action = resolutionAction; command.body.evidence = valueOf(data, 'evidence'); }
      }
      setError('');
      await onSubmit(command);
    } catch (failure) {
      if (!mounted.current) return;
      const uncertain = failure instanceof ApiError && failure.uncertain;
      setError(errorMessage(failure) + (uncertain ? ' 操作可能已经提交，请重试原请求确认结果。' : ''));
      if (failure instanceof ApiError && failure.status === 409 && ['edit', 'state', 'cancel', 'resolve'].includes(kind)) {
        setConflict(true); setConfirmed(false); setCurrent(null);
      }
    }
  }

  async function reloadVersion() {
    const sequence = ++reloadSequence.current;
    setReloading(true); setConfirmed(false); setCurrent(null); setError('');
    try {
      const path = jobPath(target.application, job!.key.name);
      let endpoint = path;
      if (kind === 'cancel') endpoint = `${path}/runs/${segment(run!.runId)}`;
      if (kind === 'resolve') endpoint = shardPath(target.application, job!.key.name, run!.runId, shard!.workItemId);
      const latest = await api<Job | Run | Shard>(endpoint);
      if (!mounted.current || sequence !== reloadSequence.current) return;
      let belongs: boolean;
      if (kind === 'resolve') belongs = ownedShard(latest as Shard, run!.runId, shard!.workItemId);
      else if (kind === 'cancel') belongs = ownedRun(latest as Run, target.application, job!.key.name, run!.runId);
      else belongs = ownedJob(latest as Job, target.application, job!.key.name);
      requireOwner(belongs);
      setExpectedVersion(safeVersion(latest.version)); setCurrent(latest); setActionConfirmed(false);
    } catch (failure) {
      if (mounted.current && sequence === reloadSequence.current) setError(errorMessage(failure));
    } finally {
      if (mounted.current && sequence === reloadSequence.current) setReloading(false);
    }
  }

  let submitLabel = kind === 'create' ? '创建任务' : kind === 'edit' ? '保存配置' : kind === 'trigger' ? '确认触发' : kind === 'cancel' ? '确认请求取消' : `确认${title}`;
  if (kind === 'resolve') submitLabel = target.resolutionAction === 'CONFIRM_EXECUTION_SAFE' ? '确认解除旧执行风险' : '确认记录本次处置';
  if (pending) submitLabel = '重试原请求';
  else if (current) submitLabel = `基于版本 ${expectedVersion} 确认提交`;

  return <Modal open title={<span id="editor-title">{title}</span>} footer={null} width={680} maskClosable={false}
    onCancel={() => { if (!writing) onClose(); }} keyboard={!writing} closable={!writing}
    afterOpenChange={open => { if (open && danger) document.getElementById('cancel-editor')?.focus(); }}>
    <div id="editor">
      <p id="editor-description" className="muted">{description}</p>
      <form id="editor-form" ref={form} onSubmit={event => { event.preventDefault(); void submit(); }}>
        <fieldset id="editor-fields" disabled={locked}>
          {['create', 'edit'].includes(kind) ? <ConfigurationFields job={kind === 'edit' ? job : null} /> : kind === 'trigger' ? <>
            <Checkbox id="use-default" checked={useDefault} onChange={event => setUseDefault(event.target.checked)}>使用任务默认参数</Checkbox>
            <div id="override-parameters" hidden={useDefault}><Field name="parameters" label="本轮覆盖参数" multiline wide help="取消勾选后即使用此文本，空字符串也是明确覆盖。" /></div>
          </> : null}
          {kind === 'resolve' && <>
            {!target.resolutionAction && <div className="field"><label htmlFor="field-action">处置动作</label>
              <select id="field-action" name="action" value={resolutionAction} required onChange={event => { setResolutionAction(event.target.value as ResolutionAction); setActionConfirmed(false); }}>
                <option value="">请选择已核实的处置</option>{resolutionOptions.map(([value, label]) => <option key={value} value={value}>{label}</option>)}
              </select>
            </div>}
            {resolutionAction && <Alert id="resolution-consequence" type="warning" showIcon description={consequences[resolutionAction]} />}
            <Field name="evidence" label="核实依据引用" required multiline wide help="填写可追溯的记录、版本或条目引用，勿写敏感正文。更改已有业务结论须新依据；不同引用本身不证明证据真实。" />
          </>}
          {['edit', 'state', 'cancel', 'resolve'].includes(kind) && <>
            {kind === 'edit' && <h3 className="form-divider">操作记录</h3>}
            <div className="form-grid"><Field name="operatorId" label="操作者声明" required help="用于操作记录，不作为认证身份。" /><Field name="reason" label="操作原因" required /></div>
          </>}
          {kind === 'resolve' && <Checkbox id="resolution-confirm" checked={actionConfirmed} disabled={locked || !resolutionAction} onChange={event => setActionConfirmed(event.target.checked)}>已核对本运行、分片、依据及上述影响，确认记录此处置</Checkbox>}
        </fieldset>
        {error && <Alert id="editor-error" type="error" showIcon description={error} role="alert" />}
        {conflict && <section id="version-conflict" className="subsection" aria-label="版本冲突核对">
          <Button id="reload-version" onClick={() => void reloadVersion()} loading={reloading} disabled={locked}>读取当前版本并核对</Button>
          {current && <div id="version-comparison"><p className="help">原版本 {originalVersion} → 当前版本 {current.version}。输入已保留；核对当前事实后再次确认提交，不会自动覆盖或重发。</p><details open><summary>服务端当前事实</summary><pre>{JSON.stringify(current, null, 2)}</pre></details></div>}
          <Checkbox id="version-confirm" checked={confirmed} disabled={!current || reloading || locked} onChange={event => setConfirmed(event.target.checked)}>已核对当前事实，确认使用保留的输入提交</Checkbox>
        </section>}
        <div className="dialog-actions"><Button id="cancel-editor" onClick={onClose} disabled={writing}>返回</Button><Button id="submit-editor" type="primary" danger={danger} htmlType="submit" loading={writing} disabled={writing || reloading || (conflict && !confirmed) || (kind === 'resolve' && !pending && (!resolutionAction || !actionConfirmed))}>{submitLabel}</Button></div>
      </form>
    </div>
  </Modal>;
}
