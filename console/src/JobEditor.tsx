import { useState } from 'react';
import type { FormEvent } from 'react';
import { Alert, Button, Input, Modal } from 'antd';
import { ApiError, api, appPath, errorMessage, identifier, jobPath, parseParameters } from './api';
import type { DispatchMode, EditorProps, MisfirePolicy, OverlapPolicy, Schedule, WindJobDefinition, WindJobView } from './types';

const schedules = { CRON: 'Cron 表达式', FIXED_RATE: '固定频率', FIXED_DELAY: '完成后延迟', MANUAL: '仅手动' };
const modes = { STANDALONE: '单机', SHARDING: '静态分片', BROADCAST: '广播' };

function seconds(duration: string | null | undefined): number | '' {
  if (!duration) return '';
  const parts = /^P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?)?$/.exec(duration);
  if (!parts || (!parts[1] && !parts[2] && !parts[3] && !parts[4])) return '';
  const millis = Number(parts[1] || 0) * 86_400_000
    + Number(parts[2] || 0) * 3_600_000
    + Number(parts[3] || 0) * 60_000
    + Math.round(Number(parts[4] || 0) * 1000);
  return millis / 1000;
}

function definition(form: FormData): WindJobDefinition {
  const text = (field: string) => String(form.get(field) ?? '');
  const mode = text('mode') as DispatchMode;
  const type = text('type') as Schedule;
  const count = mode === 'SHARDING' ? Number(text('shardCount')) : 1;
  const params: Record<string, string> = {};
  if (mode === 'SHARDING') {
    for (const [key, value] of Object.entries(parseParameters(text('shardParameters'), '分片参数'))) {
      if (!/^(0|[1-9]\d*)$/.test(key) || Number(key) >= count || typeof value !== 'string') {
        throw new Error('分片参数的键必须是从 0 到 ' + (count - 1) + ' 的分片序号，值必须是字符串。');
      }
      params[key] = value;
    }
  }
  const jobCode = identifier(text('jobCode'), '作业标识');
  const interval = text('interval');
  return {
    jobCode, name: text('name').trim() || jobCode, description: text('description'),
    handlerName: identifier(text('handlerName'), '处理器名称', false),
    trigger: {
      type,
      expression: interval ? 'PT' + interval + 'S' : text('expression').trim(),
      zoneId: text('zoneId').trim(),
      overlapPolicy: text('overlapPolicy') as OverlapPolicy,
      misfirePolicy: text('misfirePolicy') as MisfirePolicy,
    },
    dispatch: { mode, shardCount: mode === 'BROADCAST' ? null : count, shardParameters: params },
    retryPolicy: {
      maxRetries: Number(text('maxRetries')),
      backoff: 'PT' + text('backoff') + 'S',
      failover: form.has('failover'),
    },
    executionTimeout: text('timeout') ? 'PT' + text('timeout') + 'S' : null,
    parameters: parseParameters(text('parameters'), '默认参数'),
    enabled: form.has('enabled'),
  };
}

export default function JobEditor({ appCode, job, onClose, onSuccess }: EditorProps & { job?: WindJobView }) {
  const original = job?.definition;
  const trigger = original?.trigger;
  const [type, setType] = useState<string>(trigger?.type ?? 'MANUAL');
  const [mode, setMode] = useState<DispatchMode>(original?.dispatch.mode ?? 'STANDALONE');
  const manual = type === 'MANUAL';
  const overlap = manual ? 'ALLOW' : 'SKIP';
  const misfire = manual ? 'SKIP' : 'FIRE_ONCE';
  const [writing, setWriting] = useState(false);
  const [error, setError] = useState('');
  const [latest, setLatest] = useState<WindJobView>();

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (writing) return;
    setError('');
    setWriting(true);
    try {
      const body = definition(new FormData(event.currentTarget));
      if (job && !Number.isSafeInteger(job.version)) throw new Error('配置版本超出浏览器可安全处理的范围。');
      const path = job ? jobPath(appCode, body.jobCode) + '?expectedVersion=' + job.version
        : appPath(appCode) + '/jobs?overwrite=false&expectedVersion=0';
      const saved = await api<WindJobView>(path, job ? 'PUT' : 'POST', body);
      onSuccess('作业 ' + saved.definition.jobCode + ' 已保存，当前版本 v' + saved.version + '。');
    } catch (cause) {
      if (cause instanceof ApiError && cause.status === 409 && job) {
        setError('版本冲突，草稿已保留。请核对最新配置，重新打开编辑器后再保存。');
        try { setLatest(await api<WindJobView>(jobPath(appCode, job.definition.jobCode))); }
        catch (readError) { setError('版本冲突，读取最新配置失败。' + errorMessage(readError)); }
      } else {
        setError(errorMessage(cause));
      }
    } finally {
      setWriting(false);
    }
  }

  return <Modal open title={job ? '编辑作业 · v' + job.version : '新建作业'} width={740}
    footer={null} mask={{ closable: false }} onCancel={onClose} closable={!writing} keyboard={!writing}>
    <form onSubmit={save}>
      <fieldset disabled={writing} className="form-grid">
        <h3>基本信息 <small>应用 · {appCode}</small></h3>
        <label>作业标识<Input name="jobCode" required maxLength={256} readOnly={!!job} defaultValue={original?.jobCode} placeholder="daily-report" /></label>
        <label>处理器名称<Input name="handlerName" required maxLength={256} defaultValue={original?.handlerName} placeholder="与 Worker 声明一致" /></label>
        <label>作业名称<Input name="name" maxLength={256} defaultValue={original?.name} placeholder="默认使用作业标识" /></label>
        <label>描述<Input name="description" maxLength={4096} defaultValue={original?.description} /></label>
        <h3>触发计划</h3>
        <label>触发方式<select name="type" value={type} onChange={e => setType(e.target.value)}>
          {Object.entries(schedules).map(([value, label]) => <option key={value} value={value}>{label} · {value}</option>)}
          {trigger && !Object.hasOwn(schedules, trigger.type) && <option value={trigger.type}>{trigger.type}</option>}
        </select></label>
        <label>计划时区<Input name="zoneId" defaultValue={trigger?.zoneId} placeholder="默认使用服务端时区" /></label>
        {type === 'FIXED_DELAY' || type === 'FIXED_RATE'
          ? <label className="wide">间隔（秒）<Input name="interval" type="number" min="0.001" step="0.001" required
            defaultValue={(() => { const s = (trigger?.type === 'FIXED_DELAY' || trigger?.type === 'FIXED_RATE') ? seconds(trigger.expression) : ''; return s === '' ? 60 : s; })()} /></label>
          : type !== 'MANUAL' && <label className="wide">触发表达式<Input name="expression" required
            defaultValue={trigger?.type === type ? trigger.expression : ''} placeholder="0 0 2 * * ?（每天 02:00）" /></label>}
        <label>运行重叠<select name="overlapPolicy" key={type} defaultValue={trigger?.overlapPolicy ?? overlap}>
          <option value="SKIP">跳过 · SKIP</option><option value="BUFFER_ONE">缓冲一次 · BUFFER_ONE</option>
          <option value="ALLOW">允许并行 · ALLOW</option>
        </select></label>
        <label>错过计划<select name="misfirePolicy" key={type} defaultValue={trigger?.misfirePolicy ?? misfire}>
          <option value="FIRE_ONCE">补跑一次 · FIRE_ONCE</option><option value="SKIP">跳过 · SKIP</option>
        </select></label>
        <h3>分发与容错</h3>
        <label>分发模式<select name="mode" value={mode} onChange={e => setMode(e.target.value as DispatchMode)}>
          {Object.entries(modes).map(([value, label]) => <option key={value} value={value}>{label} · {value}</option>)}
        </select></label>
        {mode === 'SHARDING' && <>
          <label>分片总数（1 至 10,000）<Input name="shardCount" type="number" min="1" max="10000" step="1" required defaultValue={original?.dispatch.shardCount ?? 2} /></label>
          <label className="wide">分片参数（JSON）<Input.TextArea name="shardParameters" rows={2} placeholder={'{"0":"east","1":"west"}'}
            defaultValue={original && JSON.stringify(original.dispatch.shardParameters, null, 2)} /></label>
        </>}
        <label>最大重试次数<Input name="maxRetries" type="number" min="0" max="2147483647" required defaultValue={original?.retryPolicy.maxRetries ?? 0} /></label>
        <label>重试退避（秒）<Input name="backoff" type="number" min="0" max="31536000" step="0.001" required
          defaultValue={(() => { const s = seconds(original?.retryPolicy.backoff); return s === '' ? 0 : s; })()} /></label>
        <label>执行超时（秒）<Input name="timeout" type="number" min="0.001" max="31536000" step="0.001" placeholder="不限" defaultValue={seconds(original?.executionTimeout)} /></label>
        <label className="wide">默认参数（JSON）<Input.TextArea name="parameters" rows={3} defaultValue={JSON.stringify(original?.parameters ?? {}, null, 2)} /></label>
        <label className="check"><input type="checkbox" name="enabled" defaultChecked={original?.enabled ?? true} />启用作业</label>
        <label className="check"><input type="checkbox" name="failover" defaultChecked={original?.retryPolicy.failover ?? true} />
          允许故障转移{mode === 'BROADCAST' && '（广播不跨节点）'}</label>
      </fieldset>
      {error && <Alert type="error" title={error} showIcon />}
      {latest && <details open><summary>当前配置 · v{latest.version}</summary><pre>{JSON.stringify(latest.definition, null, 2)}</pre></details>}
      <div className="dialog-actions"><Button disabled={writing} onClick={onClose}>取消</Button>
        <Button type="primary" htmlType="submit" loading={writing} disabled={!!latest}>保存作业</Button>
      </div>
    </form>
  </Modal>;
}
