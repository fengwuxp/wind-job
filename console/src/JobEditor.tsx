import { useState } from 'react';
import type { FormEvent } from 'react';
import { Alert, Button, Input, Modal } from 'antd';
import { ApiError, api, errorMessage, identifier, jobPath, parseParameters, scopePath } from './api';
import type {
  DispatchMode,
  EditorProps,
  MisfirePolicy,
  OverlapPolicy,
  Schedule,
  WindJobDefinition,
  WindJobView,
} from './types';

const schedules: Record<Schedule, string> = {
  CRON: 'Cron 表达式',
  FIXED_RATE: '固定频率',
  FIXED_DELAY: '完成后延迟',
  MANUAL: '仅手动触发',
};

const modes: Record<DispatchMode, string> = {
  STANDALONE: '单机执行',
  SHARDING: '静态分片',
  BROADCAST: '全节点广播',
};

const cronPresets = [
  { label: '每 30 秒', value: '*/30 * * * * *' },
  { label: '每 5 分钟', value: '0 */5 * * * *' },
  { label: '每小时整点', value: '0 0 * * * *' },
  { label: '每天 02:00', value: '0 0 2 * * *' },
];

function seconds(duration: string | null | undefined): number | '' {
  if (!duration) return '';
  const parts = /^P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?)?$/.exec(duration);
  if (!parts || (!parts[1] && !parts[2] && !parts[3] && !parts[4])) return '';
  const millis =
    Number(parts[1] || 0) * 86_400_000 +
    Number(parts[2] || 0) * 3_600_000 +
    Number(parts[3] || 0) * 60_000 +
    Math.round(Number(parts[4] || 0) * 1000);
  return millis / 1000;
}

function buildDefinition(form: FormData, type: Schedule, cronExpr: string, intervalSec: string): WindJobDefinition {
  const text = (field: string) => String(form.get(field) ?? '');
  const mode = text('mode') as DispatchMode;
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
  const jobCode = identifier(text('jobCode'), '任务标识');
  let expression = '';
  if (type === 'CRON') {
    expression = cronExpr.trim();
    if (!expression) throw new Error('请输入有效的 6 位 Cron 表达式。');
  } else if (type === 'FIXED_RATE' || type === 'FIXED_DELAY') {
    const num = Number(intervalSec);
    if (!Number.isFinite(num) || num <= 0) throw new Error('触发间隔必须为大于 0 的秒数。');
    expression = 'PT' + intervalSec.trim() + 'S';
  }
  return {
    jobCode,
    name: text('name').trim() || jobCode,
    description: text('description'),
    handlerName: identifier(text('handlerName'), '处理器名称', false),
    trigger: {
      type,
      expression,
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

export default function JobEditor({ namespace, appCode, job, onClose, onSuccess }: EditorProps & { job?: WindJobView }) {
  const original = job?.definition;
  const trigger = original?.trigger;
  const [type, setType] = useState<Schedule>(trigger?.type ?? 'CRON');
  const [cronExpr, setCronExpr] = useState<string>(
    trigger?.type === 'CRON' ? trigger.expression : '0 */5 * * * *',
  );
  const [intervalSec, setIntervalSec] = useState<string>(() => {
    if (trigger?.type === 'FIXED_DELAY' || trigger?.type === 'FIXED_RATE') {
      const parsed = seconds(trigger.expression);
      return parsed === '' ? '60' : String(parsed);
    }
    return '60';
  });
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
      const body = buildDefinition(new FormData(event.currentTarget), type, cronExpr, intervalSec);
      if (job && !Number.isSafeInteger(job.version)) {
        throw new Error('配置版本超出浏览器可安全处理的范围。');
      }
      const path = job
        ? jobPath(namespace, appCode, body.jobCode) + '?expectedVersion=' + job.version
        : scopePath(namespace, appCode) + '/jobs?overwrite=false&expectedVersion=0';
      const saved = await api<WindJobView>(path, job ? 'PUT' : 'POST', body);
      onSuccess('任务 ' + saved.definition.name + '（' + saved.definition.jobCode + '）已保存，版本 v' + saved.version + '。');
    } catch (cause) {
      if (cause instanceof ApiError && cause.status === 409 && job) {
        setError('配置版本已被其他操作更新，当前草稿已保留。请比对下方最新配置后重新打开编辑。');
        try {
          setLatest(await api<WindJobView>(jobPath(namespace, appCode, job.definition.jobCode)));
        } catch (readError) {
          setError('版本冲突，读取最新配置失败：' + errorMessage(readError));
        }
      } else {
        setError(errorMessage(cause));
      }
    } finally {
      setWriting(false);
    }
  }

  return (
    <Modal
      open
      title={job ? '编辑任务 · v' + job.version : '新建任务'}
      width={760}
      footer={null}
      mask={{ closable: false }}
      onCancel={onClose}
      closable={!writing}
      keyboard={!writing}
    >
      <form onSubmit={save}>
        <fieldset disabled={writing} className="form-grid">
          <h3>
            基本信息 <small>命名空间 · {namespace} / 应用 · {appCode}</small>
          </h3>
          <label>
            任务标识
            <Input
              name="jobCode"
              required
              maxLength={256}
              readOnly={!!job}
              defaultValue={original?.jobCode}
              placeholder="例如 achSettlementSync"
            />
          </label>
          <label>
            处理器名称
            <Input
              name="handlerName"
              required
              maxLength={256}
              defaultValue={original?.handlerName}
              placeholder="与业务 Worker 声明一致"
            />
          </label>
          <label>
            任务名称
            <Input
              name="name"
              maxLength={256}
              defaultValue={original?.name}
              placeholder="中文业务名称（如 ACH 清算批次同步）"
            />
          </label>
          <label>
            描述说明
            <Input name="description" maxLength={4096} defaultValue={original?.description} placeholder="可选任务职责与注意事项" />
          </label>

          <h3>触发计划</h3>
          <label>
            触发方式
            <select
              className="xj-select"
              name="type"
              value={type}
              onChange={e => setType(e.target.value as Schedule)}
            >
              {Object.entries(schedules).map(([value, label]) => (
                <option key={value} value={value}>
                  {label} · {value}
                </option>
              ))}
            </select>
          </label>
          <label>
            计划时区
            <Input name="zoneId" defaultValue={trigger?.zoneId} placeholder="默认采用服务端时区（如 Asia/Shanghai）" />
          </label>

          {(type === 'FIXED_DELAY' || type === 'FIXED_RATE') && (
            <label className="wide" key="interval-field">
              触发间隔（秒）
              <Input
                key={type}
                name="interval"
                type="number"
                min="0.001"
                step="0.001"
                required
                value={intervalSec}
                onChange={e => setIntervalSec(e.target.value)}
              />
            </label>
          )}

          {type === 'CRON' && (
            <div className="wide" key="cron-field">
              <label>
                Cron 表达式（Spring 6 位格式：秒 分 时 日 月 周）
                <Input
                  key="cron-input"
                  className="mono-input"
                  name="expression"
                  required
                  value={cronExpr}
                  onChange={e => setCronExpr(e.target.value)}
                  placeholder="0 */5 * * * *（每 5 分钟整分触发）"
                />
              </label>
              <div className="cron-presets" aria-label="常用 Cron 快捷模板">
                <span className="muted" style={{ fontSize: 12 }}>快捷填入：</span>
                {cronPresets.map(preset => (
                  <button
                    key={preset.value}
                    type="button"
                    className="cron-preset-btn"
                    onClick={() => setCronExpr(preset.value)}
                  >
                    {preset.label}（<code>{preset.value}</code>）
                  </button>
                ))}
              </div>
            </div>
          )}

          <label>
            运行重叠策略
            <select
              className="xj-select"
              name="overlapPolicy"
              key={'overlap-' + type}
              defaultValue={trigger?.type === type ? trigger.overlapPolicy : overlap}
            >
              <option value="SKIP">跳过重叠 · SKIP</option>
              <option value="BUFFER_ONE">缓冲最近一次 · BUFFER_ONE</option>
              <option value="ALLOW">允许并发运行 · ALLOW</option>
            </select>
          </label>
          <label>
            错过补偿策略
            <select
              className="xj-select"
              name="misfirePolicy"
              key={'misfire-' + type}
              defaultValue={trigger?.type === type ? trigger.misfirePolicy : misfire}
            >
              <option value="FIRE_ONCE">立即补跑一次 · FIRE_ONCE</option>
              <option value="SKIP">跳过历史错过 · SKIP</option>
            </select>
          </label>

          <h3>分发与容错</h3>
          <label>
            分发模式
            <select
              className="xj-select"
              name="mode"
              value={mode}
              onChange={e => setMode(e.target.value as DispatchMode)}
            >
              {Object.entries(modes).map(([value, label]) => (
                <option key={value} value={value}>
                  {label} · {value}
                </option>
              ))}
            </select>
          </label>
          {mode === 'SHARDING' && (
            <>
              <label>
                分片总数（1 至 10,000）
                <Input
                  name="shardCount"
                  type="number"
                  min="1"
                  max="10000"
                  step="1"
                  required
                  defaultValue={original?.dispatch.shardCount ?? 2}
                />
              </label>
              <label className="wide">
                分片参数映射（JSON）
                <Input.TextArea
                  name="shardParameters"
                  rows={2}
                  placeholder={'{"0":"east","1":"west"}'}
                  defaultValue={original ? JSON.stringify(original.dispatch.shardParameters, null, 2) : '{}'}
                />
              </label>
            </>
          )}
          <label>
            最大重试次数
            <Input
              name="maxRetries"
              type="number"
              min="0"
              max="2147483647"
              required
              defaultValue={original?.retryPolicy.maxRetries ?? 0}
            />
          </label>
          <label>
            重试退避（秒）
            <Input
              name="backoff"
              type="number"
              min="0"
              max="31536000"
              step="0.001"
              required
              defaultValue={(() => {
                const s = seconds(original?.retryPolicy.backoff);
                return s === '' ? 0 : s;
              })()}
            />
          </label>
          <label>
            单次执行超时（秒）
            <Input
              name="timeout"
              type="number"
              min="0.001"
              max="31536000"
              step="0.001"
              placeholder="留空表示不限"
              defaultValue={seconds(original?.executionTimeout)}
            />
          </label>
          <label className="wide">
            默认运行参数（JSON）
            <Input.TextArea
              name="parameters"
              rows={3}
              defaultValue={JSON.stringify(original?.parameters ?? {}, null, 2)}
            />
          </label>
          <label className="check">
            <input type="checkbox" name="enabled" defaultChecked={original?.enabled ?? true} />
            启用任务自动调度
          </label>
          <label className="check">
            <input type="checkbox" name="failover" defaultChecked={original?.retryPolicy.failover ?? true} />
            允许节点失联故障转移{mode === 'BROADCAST' && '（广播模式不跨节点转移）'}
          </label>
        </fieldset>
        {error && <Alert type="error" title={error} showIcon />}
        {latest && (
          <details open>
            <summary>服务端最新配置 · v{latest.version}</summary>
            <pre>{JSON.stringify(latest.definition, null, 2)}</pre>
          </details>
        )}
        <div className="dialog-actions">
          <Button disabled={writing} onClick={onClose}>
            取消
          </Button>
          <Button type="primary" htmlType="submit" loading={writing} disabled={!!latest}>
            保存任务
          </Button>
        </div>
      </form>
    </Modal>
  );
}
