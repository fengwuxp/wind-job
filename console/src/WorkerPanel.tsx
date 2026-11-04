import { useLayoutEffect, useRef, useState } from 'react';
import { Alert, Button } from 'antd';
import { api, errorMessage, PAGE_SIZE, pageQuery, requireOwner, segment } from './api';
import type { RecoveryMode, WorkerObservation } from './types';

const phaseLabels: Record<string, string> = { STARTING: '启动中', RUNNING: '接单中', DRAINING: '排空中', STOPPED: '已停止' };
const recoveryLabels: Record<RecoveryMode, string> = { NONE: '不自动恢复', AFTER_FAILURE: '已确认失败后', INCLUDING_UNCONFIRMED: '含未确认执行' };

function timestamp(value: string): number {
  return typeof value === 'string' ? Date.parse(value) : NaN;
}

function age(observation: WorkerObservation): string {
  const elapsed = timestamp(observation.storeTime) - timestamp(observation.observedAt);
  if (!Number.isFinite(elapsed)) return '时间无效，无法判断上报间隔';
  if (elapsed < 0) return '查询采样早于接收时刻，无法判断上报间隔';
  return `查询时距上报约 ${Math.floor(elapsed / 1000)} 秒`;
}

function Time({ value }: { value: string }) {
  if (!Number.isFinite(timestamp(value))) return <span>时间无效</span>;
  return <time dateTime={value} className="mono">{value}</time>;
}

/** 只读观察快照由用户主动查询；刷新或离开应用后丢弃旧响应，不推断节点健康或调度资格。 */
export default function WorkerPanel({ application }: { application: string }) {
  const [workers, setWorkers] = useState<WorkerObservation[] | null>(null);
  const [loading, setLoading] = useState(false);
  const [more, setMore] = useState(false);
  const [failure, setFailure] = useState<{ message: string; append: boolean } | null>(null);
  const query = useRef(0);

  useLayoutEffect(() => () => { query.current++; }, [application]);

  async function load(append = false) {
    const cursor = append ? workers?.at(-1)?.status.workerId : undefined;
    const ticket = ++query.current;
    setLoading(true);
    setFailure(null);
    try {
      const path = `/management/v1/applications/${segment(application)}/workers`;
      const result = await api<WorkerObservation[]>(`${path}${pageQuery('afterWorkerId', cursor)}`);
      if (ticket !== query.current) return;
      if (!Array.isArray(result)) throw new Error('Worker 查询返回了无法识别的内容。');
      result.forEach(item => {
        requireOwner(item?.status?.application === application);
        if (typeof item.status.workerId !== 'string' || !item.status.workerId || item.status.workerId.length > 512) {
          throw new Error('Worker 查询返回了无效的实例标识，已拒绝显示。');
        }
      });
      setWorkers(previous => append ? [...(previous ?? []), ...result] : result);
      setMore(result.length === PAGE_SIZE);
    } catch (error) {
      if (ticket === query.current) setFailure({ message: errorMessage(error), append });
    } finally {
      if (ticket === query.current) setLoading(false);
    }
  }

  let emptyMessage = '点击“读取 Worker”查看实例最近上报。';
  if (failure) emptyMessage = 'Worker 上报读取失败，请重试。';
  else if (loading) emptyMessage = '正在读取上报记录。';
  else if (workers !== null) emptyMessage = '本次查询未发现已接收的 Worker 上报。';

  return <details id="worker-panel" className="section worker-panel">
    <summary data-action="toggle-workers">Worker 最近上报</summary>
    <div className="worker-intro">
      <div className="subheading"><p>应用 <span className="mono">{application}</span></p>
        <Button data-action="refresh-workers" onClick={() => void load()}>{workers === null ? '读取 Worker' : '刷新 Worker'}</Button>
      </div>
      <p className="help">阶段与容量来自最近被接受的上报，不代表当前在线、健康或执行授权。处理器能力是各实例的上报快照。</p>
      {loading && <p role="status" className="help">正在读取 Worker 上报…</p>}
      {failure && <Alert id="workers-error" className="inline-error" type="error" showIcon
        title={failure.message} description={workers !== null ? '下方保留上次读取的结果，请重试获取当前观察。' : undefined}
        action={<Button data-action="retry-workers" onClick={() => void load(failure.append)}>重试</Button>} />}
    </div>
    {workers && workers.length > 0 ? <div className="table-wrap" tabIndex={0} aria-label="Worker 上报列表，可横向滚动">
      <table className="worker-table"><thead><tr>
        <th scope="col">实例标识</th><th scope="col">最近上报阶段</th><th scope="col">占用 / 容量</th>
        <th scope="col">观察时间</th><th scope="col">处理器能力快照</th>
      </tr></thead><tbody>{workers.map(item => <tr key={item.status.workerId} data-worker-id={item.status.workerId}>
        <td className="mono worker-id">{item.status.workerId}</td>
        <td><span className="status">{phaseLabels[item.status.phase] ?? item.status.phase}</span></td>
        <td>{item.status.occupiedCapacity} / {item.status.capacity}</td>
        <td className="worker-time"><span className="cell-note">接收时刻</span><Time value={item.observedAt} />
          <span className="cell-note">查询采样时刻</span><Time value={item.storeTime} />
          <span className="cell-note" data-field="observation-age">{age(item)}</span>
        </td>
        <td><details className="worker-capabilities"><summary data-action="worker-capabilities">查看处理器（{Object.keys(item.status.handlerCapabilities).length}）</summary>
          {Object.entries(item.status.handlerCapabilities).map(([key, capability]) => <dl key={key}>
            <dt>处理器标识</dt><dd className="mono">{key}</dd>
            <dt>契约标识</dt><dd className="mono">{capability.contractId}</dd>
            <dt>恢复上限</dt><dd>{recoveryLabels[capability.maxRecovery] ?? capability.maxRecovery}</dd>
            <dt>安全让出</dt><dd>{capability.safeYield === true ? '已声明支持' : '未声明支持'}</dd>
          </dl>)}
        </details></td>
      </tr>)}</tbody></table>
    </div> : <div id="workers-empty" className="empty">{emptyMessage}</div>}
    {workers && workers.length > 0 && <div className="pagination">
      <p className="help">已加载 {workers.length} 条，按实例标识分页；各页查询采样时间可能不同。</p>
      {more && <Button data-action="more-workers" disabled={loading} onClick={() => void load(true)}>加载更多 Worker</Button>}
    </div>}
  </details>;
}
