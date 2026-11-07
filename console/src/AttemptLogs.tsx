import { useEffect, useRef, useState } from 'react';
import { Alert, Button, Drawer, Space, Tag } from 'antd';
import { api, errorMessage, requireOwner, segment } from './api';

interface LogEvent {
  sequence: number; time: string; level: string; logger: string; message: string; truncated: boolean;
}
interface LogPage {
  application: string; jobName: string; runId: string; workItemId: string; attemptId: string;
  expiresAt: string; state: 'UNKNOWN' | 'RECEIVING' | 'ENDED' | 'EXPIRED'; limited: boolean;
  events: LogEvent[]; nextAfterSequence: number; hasMore: boolean;
  lastSequence: number; receivedCount: number; droppedCount: number; truncatedCount: number;
}
interface Props {
  application: string; jobName: string; runId: string; workItemId: string; attemptId: string;
}
const labels = { UNKNOWN: '采集情况未知', RECEIVING: '尚未收到结束记录', ENDED: '采集范围已结束', EXPIRED: '日志已过期' };

/** 每次只保留一页正文；关闭或切换执行对象后，迟到响应不能覆盖当前查看内容。 */
export function AttemptLogs(props: Props) {
  const [open, setOpen] = useState(false);
  const [page, setPage] = useState<LogPage | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string>();
  const request = useRef(0);
  useEffect(() => () => { request.current++; }, [props.application, props.attemptId]);

  async function load(after = 0) {
    const ticket = ++request.current;
    setLoading(true); setError(undefined);
    try {
      if (!Number.isSafeInteger(after) || after < 0) throw new Error('日志序号超出网页可安全读取范围。');
      const result = await api<LogPage>(`/management/v1/applications/${segment(props.application)}/attempt-logs/${segment(props.attemptId)}?afterSequence=${after}&limit=50`);
      requireOwner(result?.application === props.application && result.jobName === props.jobName && result.runId === props.runId
        && result.workItemId === props.workItemId && result.attemptId === props.attemptId);
      const counts = [result.lastSequence, result.receivedCount, result.droppedCount, result.truncatedCount, result.nextAfterSequence];
      if (!Object.hasOwn(labels, result.state) || !counts.every(n => Number.isSafeInteger(n) && n >= 0)
        || !Array.isArray(result.events) || result.events.length > 50 || typeof result.hasMore !== 'boolean'
        || typeof result.limited !== 'boolean') throw new Error('日志响应不完整或序号超出网页读取范围。');
      let previous = after;
      for (const event of result.events) {
        if (!Number.isSafeInteger(event.sequence) || event.sequence <= previous || event.sequence > result.lastSequence
          || typeof event.message !== 'string' || typeof event.logger !== 'string' || typeof event.time !== 'string'
          || !['TRACE', 'DEBUG', 'INFO', 'WARN', 'ERROR'].includes(event.level) || typeof event.truncated !== 'boolean') {
          throw new Error('日志事件格式或顺序不受支持。');
        }
        previous = event.sequence;
      }
      if (result.nextAfterSequence < previous || (result.hasMore && result.nextAfterSequence <= after)) throw new Error('日志分页无法继续。');
      if (request.current === ticket) setPage(result);
    } catch (failure) {
      if (request.current === ticket) setError(errorMessage(failure));
    } finally {
      if (request.current === ticket) setLoading(false);
    }
  }

  function show() { setOpen(true); setPage(null); void load(); }
  function close() { request.current++; setOpen(false); setLoading(false); }
  return <>
    <Button size="small" data-action="view-attempt-logs" onClick={show}>查看日志</Button>
    <Drawer title="执行日志" open={open} onClose={close} size="large" destroyOnHidden>
      <p className="mono log-identity">{props.attemptId}</p>
      <p className="help">仅展示本次执行已采集的日志副本。日志结束不代表业务成功；未接入的日志与未关联的异步工作可能不在其中。</p>
      <Space wrap><Button onClick={() => void load()} loading={loading}>从头刷新</Button>
        <Button onClick={() => page && void load(page.nextAfterSequence)} disabled={!page?.hasMore || loading}>下一页日志</Button>
      </Space>
      {error && <Alert className="log-notice" type="error" title={error} description="查询失败，不能据此判断没有日志。已显示的正文可能不是最新状态。" showIcon />}
      {page && <>
        <div className="log-notice"><Tag>{labels[page.state]}</Tag><span>保留至 {new Date(page.expiresAt).toLocaleString()}</span></div>
        <p className="help">已收录 {page.receivedCount} 条 · 已知缺失 {page.droppedCount} 条 · 截断 {page.truncatedCount} 条</p>
        {(page.limited || page.droppedCount > 0 || page.truncatedCount > 0) && <Alert type="warning" showIcon
          title={page.limited ? '日志达到保留限额' : '日志存在缺失或截断'}
          description="缺失数量只包含已知的序号范围，进程异常退出等情况还可能造成无法计数的丢失。" />}
        {(page.state === 'UNKNOWN' || page.state === 'RECEIVING') && <Alert className="log-notice" type="info" showIcon
          title={page.state === 'UNKNOWN' ? '尚未收到采集记录' : '未确认采集已经结束'}
          description="可能尚未上报、未启用采集或通信中断；这不是业务执行状态。" />}
        {page.events.map(event => <section className="log-event" key={event.sequence}>
          <div className="log-event-heading"><span>#{event.sequence} · {new Date(event.time).toLocaleString()}</span><Tag>{event.level}</Tag>{event.truncated && <Tag color="warning">已截断</Tag>}</div>
          <div className="mono log-logger">{event.logger}</div><pre>{event.message}</pre>
        </section>)}
        {!page.events.length && <p className="muted">{page.state === 'EXPIRED' ? '已超过保留期限，不再提供正文。' : '本页没有已收录的日志正文。'}</p>}
      </>}
    </Drawer>
  </>;
}
