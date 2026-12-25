import { useState } from 'react';
import { Alert, Button, Drawer } from 'antd';
import { runPath } from './api';
import Listing, { Status, Time, useQuery } from './Listing';
import AttemptLogs from './AttemptLogs';
import type { ShardView, TaskAttempt, WindJobRunView } from './types';

export const triggerTypes = { MANUAL: '手动触发', RERUN: '重跑', SCHEDULED: '计划触发' };

function Attempts({ path, index }: { path: string; index: number }) {
  const [attempt, setAttempt] = useState<TaskAttempt>();
  return <>
    <Listing<TaskAttempt> key={path} title={'分片 ' + index + ' · 尝试记录'} path={path}
      columns={['代次', 'Worker', '状态', '开始 / 结束', '错误摘要', '操作']} empty="该分片暂未被领取。"
      row={item => <tr key={item.attemptEpoch}>
        <td>#{item.attemptEpoch}</td><td><code>{item.workerId}</code></td>
        <td><Status value={item.status} /></td>
        <td><Time value={item.startedAt} /><small><Time value={item.completedAt} /></small></td>
        <td>{item.errorMessage || '—'}</td>
        <td><Button type="link" onClick={() => setAttempt(item)}>执行日志</Button></td>
      </tr>} />
    {attempt && <AttemptLogs path={path} attempt={attempt} onClose={() => setAttempt(undefined)} />}
  </>;
}

interface Props {
  appCode: string;
  runId: string;
  onClose: () => void;
}

export default function RunPanel({ appCode, runId, onClose }: Props) {
  const base = runPath(appCode, runId);
  const { data: run, loading, error, refresh } = useQuery<WindJobRunView>(base);
  const [index, setIndex] = useState<number>();
  const [revision, setRevision] = useState(0);

  return <Drawer title="运行详情" open onClose={onClose} size="min(1020px, 96vw)">
    <div className="toolbar">
      <div><h2>{run?.jobCode}</h2><code>{runId}</code></div>
      <Button loading={loading} onClick={() => { refresh(); setRevision(n => n + 1); }}>刷新详情</Button>
    </div>
    {error && <Alert type="error" title={error} />}
    {run && <>
      <dl className="facts">
        <div><dt>运行状态</dt><dd><Status value={run.status} /> {run.cancelRequested && '已请求取消'}</dd></div>
        <div><dt>触发来源</dt><dd>{triggerTypes[run.triggerType]}</dd></div>
        <div><dt>计划时间</dt><dd><Time value={run.scheduledAt} /></dd></div>
        <div><dt>完成时间</dt><dd><Time value={run.completedAt} /></dd></div>
      </dl>
      {run.sourceRunId && <p>重跑来源 <code>{run.sourceRunId}</code></p>}
      <details><summary>本次运行参数</summary><pre>{JSON.stringify(run.parameters, null, 2)}</pre></details>
    </>}
    <Listing<ShardView> refreshKey={revision} title="分片明细" path={base + '/shards'}
      columns={['分片 / 总数', '状态', '可领取时间', '持有者 / 到期时间', '失败 / 转移', '操作']} empty="本次运行没有分片。"
      row={shard => <tr key={shard.shardIndex} className={index === shard.shardIndex ? 'active' : ''}>
        <td>#{shard.shardIndex} / {shard.shardTotal}<small>{shard.shardParameter}</small></td>
        <td><Status value={shard.status} /></td>
        <td><Time value={shard.availableAt} /></td>
        <td><code>{shard.leaseOwner ?? '—'}</code><small><Time value={shard.leaseExpireAt} /></small>
          {shard.targetWorkerId && <small>定向 · {shard.targetWorkerId}</small>}</td>
        <td>{shard.failureCount} / {shard.failoverCount}</td>
        <td><Button type="link" onClick={() => setIndex(shard.shardIndex)}>尝试记录 ({shard.attemptEpoch})</Button></td>
      </tr>} />
    {index !== undefined && <Drawer title="尝试记录" open size="min(900px, 95vw)" onClose={() => setIndex(undefined)}>
      <Attempts index={index} path={base + '/shards/' + index + '/attempts'} />
    </Drawer>}
  </Drawer>;
}
