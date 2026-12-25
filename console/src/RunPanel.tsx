import { useState } from 'react';
import { Alert, Button, Drawer } from 'antd';
import { runPath } from './api';
import Listing, { Status, Time, useQuery } from './Listing';
import AttemptLogs from './AttemptLogs';
import type { ShardView, TaskAttempt, WindJobRunView } from './types';

export const triggerTypes = { MANUAL: '手动触发', RERUN: '故障重跑', SCHEDULED: '计划触发' };

function Attempts({
  path,
  index,
  traceUrlTemplate,
}: {
  path: string;
  index: number;
  traceUrlTemplate: string | null;
}) {
  const [attempt, setAttempt] = useState<TaskAttempt>();
  return (
    <>
      <Listing<TaskAttempt>
        key={path}
        title={'分片 #' + index + ' · 尝试记录'}
        path={path}
        columns={['尝试代次', '执行节点', '状态', '开始 / 结束时间', '追踪号 / 错误摘要', '操作']}
        empty="该分片暂未被任何 Worker 领取。"
        row={item => (
          <tr key={item.attemptEpoch}>
            <td className="tabular">#{item.attemptEpoch}</td>
            <td>
              <code className="code-id" title={item.workerId}>
                {item.workerId}
              </code>
            </td>
            <td>
              <Status value={item.status} />
            </td>
            <td>
              <Time value={item.startedAt} />
              <small>
                <Time value={item.completedAt} />
              </small>
            </td>
            <td>
              <code className="code-id" title={item.traceId}>
                {item.traceId}
              </code>
              {item.errorMessage && <small>{item.errorMessage}</small>}
            </td>
            <td>
              <Button type="link" onClick={() => setAttempt(item)}>
                执行日志
              </Button>
            </td>
          </tr>
        )}
      />
      {attempt && (
        <AttemptLogs
          path={path}
          attempt={attempt}
          traceUrlTemplate={traceUrlTemplate}
          onClose={() => setAttempt(undefined)}
        />
      )}
    </>
  );
}

interface Props {
  namespace: string;
  appCode: string;
  runId: string;
  traceUrlTemplate: string | null;
  onClose: () => void;
}

export default function RunPanel({ namespace, appCode, runId, traceUrlTemplate, onClose }: Props) {
  const base = runPath(namespace, appCode, runId);
  const { data: run, loading, error, refresh } = useQuery<WindJobRunView>(base);
  const [index, setIndex] = useState<number>();
  const [revision, setRevision] = useState(0);

  return (
    <Drawer
      title="运行详情与分片下钻"
      open
      onClose={onClose}
      size="large"
      styles={{ wrapper: { width: 'min(1080px, 96vw)' } }}
    >
      <div className="toolbar">
        <div>
          <h2>
            {run?.jobName || run?.jobCode || '加载中…'}
            {run && run.jobName !== run.jobCode && (
              <span style={{ marginLeft: 8, fontWeight: 400 }}>
                <code className="code-id">{run.jobCode}</code>
              </span>
            )}
          </h2>
          <small>
            命名空间 <code>{namespace}</code> · 应用 <code>{appCode}</code> · 运行号 <code>{runId}</code>
          </small>
        </div>
        <Button
          loading={loading}
          onClick={() => {
            refresh();
            setRevision(n => n + 1);
          }}
        >
          刷新详情
        </Button>
      </div>
      {error && <Alert type="error" showIcon title={error} />}
      {run && (
        <>
          <dl className="facts">
            <div>
              <dt>聚合状态</dt>
              <dd>
                <Status value={run.status} /> {run.cancelRequested && <span className="muted">（已请求取消）</span>}
              </dd>
            </div>
            <div>
              <dt>触发来源</dt>
              <dd>{triggerTypes[run.triggerType]}</dd>
            </div>
            <div>
              <dt>计划时间窗</dt>
              <dd>
                <Time value={run.scheduledAt} />
              </dd>
            </div>
            <div>
              <dt>完成时间</dt>
              <dd>
                <Time value={run.completedAt} />
              </dd>
            </div>
          </dl>
          {run.sourceRunId && (
            <p className="note">
              重跑关联源运行：<code>{run.sourceRunId}</code>
            </p>
          )}
          <details>
            <summary>查看本次运行冻结参数快照</summary>
            <pre>{JSON.stringify(run.parameters, null, 2)}</pre>
          </details>
        </>
      )}
      <Listing<ShardView>
        refreshKey={revision}
        title="分片明细"
        path={base + '/shards'}
        columns={['分片 / 总数', '状态', '最早可领时间', '租约持有节点 / 到期', '失败 / 转移次数', '操作']}
        empty="本次运行没有分片记录。"
        row={shard => (
          <tr key={shard.shardIndex} className={index === shard.shardIndex ? 'active' : ''}>
            <td className="tabular">
              <strong>
                #{shard.shardIndex} / {shard.shardTotal}
              </strong>
              {shard.shardParameter && (
                <small>
                  参数 <code>{shard.shardParameter}</code>
                </small>
              )}
            </td>
            <td>
              <Status value={shard.status} />
            </td>
            <td>
              <Time value={shard.availableAt} />
            </td>
            <td>
              {shard.leaseOwner ? (
                <code className="code-id" title={shard.leaseOwner}>
                  {shard.leaseOwner}
                </code>
              ) : (
                <span className="muted">—</span>
              )}
              <small>
                <Time value={shard.leaseExpireAt} />
              </small>
              {shard.targetWorkerId && (
                <small>
                  广播目标 · <code>{shard.targetWorkerId}</code>
                </small>
              )}
            </td>
            <td className="tabular">
              {shard.failureCount} / {shard.failoverCount}
            </td>
            <td>
              <Button type="link" onClick={() => setIndex(shard.shardIndex)}>
                尝试记录 ({shard.attemptEpoch})
              </Button>
            </td>
          </tr>
        )}
      />
      {index !== undefined && (
        <Drawer
          title={'分片 #' + index + ' · 尝试记录'}
          open
          size="large"
          styles={{ wrapper: { width: 'min(960px, 95vw)' } }}
          onClose={() => setIndex(undefined)}
        >
          <Attempts
            index={index}
            path={base + '/shards/' + index + '/attempts'}
            traceUrlTemplate={traceUrlTemplate}
          />
        </Drawer>
      )}
    </Drawer>
  );
}
