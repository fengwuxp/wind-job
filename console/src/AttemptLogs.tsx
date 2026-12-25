import { useState } from 'react';
import { Alert, Button, Drawer } from 'antd';
import { useQuery } from './Listing';
import type { TaskAttempt } from './types';

interface Props {
  path: string;
  attempt: TaskAttempt;
  traceUrlTemplate: string | null;
  onClose: () => void;
}

function classifyLogLine(line: string): string {
  if (/\bERROR\b|Exception|Error:|Caused by:|^\tat\s/.test(line)) {
    return 'log-line log-error';
  }
  if (/\bWARN\b/.test(line)) {
    return 'log-line log-warn';
  }
  return 'log-line';
}

export default function AttemptLogs({ path, attempt, traceUrlTemplate, onClose }: Props) {
  const { data, loading, error, refresh } = useQuery<string[]>(path + '/' + attempt.attemptEpoch + '/logs');
  const [copied, setCopied] = useState(false);

  const traceUrl = traceUrlTemplate
    ? traceUrlTemplate.replaceAll('{traceId}', encodeURIComponent(attempt.traceId))
    : null;

  async function copyTraceId() {
    try {
      await navigator.clipboard.writeText(attempt.traceId);
      setCopied(true);
      setTimeout(() => setCopied(false), 1800);
    } catch {
      // 剪贴板权限受限时保留原文本供手动选择
    }
  }

  return (
    <Drawer
      title="分片尝试执行日志"
      open
      onClose={onClose}
      size="large"
      styles={{ wrapper: { width: 'min(840px, 94vw)' } }}
    >
      <div className="toolbar">
        <h3>
          分片 #{attempt.shardIndex} · 第 {attempt.attemptEpoch} 次尝试（节点 <code>{attempt.workerId}</code>）
        </h3>
        <Button onClick={refresh} loading={loading}>
          刷新日志
        </Button>
      </div>
      <div className="identity">
        <span>
          链路追踪号 <code>{attempt.traceId}</code>
        </span>
        <div className="actions">
          <Button size="small" onClick={copyTraceId} aria-label="复制链路追踪号">
            {copied ? '✓ 已复制' : '复制追踪号'}
          </Button>
          {traceUrl && (
            <Button
              size="small"
              type="primary"
              href={traceUrl}
              target="_blank"
              rel="noopener noreferrer"
            >
              跳转链路追踪 ↗
            </Button>
          )}
        </div>
      </div>
      <p className="note">
        展示 Worker 采集上报的增量日志（启用 <code>wind-logging</code> 时敏感参数已自动脱敏；单次尝试上限 1,000 行 / 64 KiB）。
      </p>
      {error && <Alert type="error" showIcon title={error} />}
      {data &&
        (data.length ? (
          <div className="logs-terminal" role="log" aria-label="尝试执行日志输出">
            {data.map((line, idx) => (
              <div key={idx} className={classifyLogLine(line)}>
                {line}
              </div>
            ))}
          </div>
        ) : (
          <div className="empty">
            <p>本次尝试暂无已上报日志（或宿主已关闭远程日志采集）。</p>
          </div>
        ))}
    </Drawer>
  );
}
