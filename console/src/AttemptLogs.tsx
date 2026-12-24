import { Alert, Button, Drawer } from 'antd';
import { useQuery } from './Listing';
import type { TaskAttempt } from './types';

interface Props {
  path: string;
  attempt: TaskAttempt;
  onClose: () => void;
}

export default function AttemptLogs({ path, attempt, onClose }: Props) {
  const { data, loading, error, refresh } = useQuery<string[]>(path + '/' + attempt.attemptEpoch + '/logs');
  return <Drawer title="执行日志" open onClose={onClose} size="min(720px, 94vw)">
    <div className="toolbar">
      <h3>分片 {attempt.shardIndex} · 第 {attempt.attemptEpoch} 次尝试</h3>
      <Button onClick={refresh} loading={loading}>刷新日志</Button>
    </div>
    <p className="identity">追踪号 <code>{attempt.traceId}</code></p>
    <p className="note">仅展示服务端留存的日志。单次尝试最多 1,000 行、64 KiB。</p>
    {error && <Alert type="error" title={error} />}
    {data && (data.length ? <pre className="logs">{data.join('\n')}</pre> : <p>暂无已采集日志。</p>)}
  </Drawer>;
}
