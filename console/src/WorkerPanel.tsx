import Listing, { Time } from './Listing';
import type { WorkerNode } from './types';

export default function WorkerPanel({ path }: { path: string }) {
  return <Listing<WorkerNode> path={path} title="在线节点" empty="当前应用没有在线的 Worker。"
    columns={['Worker 标识', '并发容量', '已注册处理器', '最近心跳']}
    row={node => <tr key={node.workerId}>
      <td><code>{node.workerId}</code></td><td>{node.capacity}</td>
      <td><div className="handlers">{node.handlers.map(name => <code key={name}>{name}</code>)}</div></td>
      <td><Time value={node.lastHeartbeatAt} /></td>
    </tr>} />;
}
