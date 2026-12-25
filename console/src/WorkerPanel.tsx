import Listing, { Time } from './Listing';
import type { WorkerNode } from './types';

export default function WorkerPanel({ path }: { path: string }) {
  return (
    <Listing<WorkerNode>
      path={path}
      title="在线 Worker 节点"
      empty="当前命名空间与应用下暂无在线的 Worker 节点。"
      columns={['节点标识 (Worker ID)', '并发分片容量', '已注册任务处理器', '最近心跳时间']}
      row={node => (
        <tr key={node.workerId}>
          <td>
            <code className="code-id" title={node.workerId}>
              {node.workerId}
            </code>
          </td>
          <td className="tabular">{node.capacity}</td>
          <td>
            <div className="handlers">
              {node.handlers.map(name => (
                <code key={name} title={name}>
                  {name}
                </code>
              ))}
            </div>
          </td>
          <td>
            <Time value={node.lastHeartbeatAt} />
          </td>
        </tr>
      )}
    />
  );
}
