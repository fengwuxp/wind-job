import { useEffect, useState } from 'react';
import type { ReactNode } from 'react';
import { Alert, Button } from 'antd';
import { api, errorMessage } from './api';
import type { Page, AttemptStatus, ShardStatus } from './types';

interface Result<T> { path: string; data?: T; error?: string }

export function useQuery<T>(path: string, refreshKey = 0) {
  const [result, setResult] = useState<Result<T>>();
  const [revision, setRevision] = useState(0);
  useEffect(() => {
    const controller = new AbortController();
    setResult(undefined);
    api<T>(path, 'GET', undefined, controller.signal).then(data => {
      if (!controller.signal.aborted) setResult({ path, data });
    }).catch(error => {
      if (!controller.signal.aborted) setResult({ path, error: errorMessage(error) });
    });
    return () => controller.abort();
  }, [path, revision, refreshKey]);
  const current = result?.path === path ? result : undefined;
  return { ...current, loading: current === undefined, refresh: () => setRevision(n => n + 1) };
}

const dateTime = new Intl.DateTimeFormat('zh-CN', {
  year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false,
});

export function Time({ value }: { value: string | null }) {
  if (!value) return <span className="muted">—</span>;
  const stamp = Date.parse(value);
  return <time dateTime={value} title={value}>{Number.isFinite(stamp) ? dateTime.format(stamp) : '时间无效'}</time>;
}

const statuses = {
  RUNNING: '运行中', PENDING: '待领取', FAILED: '失败', SUCCEEDED: '成功', CANCELLED: '已取消',
  WORKER_SHUTDOWN: '停机归还', LOST: '结果未知', TIMED_OUT: '执行超时', ENABLED: '已启用', DISABLED: '已停用',
};

export function Status({ value }: { value: AttemptStatus | ShardStatus | 'ENABLED' | 'DISABLED' }) {
  return <span className={'status ' + value} title={value}>{statuses[value]}</span>;
}

interface ListingProps<T> {
  path: string;
  title: string;
  columns: string[];
  empty: string;
  refreshKey?: number;
  actions?: ReactNode;
  row: (item: T, index: number) => ReactNode;
}

export default function Listing<T>({ path, title, columns, empty, actions, row, refreshKey }: ListingProps<T>) {
  const [paging, setPaging] = useState({ path, page: 1 });
  const page = paging.path === path ? paging.page : 1;
  const setPage = (next: number) => setPaging({ path, page: next });
  const query = path + (path.includes('?') ? '&' : '?') + new URLSearchParams({ page: String(page), size: '20' });
  const { data, loading, error, refresh } = useQuery<Page<T>>(query, refreshKey);
  const pages = data ? Math.max(1, Math.ceil(data.total / data.size)) : page;
  useEffect(() => {
    if (page > pages) setPage(pages);
  }, [page, pages]);

  return <section className="listing" aria-busy={loading}>
    <div className="toolbar">
      <h2>{title}{data && <span className="count">{data.total}</span>}</h2>
      <div className="actions">
        {actions}
        <Button onClick={refresh} loading={loading} aria-label={'刷新' + title}>刷新</Button>
      </div>
    </div>
    {error && <Alert type="error" showIcon title={error} />}
    {loading && <div className="loading" role="status">正在读取{title}…</div>}
    {data && <>
      <div className="table-wrap">
        <table>
          <thead><tr>{columns.map(name => <th key={name} scope="col">{name}</th>)}</tr></thead>
          <tbody>{data.items.map(row)}</tbody>
        </table>
      </div>
      {!data.items.length && <div className="empty">
        <svg viewBox="0 0 92 60" fill="none" aria-hidden="true">
          <ellipse cx="46" cy="50" rx="39" ry="6" fill="#ecf0fa" />
          <rect x="21" y="7" width="50" height="42" rx="6" fill="white" stroke="#a4b6dc" strokeWidth="2" />
          <path d="M22 18h48M31 27h16m-16 7h10" stroke="#a4b6dc" strokeWidth="2" strokeLinecap="round" />
          <circle cx="64" cy="39" r="13" fill="#e5edff" stroke="#557fdc" strokeWidth="2" />
          <path d="M64 32v7l5 3" stroke="#557fdc" strokeWidth="2" strokeLinecap="round" />
        </svg>
        <p>{empty}</p>
      </div>}
      {pages > 1 && <div className="pages">
        <span>第 {page} / {pages} 页</span>
        <Button disabled={page <= 1} onClick={() => setPage(page - 1)}>上一页</Button>
        <Button disabled={page >= pages} onClick={() => setPage(page + 1)}>下一页</Button>
      </div>}
    </>}
  </section>;
}
