import { useEffect, useState } from 'react';
import type { ReactNode } from 'react';
import { Alert, Button } from 'antd';
import { api, errorMessage } from './api';
import type { AttemptStatus, Page, ShardStatus } from './types';

interface Result<T> {
  path: string;
  data?: T;
  error?: string;
}

export function useQuery<T>(path: string, refreshKey = 0) {
  const [result, setResult] = useState<Result<T>>();
  const [revision, setRevision] = useState(0);
  useEffect(() => {
    if (!path) return;
    const controller = new AbortController();
    setResult(undefined);
    api<T>(path, 'GET', undefined, controller.signal)
      .then(data => {
        if (!controller.signal.aborted) setResult({ path, data });
      })
      .catch(error => {
        if (!controller.signal.aborted) setResult({ path, error: errorMessage(error) });
      });
    return () => controller.abort();
  }, [path, revision, refreshKey]);
  const current = result?.path === path ? result : undefined;
  return { ...current, loading: Boolean(path) && current === undefined, refresh: () => setRevision(n => n + 1) };
}

export function useDebouncedValue<T>(value: T, delayMillis = 240): T {
  const [debounced, setDebounced] = useState(value);
  useEffect(() => {
    const timer = setTimeout(() => setDebounced(value), delayMillis);
    return () => clearTimeout(timer);
  }, [value, delayMillis]);
  return debounced;
}

const dateTime = new Intl.DateTimeFormat('zh-CN', {
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hour12: false,
});

export function Time({ value }: { value: string | null }) {
  if (!value) return <span className="muted">—</span>;
  const stamp = Date.parse(value);
  return (
    <time dateTime={value} title={value}>
      {Number.isFinite(stamp) ? dateTime.format(stamp) : '时间无效'}
    </time>
  );
}

type StatusKey = AttemptStatus | ShardStatus | 'ENABLED' | 'DISABLED';

const statusMeta: Record<StatusKey, { label: string; glyph: string }> = {
  RUNNING: { label: '运行中', glyph: '◉' },
  PENDING: { label: '待领取', glyph: '◎' },
  FAILED: { label: '失败', glyph: '◆' },
  SUCCEEDED: { label: '成功', glyph: '●' },
  CANCELLED: { label: '已取消', glyph: '○' },
  WORKER_SHUTDOWN: { label: '停机归还', glyph: '◎' },
  LOST: { label: '结果未知', glyph: '▲' },
  TIMED_OUT: { label: '执行超时', glyph: '◆' },
  ENABLED: { label: '已启用', glyph: '●' },
  DISABLED: { label: '已停用', glyph: '○' },
};

export function Status({ value }: { value: StatusKey }) {
  const meta = statusMeta[value] ?? { label: value, glyph: '•' };
  return (
    <span className={'status ' + value} title={value}>
      <span className="status-glyph" aria-hidden="true">{meta.glyph}</span>
      {meta.label}
    </span>
  );
}

interface ListingProps<T> {
  path: string;
  title: string;
  subtitle?: ReactNode;
  columns: string[];
  empty: string;
  emptyAction?: ReactNode;
  refreshKey?: number;
  actions?: ReactNode;
  row: (item: T, index: number) => ReactNode;
}

export default function Listing<T>({
  path,
  title,
  subtitle,
  columns,
  empty,
  emptyAction,
  actions,
  row,
  refreshKey,
}: ListingProps<T>) {
  const [paging, setPaging] = useState({ path, page: 1 });
  const page = paging.path === path ? paging.page : 1;
  const setPage = (next: number) => setPaging({ path, page: next });
  const query = path + (path.includes('?') ? '&' : '?') + new URLSearchParams({ page: String(page), size: '20' });
  const { data, loading, error, refresh } = useQuery<Page<T>>(query, refreshKey);
  const pages = data ? Math.max(1, Math.ceil(data.total / data.size)) : page;

  useEffect(() => {
    if (page > pages) setPage(pages);
  }, [page, pages]);

  return (
    <section className="listing" aria-busy={loading}>
      <div className="toolbar">
        <div className="toolbar-title-group">
          <h2>
            {title}
            {data && <span className="count">{data.total}</span>}
          </h2>
          {subtitle}
        </div>
        <div className="actions">
          {actions}
          <Button onClick={refresh} loading={loading} aria-label={'刷新' + title}>
            刷新
          </Button>
        </div>
      </div>
      {error && <Alert type="error" showIcon title={error} />}
      {loading && (
        <div className="loading" role="status">
          正在读取{title}…
        </div>
      )}
      {data && (
        <>
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  {columns.map(name => (
                    <th key={name} scope="col">
                      {name}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>{data.items.map(row)}</tbody>
            </table>
          </div>
          {!data.items.length && (
            <div className="empty">
              <svg viewBox="0 0 96 64" fill="none" aria-hidden="true">
                <ellipse cx="48" cy="54" rx="38" ry="5.5" fill="#E8EEF5" />
                <circle cx="48" cy="27" r="20" stroke="#9DB8C9" strokeWidth="1.6" strokeDasharray="48 8" />
                <ellipse cx="48" cy="27" rx="20" ry="8.5" stroke="#D49B38" strokeOpacity="0.55" strokeWidth="1.3" transform="rotate(-22 48 27)" />
                <path d="M38 22L43 31L54 32L58 23L38 22Z" stroke="#175B78" strokeWidth="1.5" strokeLinejoin="round" />
                <circle cx="43" cy="31" r="2.6" fill="#B87A19" />
                <circle cx="54" cy="32" r="2.6" fill="#B87A19" />
                <circle cx="38" cy="22" r="2" fill="#175B78" />
                <circle cx="58" cy="23" r="2" fill="#175B78" />
              </svg>
              <p>{empty}</p>
              {emptyAction && <div className="empty-actions">{emptyAction}</div>}
            </div>
          )}
          {pages > 1 && (
            <div className="pages">
              <span>
                第 {page} / {pages} 页（共 {data.total} 条）
              </span>
              <Button disabled={page <= 1} onClick={() => setPage(page - 1)}>
                上一页
              </Button>
              <Button disabled={page >= pages} onClick={() => setPage(page + 1)}>
                下一页
              </Button>
            </div>
          )}
        </>
      )}
    </section>
  );
}
