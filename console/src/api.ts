import type { Command, Job, Run, Shard } from './types';

export const PAGE_SIZE = 20;
export const STORAGE_KEY = 'wind.tianshu.pending.v1';
export class ApiError extends Error {
  constructor(message: string, readonly code?: string, readonly status?: number, readonly uncertain = false) {
    super(message);
  }
}

export function errorMessage(error: unknown): string {
  const messages: Record<string, string> = {
    STATE_CONFLICT: '状态、版本或核实依据不符合当前条件，请读取当前事实并核对后重新操作。',
    REQUEST_CONFLICT: '请求内容冲突或不符合约束，请核对配置与参数。',
    NOT_FOUND: '对象不存在或不属于当前应用，请刷新列表。',
    UNAVAILABLE: '调度服务暂不可用。', ACCESS_DENIED: '操作被服务端拒绝。',
    EXECUTION_EXPIRED: '执行授权已失效，请刷新运行事实。',
  };
  if (error instanceof ApiError && error.code && messages[error.code]) return messages[error.code];
  return error instanceof Error ? error.message : '请求失败，请稍后重试。';
}

export async function api<T>(path: string, method = 'GET', body?: unknown): Promise<T> {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 15000);
  try {
    const response = await fetch(path, { method, signal: controller.signal, cache: 'no-store',
      headers: { Accept: 'application/json', ...(body !== undefined ? { 'Content-Type': 'application/json' } : {}) },
      body: body !== undefined ? JSON.stringify(body) : undefined });
    let payload;
    try { payload = await response.json(); }
    catch { throw new ApiError('服务返回了无法识别的响应。', undefined, response.status, true); }
    if (!response.ok) throw new ApiError(`请求失败（HTTP ${response.status}）`, payload?.error, response.status,
      response.status >= 500 || response.status === 408);
    if (!payload || payload.version !== 1 || !Object.hasOwn(payload, 'result')) {
      throw new ApiError('服务响应版本或内容不受支持。', undefined, response.status, true);
    }
    return payload.result as T;
  } catch (error) {
    if (error instanceof TypeError || (error instanceof Error && error.name === 'AbortError')) {
      throw new ApiError('网络中断或请求超时。', undefined, undefined, true);
    }
    throw error;
  } finally { clearTimeout(timeout); }
}

export function segment(value: string): string {
  if (value === '.' || value === '..') throw new Error('网页路径不支持单独的 . 或 .. 标识，请使用 Java 管理入口。');
  return encodeURIComponent(value);
}
export const rootPath = (application: string) => `/management/v1/applications/${segment(application)}/jobs`;
export const jobPath = (application: string, name: string) => `${rootPath(application)}/${segment(name)}`;
export function safeVersion(value: number): number {
  if (!Number.isSafeInteger(value) || value < 1) throw new Error('版本号超出网页可安全处理范围，请使用 Java 管理入口。');
  return value;
}
export function pageQuery(cursorKey?: string, cursor?: string | number | null, limit = PAGE_SIZE): string {
  const query = new URLSearchParams({ limit: String(limit) });
  if (cursorKey && cursor != null) {
    if (typeof cursor === 'number' && (!Number.isSafeInteger(cursor) || cursor < 0)) {
      throw new Error('分页序号超出网页可安全处理范围，请使用 Java 管理入口。');
    }
    query.set(cursorKey, String(cursor));
  }
  return `?${query.toString().replace(/\+/g, '%20')}`;
}
export function requestId(): string {
  if (typeof crypto.randomUUID === 'function') return crypto.randomUUID();
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  bytes[6] = (bytes[6] & 15) | 64;
  bytes[8] = (bytes[8] & 63) | 128;
  const hex = Array.from(bytes, value => value.toString(16).padStart(2, '0')).join('');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}
export function ownedJob(value: Job | null | undefined, application: string, name?: string): boolean {
  return value?.key?.application === application && (name === undefined || value.key.name === name);
}
export function ownedRun(value: Run | null | undefined, application: string, name: string, id?: string): boolean {
  return value?.jobKey?.application === application && value.jobKey.name === name && (id === undefined || value.runId === id);
}
export function ownedShard(value: Shard | null | undefined, runId: string, id: string): boolean {
  return value?.runId === runId && value.workItemId === id;
}
export const shardPath = (application: string, name: string, runId: string, workItemId: string) =>
  `${jobPath(application, name)}/runs/${segment(runId)}/shards/${segment(workItemId)}`;
export function requireOwner(valid: boolean): void {
  if (!valid) throw new Error('服务响应与当前查询对象不一致，已拒绝显示。');
}
export function commandEndpoint(command: Command): string {
  const base = jobPath(command.application, command.name);
  if (command.kind === 'create') return rootPath(command.application);
  if (command.kind === 'edit') return `${base}/configuration`;
  if (command.kind === 'trigger') return `${base}/runs`;
  if (command.kind === 'rerun') return `${base}/runs/${segment(command.runId!)}/reruns`;
  if (command.kind === 'state') return `${base}/state-changes`;
  if (command.kind === 'resolve') return `${shardPath(command.application, command.name, command.runId!, command.workItemId!)}/resolutions`;
  return `${base}/runs/${segment(command.runId!)}/cancellations`;
}
const object = (value: unknown): value is Record<string, unknown> => typeof value === 'object' && value !== null && !Array.isArray(value);
const identity = (value: unknown): value is string => typeof value === 'string' && value.trim().length > 0 && value.length <= 256 && value !== '.' && value !== '..';
export function validPending(value: unknown): value is Command {
  if (!object(value) || value.schema !== 1 || !['create', 'edit', 'trigger', 'state', 'cancel', 'resolve', 'rerun'].includes(String(value.kind))) return false;
  if (![value.application, value.name, value.label].every(identity) || !object(value.body)) return false;
  const body = value.body;
  if (['cancel', 'resolve', 'rerun'].includes(String(value.kind)) && !identity(value.runId)) return false;
  if (value.kind !== 'create' && !identity(body.requestId)) return false;
  if (['edit', 'state', 'cancel', 'resolve'].includes(String(value.kind))) {
    if (!Number.isSafeInteger(body.expectedVersion) || Number(body.expectedVersion) < 1) return false;
    if (![body.operatorId, body.reason].every(v => typeof v === 'string' && v.trim().length > 0)) return false;
  }
  if (value.kind === 'resolve') {
    if (!identity(value.workItemId) || !identity(body.operatorId)) return false;
    if (!['CONFIRM_SUCCEEDED', 'CONFIRM_FAILED', 'CONFIRM_EXECUTION_SAFE', 'RETRY', 'ABANDON'].includes(String(body.action))) return false;
    if (typeof body.evidence !== 'string' || !body.evidence.trim()) return false;
    const fields = ['expectedVersion', 'requestId', 'action', 'reason', 'evidence', 'operatorId'];
    if (Object.keys(body).length !== fields.length || !fields.every(field => Object.hasOwn(body, field))) return false;
  }
  if (value.kind === 'rerun') {
    if (!Number.isSafeInteger(body.expectedDefinitionVersion) || Number(body.expectedDefinitionVersion) < 1) return false;
    if (!identity(body.operatorId) || typeof body.reason !== 'string' || !body.reason.trim()) return false;
    if (!object(body.sourceShardVersions)) return false;
    const shards = Object.entries(body.sourceShardVersions);
    if (shards.length < 1 || shards.length > 1024) return false;
    for (const [index, version] of shards) {
      if (!/^(0|[1-9]\d*)$/.test(index) || Number(index) > 2147483647) return false;
      if (!Number.isSafeInteger(version) || Number(version) < 1) return false;
    }
    const fields = ['expectedDefinitionVersion', 'sourceShardVersions', 'requestId', 'operatorId', 'reason'];
    if (Object.keys(body).length !== fields.length || !fields.every(field => Object.hasOwn(body, field))) return false;
    if (new TextEncoder().encode(JSON.stringify(body)).length > 1024 * 1024) return false;
  }
  if (value.kind === 'trigger' && body.parameters !== null && typeof body.parameters !== 'string') return false;
  if (value.kind === 'state' && !['ENABLED', 'PAUSED', 'RETIRED'].includes(String(body.nextState))) return false;
  if (value.kind === 'create' && (body.name !== value.name || !['ENABLED', 'PAUSED'].includes(String(body.initialState)))) return false;
  if (['create', 'edit'].includes(String(value.kind)) && !object(body.spec)) return false;
  return JSON.stringify(value).length <= 1024 * 1024;
}
export function readPending(): { pending: Command | null; invalid: boolean } {
  try {
    const stored = sessionStorage.getItem(STORAGE_KEY);
    if (!stored) return { pending: null, invalid: false };
    const value: unknown = JSON.parse(stored);
    return validPending(value) ? { pending: value, invalid: false } : { pending: null, invalid: true };
  } catch { return { pending: null, invalid: true }; }
}
export function savePending(command: Command): void {
  if (!validPending(command)) throw new Error('请求无法安全保存，请核对标识与内容大小。');
  sessionStorage.setItem(STORAGE_KEY, JSON.stringify(command));
}
export function clearPending(): void { sessionStorage.removeItem(STORAGE_KEY); }
