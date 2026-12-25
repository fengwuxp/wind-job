import type { ApiResponse, Parameters } from './types';

const origin = (import.meta.env.VITE_WIND_JOB_API_ORIGIN ?? '').replace(/\/$/, '');
const base = origin + '/wind-job/api/v1';
let accessToken = '';

// 仅在当前页面内存中保存，空串表示清除。
export function setAccessToken(value: string) {
  if (value && !/^[\x21-\x7e]+$/.test(value)) {
    throw new Error('访问令牌只能包含可见的 ASCII 字符，不能含空格。');
  }
  accessToken = value;
}

export class ApiError extends Error {
  constructor(message: string, readonly status: number, readonly code?: string | null) {
    super(message);
  }
}

export function errorMessage(error: unknown) {
  return error instanceof Error ? error.message : '请求失败，请稍后重试。';
}

export async function api<T>(path: string, method = 'GET', body?: unknown, signal?: AbortSignal): Promise<T> {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 15000);
  const abort = () => controller.abort();
  signal?.addEventListener('abort', abort);
  try {
    const response = await fetch(base + path, {
      method, cache: 'no-store', redirect: 'error', signal: controller.signal,
      headers: {
        Accept: 'application/json',
        ...(accessToken && { Authorization: 'Bearer ' + accessToken }),
        ...(method !== 'GET' && { 'X-Operator': 'console' }),
        ...(body !== undefined && { 'Content-Type': 'application/json' }),
      },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    if (response.status === 401) {
      throw new ApiError('访问令牌缺失或无效（401）。请在顶栏「访问令牌」中设置后重试。', 401, 'UNAUTHORIZED');
    }
    const result: ApiResponse<T> = await response.json();
    if (!response.ok || result?.success !== true) {
      const detail = result?.errorMessage || '服务器响应异常（HTTP ' + response.status + '）';
      const trace = result?.traceId ? ' · 追踪号 ' + result.traceId : '';
      throw new ApiError(detail + trace, response.status, result?.errorCode);
    }
    if (!Object.hasOwn(result, 'data')) throw new Error('服务响应缺少数据字段。');
    return result.data;
  } catch (error) {
    if (error instanceof ApiError || signal?.aborted) throw error;
    const detail = method === 'GET' ? '请检查连接后重试。' : '提交结果未知，请先核对运行历史或审计记录。';
    throw new Error('未收到有效的调度服务响应。' + detail);
  } finally {
    signal?.removeEventListener('abort', abort);
    clearTimeout(timeout);
  }
}

export function segment(value: string) {
  if (value === '.' || value === '..') throw new Error('网页路径不支持单独的 . 或 .. 标识。');
  return encodeURIComponent(value);
}

export const appPath = (app: string) => '/apps/' + segment(app);
export const jobPath = (app: string, jobCode: string) => appPath(app) + '/jobs/' + segment(jobCode);
export const runPath = (app: string, runId: string) => appPath(app) + '/runs/' + segment(runId);

export function identifier(value: string, label: string, inPath = true) {
  if (!value.trim() || Array.from(value).length > 256) throw new Error(label + '必须为 1 到 256 个非空白字符。');
  if (inPath) segment(value);
  return value;
}

export function requestId() {
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  return Array.from(bytes, byte => byte.toString(16).padStart(2, '0')).join('');
}

export function parseParameters(value: string, label: string): Parameters {
  let parsed: unknown;
  try { parsed = JSON.parse(value.trim() || '{}'); }
  catch { throw new Error(label + '需要有效的 JSON，例如 {"limit":100}。'); }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error(label + '必须是 JSON 对象。');
  }
  if (Object.values(parsed).includes(null)) throw new Error(label + '的顶层键值不能为 null。');
  return parsed as Parameters;
}
