import type { ApiResponse, LoginResult, Parameters, SessionState } from './types';

const origin = (import.meta.env.VITE_WIND_JOB_API_ORIGIN ?? '').replace(/\/$/, '');
const base = origin + '/wind-job/api/v1';

const SESSION_TOKEN_KEY = 'wind.job.console.token';
const OPERATOR_NAME_KEY = 'wind.job.console.operator';

let sessionToken = readStorage(typeof sessionStorage === 'undefined' ? null : sessionStorage, SESSION_TOKEN_KEY);
let operatorSignature = readStorage(typeof localStorage === 'undefined' ? null : localStorage, OPERATOR_NAME_KEY) || 'console';
let unauthorizedListener: (() => void) | null = null;

function readStorage(storage: Storage | null, key: string): string {
  try {
    return storage?.getItem(key) ?? '';
  } catch {
    return '';
  }
}

function writeStorage(storage: Storage | null, key: string, value: string) {
  try {
    if (value) {
      storage?.setItem(key, value);
    } else {
      storage?.removeItem(key);
    }
  } catch {
    // 隐私模式禁用存储时保持内存态运行。
  }
}

export function setSessionToken(value: string) {
  if (value && !/^[\x21-\x7e]+$/.test(value)) {
    throw new Error('会话凭证格式无效。');
  }
  sessionToken = value;
  writeStorage(typeof sessionStorage === 'undefined' ? null : sessionStorage, SESSION_TOKEN_KEY, value);
}

export function getSessionToken(): string {
  return sessionToken;
}

export function getOperatorSignature(): string {
  return operatorSignature;
}

export function setOperatorSignature(value: string) {
  const trimmed = value.trim();
  if (!trimmed || Array.from(trimmed).length > 128 || /[\x00-\x1f\x7f]/.test(trimmed)) {
    throw new Error('操作人署名需为 1 到 128 个非空白字符，且不含控制字符。');
  }
  operatorSignature = trimmed;
  writeStorage(typeof localStorage === 'undefined' ? null : localStorage, OPERATOR_NAME_KEY, trimmed);
}

export function onUnauthorized(listener: (() => void) | null) {
  unauthorizedListener = listener;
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
      method,
      cache: 'no-store',
      redirect: 'error',
      signal: controller.signal,
      headers: {
        Accept: 'application/json',
        ...(sessionToken && { Authorization: 'Bearer ' + sessionToken }),
        ...(operatorSignature && { 'X-Operator': operatorSignature }),
        ...(body !== undefined && { 'Content-Type': 'application/json' }),
      },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    if (response.status === 401) {
      let msg = '登录会话已过期或凭证无效，请重新认证。';
      try {
        const errBody = (await response.json()) as Partial<ApiResponse<unknown>>;
        if (errBody?.errorMessage) msg = errBody.errorMessage;
      } catch {
        // 保留默认提示
      }
      if (path !== '/session/login' && path !== '/session') {
        unauthorizedListener?.();
      }
      throw new ApiError(msg, 401, 'UNAUTHORIZED');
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
    const detail = method === 'GET' ? '请检查网络连接后重试。' : '提交结果未知，请先核对运行历史或审计记录。';
    throw new Error('未收到有效的调度服务响应。' + detail);
  } finally {
    signal?.removeEventListener('abort', abort);
    clearTimeout(timeout);
  }
}

export function fetchSession(signal?: AbortSignal) {
  return api<SessionState>('/session', 'GET', undefined, signal);
}

export async function loginConsole(username: string, password: string): Promise<LoginResult> {
  const result = await api<LoginResult>('/session/login', 'POST', { username, password });
  setSessionToken(result.token);
  setOperatorSignature(result.operator);
  return result;
}

export function logoutConsole() {
  setSessionToken('');
}

export function segment(value: string) {
  if (value === '.' || value === '..') throw new Error('路径标识不支持单独的 . 或 ..。');
  return encodeURIComponent(value);
}

export function validateNamespace(value: string): string {
  const trimmed = value.trim();
  if (!trimmed || trimmed.length > 64 || trimmed === '.' || trimmed === '..' || !/^[A-Za-z0-9._-]+$/.test(trimmed)) {
    throw new Error('命名空间需为 1 到 64 个字母、数字、点、下划线或短横线（不能为 . 或 ..）。');
  }
  return trimmed;
}

export const namespaceAppsPath = (namespace: string) =>
  '/namespaces/' + segment(validateNamespace(namespace)) + '/apps';

export const namespaceAppSummariesPath = (namespace: string) =>
  '/namespaces/' + segment(validateNamespace(namespace)) + '/app-summaries';

export const scopePath = (namespace: string, app: string) =>
  '/namespaces/' + segment(validateNamespace(namespace)) + '/apps/' + segment(app);

export const jobPath = (namespace: string, app: string, jobCode: string) =>
  scopePath(namespace, app) + '/jobs/' + segment(jobCode);

export const runPath = (namespace: string, app: string, runId: string) =>
  scopePath(namespace, app) + '/runs/' + segment(runId);

export function identifier(value: string, label: string, inPath = true) {
  const trimmed = value.trim();
  if (!trimmed || Array.from(trimmed).length > 256) {
    throw new Error(label + '必须为 1 到 256 个非空白字符。');
  }
  if (inPath) segment(trimmed);
  return trimmed;
}

export function requestId() {
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  return Array.from(bytes, byte => byte.toString(16).padStart(2, '0')).join('');
}

export function parseParameters(value: string, label: string): Parameters {
  let parsed: unknown;
  try {
    parsed = JSON.parse(value.trim() || '{}');
  } catch {
    throw new Error(label + '需要有效的 JSON，例如 {"limit":100}。');
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error(label + '必须是 JSON 对象。');
  }
  if (Object.values(parsed).includes(null)) {
    throw new Error(label + '的顶层键值不能为 null。');
  }
  return parsed as Parameters;
}
