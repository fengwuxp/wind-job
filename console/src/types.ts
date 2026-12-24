export interface ApiResponse<T> {
  success: boolean;
  data: T;
  errorCode: string | null;
  errorMessage: string | null;
  traceId: string;
}

export interface Page<T> {
  items: T[];
  total: number;
  page: number;
  size: number;
}

export type Parameters = Record<string, unknown>;
export type Schedule = 'CRON' | 'FIXED_RATE' | 'FIXED_DELAY' | 'MANUAL';
export type DispatchMode = 'STANDALONE' | 'SHARDING' | 'BROADCAST';
export type OverlapPolicy = 'SKIP' | 'BUFFER_ONE' | 'ALLOW';
export type MisfirePolicy = 'SKIP' | 'FIRE_ONCE';
export type RunStatus = 'RUNNING' | 'SUCCEEDED' | 'FAILED' | 'CANCELLED';
export type RerunScope = 'ALL' | 'UNSUCCEEDED';
export type ShardStatus = RunStatus | 'PENDING';
export type AttemptStatus = RunStatus | 'TIMED_OUT' | 'WORKER_SHUTDOWN' | 'LOST';

export interface WindJobDefinition {
  jobCode: string;
  name: string;
  description: string;
  handlerName: string;
  trigger: {
    type: Schedule;
    expression: string;
    zoneId: string;
    overlapPolicy: OverlapPolicy;
    misfirePolicy: MisfirePolicy;
  };
  dispatch: {
    mode: DispatchMode;
    shardCount: number | null;
    shardParameters: Record<string, string>;
  };
  retryPolicy: { maxRetries: number; backoff: string; failover: boolean };
  executionTimeout: string | null;
  parameters: Parameters;
  enabled: boolean;
}

export interface WindJobView {
  appCode: string;
  definition: WindJobDefinition;
  version: number;
  nextTriggerAt: string | null;
  bufferedTriggerAt: string | null;
}

export interface WindJobRunView {
  appCode: string;
  jobCode: string;
  runId: string;
  triggerType: 'SCHEDULED' | 'MANUAL' | 'RERUN';
  status: RunStatus;
  scheduledAt: string;
  createdAt: string;
  completedAt: string | null;
  cancelRequested: boolean;
  sourceRunId: string | null;
  parameters: Parameters;
}

export interface ShardView {
  runId: string;
  shardIndex: number;
  shardTotal: number;
  shardParameter: string | null;
  targetWorkerId: string | null;
  status: ShardStatus;
  attemptEpoch: number;
  failureCount: number;
  failoverCount: number;
  availableAt: string;
  leaseOwner: string | null;
  leaseExpireAt: string | null;
}

export interface TaskAttempt {
  runId: string;
  shardIndex: number;
  attemptEpoch: number;
  workerId: string;
  status: AttemptStatus;
  startedAt: string;
  completedAt: string | null;
  errorMessage: string | null;
  traceId: string;
}

export interface WorkerNode {
  appCode: string;
  workerId: string;
  handlers: string[];
  capacity: number;
  lastHeartbeatAt: string;
}

export interface OperationAudit {
  appCode: string;
  jobCode: string;
  runId: string | null;
  action: string;
  operator: string;
  reason: string | null;
  createdAt: string;
}

export type Command =
  | { kind: 'create' }
  | { kind: 'edit' | 'trigger' | 'enable' | 'disable' | 'delete'; job: WindJobView }
  | { kind: 'cancel' | 'rerun'; run: WindJobRunView };

export interface EditorProps {
  appCode: string;
  onClose: () => void;
  onSuccess: (notice: string, runId?: string) => void;
}
