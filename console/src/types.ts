/** 管理 HTTP v1 的当前浏览器消费者类型，不维护服务端状态迁移。 */
export type RecoveryMode = 'NONE' | 'AFTER_FAILURE' | 'INCLUDING_UNCONFIRMED';
export type JobState = 'ENABLED' | 'PAUSED' | 'RETIRED';
export interface JobKey { application: string; name: string }
export interface ExecutionPolicy {
  maxAttempts: number;
  recoveryMode: RecoveryMode;
  retryDelay: string;
  attemptTimeout: string;
  runTimeout: string | null;
}
export interface Sharding { count: number; parameters: Record<string, string> }
export interface Schedule { cron: string; zoneId: string; misfirePolicy: 'SKIP' | 'FIRE_ONCE' }
export interface JobSpec {
  handlerKey: string;
  parameters: string;
  executionPolicy: ExecutionPolicy;
  sharding: Sharding;
  schedule: Schedule | null;
}
export interface Job extends Omit<JobSpec, 'sharding'> {
  key: JobKey;
  state: JobState;
  version: number;
  sharding: Sharding | null;
  handlerCapability: { contractId: string; maxRecovery: RecoveryMode; safeYield?: boolean } | null;
}
/** Worker 最近一次被接受的上报及本次查询的存储采样时间，不代表在线状态或执行授权。 */
export interface WorkerObservation {
  status: {
    application: string;
    workerId: string;
    sequence: number;
    phase: 'STARTING' | 'RUNNING' | 'DRAINING' | 'STOPPED';
    capacity: number;
    occupiedCapacity: number;
    handlerCapabilities: Record<string, { contractId: string; maxRecovery: RecoveryMode; safeYield: boolean }>;
  };
  observedAt: string;
  storeTime: string;
}
export interface Run extends Omit<JobSpec, 'sharding'> {
  runId: string;
  jobKey: JobKey;
  definitionVersion: number;
  version: number;
  state: string;
  trigger: string;
  sourceRunId: string | null;
  acceptedAt: string;
  scheduledAt: string;
  cancelRequestedAt: string | null;
  sharding: Sharding | null;
}
/** 受理时间倒序查询的一页；游标由 Server 绑定查询条件，页面原样传递。 */
export interface RunPage {
  items: Run[];
  nextCursor: string | null;
}
export interface Shard {
  workItemId: string;
  runId: string;
  state: string;
  unresolvedExecution: boolean;
  version: number;
  shard: { index: number; count: number; parameter: string | null } | null;
}
export interface Attempt {
  attemptId: string;
  workItemId: string;
  attemptNumber: number;
  workerId: string;
  state: string;
  claimedAt: string;
  finishedAt: string | null;
  detail: string | null;
}
export interface AuditRecord {
  sequence?: number;
  request: { operatorId: string; reason: string };
  before: Job;
  after: Job;
  recordedAt?: string;
}
export interface CancellationRecord {
  sequence: number;
  request: { operatorId: string; reason: string };
  before: Run;
  after: Run;
  recordedAt: string;
}
export type ResolutionAction = 'CONFIRM_SUCCEEDED' | 'CONFIRM_FAILED' | 'CONFIRM_EXECUTION_SAFE' | 'RETRY' | 'ABANDON';
export interface ResolutionRecord {
  request: { workItemId: string; expectedVersion: number; requestId: string; action: ResolutionAction; reason: string; evidence: string; operatorId: string };
  result: Shard;
  resolvedAt: string;
}
export interface RerunRequest {
  jobKey: JobKey;
  sourceRunId: string;
  expectedDefinitionVersion: number;
  sourceShardVersions: Record<string, number>;
  requestId: string;
  operatorId: string;
  reason: string;
}
/** 来源受理审计中的 run 是首次回执，不代表运行当前状态。 */
export interface RerunRecord { request: RerunRequest; run: Run; recordedAt: string }
export type CommandKind = 'create' | 'edit' | 'trigger' | 'state' | 'cancel' | 'resolve' | 'rerun';
/** 沿用旧页面schema1载荷，未知操作迁移后仍能重放原请求。 */
export interface Command {
  schema: 1;
  kind: CommandKind;
  application: string;
  name: string;
  runId: string | null;
  workItemId?: string;
  label: string;
  body: Record<string, unknown>;
}
export interface EditorTarget {
  kind: CommandKind;
  application: string;
  job: Job | null;
  run: Run | null;
  nextState?: JobState;
  shard?: Shard;
  resolutionAction?: ResolutionAction;
  rerunDraft?: Command;
}
