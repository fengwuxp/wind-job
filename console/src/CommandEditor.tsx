import { useState } from 'react';
import type { FormEvent } from 'react';
import { Alert, Button, Input, Modal } from 'antd';
import { api, errorMessage, jobPath, parseParameters, requestId, runPath } from './api';
import type { Command, EditorProps, RerunScope } from './types';

const labels = {
  create: '新建任务',
  edit: '编辑任务',
  trigger: '立即触发任务',
  enable: '启用任务',
  disable: '停用任务',
  delete: '删除任务',
  cancel: '取消运行',
  rerun: '重跑运行',
};

export default function CommandEditor({ namespace, appCode, command, onSuccess, onClose }: EditorProps & { command: Command }) {
  const [writing, setWriting] = useState(false);
  const [error, setError] = useState('');
  const [id] = useState(requestId);
  const { kind } = command;
  const run = 'run' in command ? command.run : null;
  const canRerunPartial = run && run.status !== 'SUCCEEDED';
  const jobCode = 'job' in command ? command.job.definition.jobCode : run?.jobCode;
  const jobName = 'job' in command ? command.job.definition.name : run?.jobName;
  const destructive = kind === 'delete' || kind === 'cancel';

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (writing || !jobCode) return;
    const form = new FormData(event.currentTarget);
    setWriting(true);
    setError('');
    try {
      if (kind === 'trigger') {
        const seconds = Number(form.get('delay'));
        const runId = await api<string>(jobPath(namespace, appCode, jobCode) + '/trigger', 'POST', {
          parameters: parseParameters(String(form.get('parameters')), '动态参数'),
          delay: seconds ? 'PT' + seconds + 'S' : null,
          requestId: id,
        });
        onSuccess('手动触发已受理。', runId);
      } else if (kind === 'rerun' && run) {
        const scope = String(form.get('scope')) as RerunScope;
        const runId = await api<string>(runPath(namespace, appCode, run.runId) + '/rerun', 'POST', {
          scope,
          requestId: id,
        });
        onSuccess('重跑请求已受理。', runId);
      } else if (kind === 'cancel' && run) {
        await api(runPath(namespace, appCode, run.runId) + '/cancel', 'POST', { reason: form.get('reason') || null });
        onSuccess('取消请求已受理，在途分片将在收到心跳指令后协作退出。');
      } else if (kind === 'delete') {
        await api(jobPath(namespace, appCode, jobCode), 'DELETE');
        onSuccess('已删除任务 ' + (jobName || jobCode) + '。');
      } else if (kind === 'enable' || kind === 'disable') {
        await api(jobPath(namespace, appCode, jobCode) + '/' + kind, 'POST');
        onSuccess('任务 ' + (jobName || jobCode) + ' 已' + (kind === 'enable' ? '启用。' : '停用。'));
      }
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setWriting(false);
    }
  }

  return (
    <Modal
      open
      title={labels[kind]}
      footer={null}
      mask={{ closable: false }}
      onCancel={onClose}
      closable={!writing}
      keyboard={!writing}
    >
      <form onSubmit={submit}>
        <fieldset disabled={writing} className="stack">
          <div className="identity">
            <div>
              <strong>{jobName || jobCode}</strong>
              <small>
                命名空间 <code>{namespace}</code> · 应用 <code>{appCode}</code> · 标识 <code>{jobCode}</code>
              </small>
            </div>
            {run && <code className="code-id" title={run.runId}>{run.runId}</code>}
          </div>
          {kind === 'enable' && <p>启用后将立即根据当前触发策略计算下一次自动计划时间。</p>}
          {kind === 'disable' && <p>停用会清除自动计划游标与待补发缓冲，不影响已在途运行，仍可手动触发。</p>}
          {kind === 'delete' && (
            <Alert
              type="error"
              showIcon
              title="删除任务配置后将停止一切后续调度（历史运行与操作审计仍保留）。此操作不可撤销。"
            />
          )}
          {kind === 'cancel' && (
            <label>
              取消原因说明
              <Input.TextArea rows={3} maxLength={2048} name="reason" placeholder="可选，将记入操作审计以便追溯" />
            </label>
          )}
          {kind === 'trigger' && (
            <>
              <label>
                本次运行动态参数（JSON）
                <Input.TextArea rows={5} name="parameters" defaultValue="{}" />
                <small>同名键将覆盖任务默认参数，仅对本次触发创建的运行快照生效。</small>
              </label>
              <label>
                延迟执行（秒）
                <Input name="delay" type="number" min="0" max="31536000" step="0.001" defaultValue="0" />
              </label>
            </>
          )}
          {kind === 'rerun' && (
            <>
              <label>
                重跑分片范围
                <select className="xj-select" name="scope" defaultValue={canRerunPartial ? 'UNSUCCEEDED' : 'ALL'}>
                  {canRerunPartial && <option value="UNSUCCEEDED">仅重跑未成功分片（推荐）</option>}
                  <option value="ALL">全量分片重新执行</option>
                </select>
              </label>
              <Alert
                type="warning"
                showIcon
                title="重跑将沿用源运行的时间窗与参数快照创建新运行；全量重跑会再次执行已成功分片，请确认业务具备幂等保护。"
              />
            </>
          )}
          {(kind === 'trigger' || kind === 'rerun') && <small>幂等请求号 · <code>{id}</code></small>}
        </fieldset>
        {error && <Alert type="error" title={error} showIcon />}
        <div className="dialog-actions">
          <Button autoFocus={destructive} disabled={writing} onClick={onClose}>
            取消
          </Button>
          <Button danger={destructive} type="primary" htmlType="submit" loading={writing}>
            {labels[kind]}
          </Button>
        </div>
      </form>
    </Modal>
  );
}
