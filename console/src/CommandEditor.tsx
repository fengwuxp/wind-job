import { useState } from 'react';
import type { FormEvent } from 'react';
import { Alert, Button, Input, Modal } from 'antd';
import { api, errorMessage, jobPath, parseParameters, requestId, runPath } from './api';
import type { Command, EditorProps, RerunScope } from './types';

const labels = {
  create: '新建作业', edit: '编辑作业', trigger: '立即触发', enable: '启用作业', disable: '停用作业',
  delete: '删除作业', cancel: '取消运行', rerun: '重跑',
};

export default function CommandEditor({ appCode, command, onSuccess, onClose }: EditorProps & { command: Command }) {
  const [writing, setWriting] = useState(false);
  const [error, setError] = useState('');
  const [id] = useState(requestId);
  const { kind } = command;
  const run = 'run' in command ? command.run : null;
  const canRerunPartial = run && run.status !== 'SUCCEEDED';
  const jobCode = 'job' in command ? command.job.definition.jobCode : run?.jobCode;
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
        const runId = await api<string>(jobPath(appCode, jobCode) + '/trigger', 'POST', {
          parameters: parseParameters(String(form.get('parameters')), '动态参数'),
          delay: seconds ? 'PT' + seconds + 'S' : null, requestId: id,
        });
        onSuccess('触发已受理。', runId);
      } else if (kind === 'rerun' && run) {
        const scope = String(form.get('scope')) as RerunScope;
        const runId = await api<string>(runPath(appCode, run.runId) + '/rerun', 'POST', {
          scope, requestId: id,
        });
        onSuccess('重跑已受理。', runId);
      } else if (kind === 'cancel' && run) {
        await api(runPath(appCode, run.runId) + '/cancel', 'POST', { reason: form.get('reason') || null });
        onSuccess('取消请求已受理。执行中的分片将在收到停止信号后协作退出。');
      } else if (kind === 'delete') {
        await api(jobPath(appCode, jobCode), 'DELETE');
        onSuccess('已删除作业 ' + jobCode + '。');
      } else if (kind === 'enable' || kind === 'disable') {
        await api(jobPath(appCode, jobCode) + '/' + kind, 'POST');
        onSuccess(jobCode + ' 已' + (kind === 'enable' ? '启用。' : '停用。'));
      }
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setWriting(false);
    }
  }

  return <Modal open title={labels[kind]} footer={null} mask={{ closable: false }} onCancel={onClose} closable={!writing} keyboard={!writing}>
    <form onSubmit={submit}>
      <fieldset disabled={writing} className="stack">
        <p className="identity">{appCode} / {jobCode}{run && <small>{run.runId}</small>}</p>
        {kind === 'enable' && <p>启用后将根据当前配置计算下一次计划时间。</p>}
        {kind === 'disable' && <p>停用会清除计划与缓冲，不会取消已创建的运行，仍可手动触发。</p>}
        {kind === 'delete' && <p>删除配置后仍可查询历史记录。此操作无法撤销。</p>}
        {kind === 'cancel' && <label>取消原因<Input.TextArea rows={3} maxLength={2048} name="reason" placeholder="可选，写入操作审计" /></label>}
        {kind === 'trigger' && <>
          <label>动态参数（JSON）<Input.TextArea rows={5} name="parameters" defaultValue="{}" />
            <small>同名键将覆盖作业默认参数，仅对本次运行有效。</small></label>
          <label>延迟执行（秒）<Input name="delay" type="number" min="0" max="31536000" step="0.001" defaultValue="0" /></label>
        </>}
        {kind === 'rerun' && <>
          <label>重跑范围<select name="scope" defaultValue={canRerunPartial ? 'UNSUCCEEDED' : 'ALL'}>
            <option value="ALL">全量重跑</option>
            {canRerunPartial && <option value="UNSUCCEEDED">仅重跑未成功分片</option>}
          </select></label>
          <Alert type="warning" title="重跑将按原输入创建新运行。全量重跑会再次执行成功分片，请确认业务幂等。" />
        </>}
        {(kind === 'trigger' || kind === 'rerun') && <small>请求号 · {id}</small>}
      </fieldset>
      {error && <Alert type="error" title={error} showIcon />}
      <div className="dialog-actions">
        <Button disabled={writing} onClick={onClose}>返回</Button>
        <Button danger={destructive} type="primary" htmlType="submit" loading={writing}>确认{labels[kind]}</Button>
      </div>
    </form>
  </Modal>;
}
