export const TASK_STATUS_LABELS = {
  proposed: '待审批',
  active: '排队中',
  running: '运行中',
  waiting_human: '待人工',
  blocked: '阻塞',
  completed: '已完成',
  failed: '失败',
  cancelled: '已取消',
}

export const RUN_STATUS_LABELS = {
  running: '运行中',
  paused: '已暂停',
  ended: '已结束',
  cancelled: '已取消',
  failed: '失败',
  interrupted: '中断',
}

export const GATE_KIND_LABELS = {
  info: '信息确认',
  submit: '提交确认',
  verify_manual: '人工验证',
  retry: '重试确认',
  loop_escalation: '环检测升级',
  proposal: '任务提案',
  info_inquiry: '信息追问',
}

export const WORKSPACE_STATUS_LABELS = {
  active: '活跃',
  missing: '缺失',
  archived: '已归档',
}

export const VERIFY_STATUS_LABELS = {
  unknown: '未验证',
  passed: '验证通过',
  failed: '验证未通过',
  error: '验证错误',
  stale: '验证过期',
}

export const NOTICE_KIND_LABELS = {
  gate: '待确认',
  completed: '已完成',
  failed: '失败',
  reminder: '提醒',
  info: '消息',
}

const REASON_LABELS = {
  supervisor_not_running: '新任务通道未运行，暂时不能恢复暂停的运行',
  gate_not_open: '该确认已处理或已取消，请刷新',
  not_task_owner: '无权操作该任务',
  task_running: '运行中的任务不能执行该操作',
  task_not_terminal: '只有已结束的任务才能重开或归档',
  task_not_found: '任务不存在',
  task_completed: '任务已完成',
  task_failed: '任务已失败',
  task_cancelled: '任务已取消',
  run_not_found: '运行记录不存在',
  project_not_initialized: '项目尚未初始化完成',
  workspace_not_active: '工作区已归档或不可用',
  workspace_not_found: '工作区不存在',
  task_create_failed: '任务创建失败',
  submit_gate_failed: '提交确认门创建失败',
  cancel_failed: '取消失败',
  reopen_failed: '重开失败',
  archive_failed: '归档失败',
  bad_action: '动作不合法',
  bad_submit_answer: '提交答复格式不正确',
  bad_proposal_answer: '提案答复格式不正确',
  bad_retry_answer: '重试答复格式不正确',
  submit_lease_busy: '提交锁被占用，请稍后重试',
  run_not_paused: '运行没有处于暂停状态',
  gate_query_failed: '查询确认项失败',
  task_unavailable: '任务不可用',
  system_event: '系统事件不能创建新任务',
  not_resumed: '确认项尚未恢复运行',
  empty_answer: '答复不能为空',
  architecture_disabled: '新任务通道未开启',
  gate_open: '有确认项等待处理',
  awaiting_proposal: '等待任务提案审批',
  proposal_approved: '提案已通过',
  proposal_rejected: '提案已拒绝',
  submit_approved: '提交已确认',
  submit_cancelled: '提交已取消',
  submit_rejected: '提交被拒绝',
  manual_retry: '人工选择重试',
  gate_answered: '确认已答复',
  cancel_requested: '已请求取消',
  cancelled_by_user: '用户已取消',
  loop_detected: '检测到重复环',
  heartbeat_timeout: '心跳超时',
  interrupted: '运行已中断',
  reopened: '任务已重开',
  unbound: '任务已解绑',
  failed_stopped: '失败后停止',
  retry_stopped: '重试被停止',
  loop_escalation_stopped: '环检测升级后停止',
}

export function reasonMessage(reason, fallback = '操作失败') {
  const key = String(reason || '').trim()
  return REASON_LABELS[key] || key || fallback
}

export function taskStatusLabel(status) {
  return TASK_STATUS_LABELS[status] || status || '-'
}

export function runStatusLabel(status) {
  return RUN_STATUS_LABELS[status] || status || '-'
}

export function gateKindLabel(kind) {
  return GATE_KIND_LABELS[kind] || kind || '确认'
}

export function workspaceStatusLabel(status) {
  return WORKSPACE_STATUS_LABELS[status] || status || '-'
}

export function verifyStatusLabel(status) {
  return VERIFY_STATUS_LABELS[status] || status || '-'
}

export function noticeKindLabel(kind) {
  return NOTICE_KIND_LABELS[kind] || kind || '消息'
}

export function isTerminal(status) {
  return ['completed', 'failed', 'cancelled'].includes(status)
}

export function canCancel(status) {
  return !isTerminal(status)
}

export function fmtTime(value) {
  if (!value) return '-'
  const date = new Date(value)
  return Number.isNaN(date.getTime()) ? String(value) : date.toLocaleString()
}

export function shortId(value, size = 8) {
  const text = String(value || '')
  return text.length > size ? `${text.slice(0, size)}…` : text || '-'
}
