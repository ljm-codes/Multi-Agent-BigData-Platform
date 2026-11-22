import { request } from './http'

function buildQuery(params = {}) {
  const q = new URLSearchParams()
  for (const [key, value] of Object.entries(params)) {
    if (value === undefined || value === null || value === '') continue
    q.set(key, String(value))
  }
  const text = q.toString()
  return text ? `?${text}` : ''
}

export function listTasks({ workspace_id = '', status = '', limit = 50 } = {}) {
  return request(`/task/tasks${buildQuery({ workspace_id, status, limit })}`)
}

export function getTask(taskId) {
  return request(`/task/tasks/${encodeURIComponent(taskId)}`)
}

export function getWorkspaceCard(workspaceId) {
  return request(`/task/workspaces/${encodeURIComponent(workspaceId)}/card`)
}

export function answerGate(gateId, answer) {
  return request(`/task/gates/${encodeURIComponent(gateId)}/answer`, {
    method: 'POST',
    body: { answer },
  })
}

export function cancelTask(taskId) {
  return request(`/task/tasks/${encodeURIComponent(taskId)}/cancel`, { method: 'POST' })
}

export function reopenTask(taskId) {
  return request(`/task/tasks/${encodeURIComponent(taskId)}/reopen`, { method: 'POST' })
}

export function archiveTask(taskId) {
  return request(`/task/tasks/${encodeURIComponent(taskId)}/archive`, { method: 'POST' })
}

export function unbindTask(taskId) {
  return request(`/task/tasks/${encodeURIComponent(taskId)}/unbind`, { method: 'POST' })
}

export function unbindWorkspace(workspaceId) {
  return request(`/task/workspaces/${encodeURIComponent(workspaceId)}/unbind`, { method: 'POST' })
}

export function listNotices({ status = 'all', limit = 50 } = {}) {
  return request(`/task/notices${buildQuery({ status, limit })}`)
}

export function markNoticeRead(noticeId) {
  return request(`/task/notices/${encodeURIComponent(noticeId)}/read`, { method: 'POST' })
}

export function markReportViewed(reportId, { read_to_end = false, dwell_ms = 0 } = {}) {
  return request(`/task/reports/${encodeURIComponent(reportId)}/viewed`, {
    method: 'POST',
    body: { read_to_end, dwell_ms },
  })
}

export function verifyWorkspace(workspaceId, { title = '', goal = '' } = {}) {
  return request(`/task/workspaces/${encodeURIComponent(workspaceId)}/verify`, {
    method: 'POST',
    body: { title, goal },
  })
}

export function submitWorkspace(workspaceId, { title = '', goal = '' } = {}) {
  return request(`/task/workspaces/${encodeURIComponent(workspaceId)}/submit`, {
    method: 'POST',
    body: { title, goal },
  })
}

export function createTaskWsTicket() {
  return request('/task/ws-ticket', { method: 'POST' })
}

export function openTaskSocket(ticket) {
  const protocol = location.protocol === 'https:' ? 'wss:' : 'ws:'
  return new WebSocket(
    `${protocol}//${location.host}/task/ws?ticket=${encodeURIComponent(ticket)}`,
  )
}
