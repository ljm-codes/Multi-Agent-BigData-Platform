import { AUTH_PREFIX, ApiError, getToken, handleUnauthorized, request } from './http'

function parseEvent(raw) {
  let event = 'message'
  const dataLines = []
  for (const line of raw.split('\n')) {
    if (line.startsWith('event:')) event = line.slice(6).trim()
    else if (line.startsWith('data:')) dataLines.push(line.slice(5).trim())
  }
  if (!dataLines.length) return null
  try {
    return { event, data: JSON.parse(dataLines.join('\n')) }
  } catch {
    return null
  }
}

/** 某个聊天会话提交过的私有图（worker run） */
export function listPrivateSessions(threadId, limit = 50) {
  return request(`/ai/private_graph/sessions?thread_id=${encodeURIComponent(threadId)}&limit=${limit}`)
}

/** 私有图各专家 checkpoint 消息 + 工具轨迹 */
export function getPrivateGraphHistory(threadId, limit = 200) {
  return request(`/ai/private_graph/history?thread_id=${encodeURIComponent(threadId)}&limit=${limit}`)
}

/**
 * 私有图实时流：EventSource 不能 POST/带认证头，所以用 fetch + ReadableStream。
 * 事件名：meta / token / reasoning / tool_call / message_end / tool / ping / done / error
 */
export async function streamPrivateGraph({ threadId, signal }, onEvent) {
  const resp = await fetch('/ai/private_graph', {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: AUTH_PREFIX + getToken(),
    },
    body: JSON.stringify({ thread_id: threadId }),
    signal,
  })

  if (!resp.ok || !resp.body) {
    let detail = `请求失败（HTTP ${resp.status}）`
    try {
      const body = await resp.json()
      detail = body?.detail || body?.msg || detail
    } catch {
      /* 忽略非 JSON 响应 */
    }
    if (resp.status === 401) handleUnauthorized()
    throw new ApiError(detail, resp.status)
  }

  const reader = resp.body.getReader()
  const decoder = new TextDecoder('utf-8')
  let buffer = ''
  try {
    while (true) {
      const { value, done } = await reader.read()
      if (done) break
      buffer += decoder.decode(value, { stream: true })
      let index
      while ((index = buffer.indexOf('\n\n')) !== -1) {
        const raw = buffer.slice(0, index)
        buffer = buffer.slice(index + 2)
        const evt = parseEvent(raw)
        if (evt) onEvent?.(evt.event, evt.data)
      }
    }
  } finally {
    reader.cancel().catch(() => {})
  }
}
