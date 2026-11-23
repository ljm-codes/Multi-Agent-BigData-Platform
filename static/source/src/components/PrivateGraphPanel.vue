<script setup>
import { computed, onBeforeUnmount, onMounted, reactive, ref } from 'vue'
import PrivateGraphMessage from '@/components/PrivateGraphMessage.vue'
import ToolTracePanel from '@/components/ToolTracePanel.vue'
import UsageChip from '@/components/UsageChip.vue'
import {
  getPrivateGraphHistory,
  listPrivateSessions,
  streamPrivateGraph,
} from '@/api/privateGraph'

const props = defineProps({
  threadId: { type: String, required: true },
  threadTitle: { type: String, default: '' },
})
const emit = defineEmits(['back'])

const AGENT_LABELS = {
  data_develop: '代码开发',
  data_analysis: '数据分析',
  code_verify: '质检',
  work_summary: '总结',
  work_worker: 'Worker',
}
const AGENT_ORDER = ['data_develop', 'data_analysis', 'code_verify', 'work_summary', 'work_worker']
const AGENT_SPECS = [
  { key: 'data_develop', suffix: 'dev', label: '代码开发' },
  { key: 'code_verify', suffix: 'verify', label: '质检' },
  { key: 'data_analysis', suffix: 'analysis', label: '数据分析' },
  { key: 'work_summary', suffix: 'summary', label: '总结' },
]

const mode = ref('list')
const sessions = ref([])
const listLoading = ref(false)
const listError = ref('')

const session = ref(null)
const agentFilter = ref('')
const history = ref(null)
const historyLoading = ref(false)
const historyError = ref('')
const status = ref('')
const streamNote = ref('')

const liveMessages = ref([])
const liveMap = new Map()
const liveTools = reactive(new Map())
let controller = null
let loadSeq = 0

const tools = computed(() => {
  const merged = new Map()
  for (const trace of history.value?.tools || []) {
    merged.set(trace.trace_id, { ...trace })
  }
  for (const [traceId, trace] of liveTools) {
    merged.set(traceId, { ...(merged.get(traceId) || {}), ...trace })
  }
  return [...merged.values()]
    .filter((trace) => !agentFilter.value || trace.agent === agentFilter.value)
    .sort((a, b) => (
      String(a.started_at || '').localeCompare(String(b.started_at || ''))
    ))
})

const sections = computed(() => {
  const byAgent = new Map()
  const historyIds = new Set()
  for (const agent of history.value?.agents || []) {
    // 工具结果统一由 ToolTracePanel 展示，不再渲染粗糙的 ToolMessage
    const messages = (agent.messages || []).filter(
      (message) => message.role !== 'tool' && message.role !== 'system')
    for (const message of messages) {
      if (message.id) historyIds.add(message.id)
    }
    byAgent.set(agent.agent, {
      agent: agent.agent,
      label: AGENT_LABELS[agent.agent] || agent.agent,
      messages,
      usage: agent.usage || null,
    })
  }
  for (const message of liveMessages.value) {
    if (message.id && historyIds.has(message.id)) continue
    const agent = message.agent || 'work_worker'
    if (!byAgent.has(agent)) {
      byAgent.set(agent, {
        agent,
        label: AGENT_LABELS[agent] || agent,
        messages: [],
        usage: null,
      })
    }
    byAgent.get(agent).messages.push(message)
  }
  return [...byAgent.values()]
    .filter((section) => section.messages.length || toolsForAgent(section.agent).length)
    .filter((section) => !agentFilter.value || section.agent === agentFilter.value)
    .sort((a, b) => orderOf(a.agent) - orderOf(b.agent))
    .map((section) => {
      // 工具跟着调用它的那条 AI 消息走：tool_calls[].id === trace.trace_id
      const traceById = new Map(
        toolsForAgent(section.agent).map((trace) => [trace.trace_id, trace]))
      const used = new Set()
      const items = section.messages.map((message) => {
        const calls = Array.isArray(message.tool_calls) ? message.tool_calls : []
        const ids = calls.map((call) => (call && call.id) || '').filter(Boolean)
        const matched = ids.map((id) => traceById.get(id)).filter(Boolean)
        matched.forEach((trace) => used.add(trace.trace_id))
        return { message, tools: matched }
      })
      const leftover = toolsForAgent(section.agent)
        .filter((trace) => !used.has(trace.trace_id))
      return { ...section, items, leftover }
    })
})

const viewSpec = computed(() => AGENT_SPECS.find((spec) => spec.key === agentFilter.value) || null)
const viewTitle = computed(() => {
  if (mode.value !== 'detail') return '私有图'
  if (viewSpec.value) return `${viewSpec.value.label}（:${viewSpec.value.suffix}）`
  return session.value?.title || '私有图'
})
const viewThreadId = computed(() => {
  if (!session.value?.thread_id) return ''
  return viewSpec.value
    ? `${session.value.thread_id}:${viewSpec.value.suffix}`
    : session.value.thread_id
})
const usageTotal = computed(() => {
  if (agentFilter.value) {
    const hit = (history.value?.agents || []).find((item) => item.agent === agentFilter.value)
    return hit?.usage || null
  }
  return history.value?.usage?.total || null
})

function orderOf(agent) {
  const index = AGENT_ORDER.indexOf(agent)
  return index === -1 ? AGENT_ORDER.length : index
}

function toolsForAgent(agent) {
  return tools.value.filter((trace) => trace.agent === agent)
}

/** 同一 run 下可查看的子图；Flink 走 dev，Spark 走 analysis */
function agentsForSession(item) {
  const appType = String(item?.app_type || '').toLowerCase()
  return AGENT_SPECS.filter((spec) => {
    if (spec.key === 'data_develop') return appType !== 'spark'
    if (spec.key === 'data_analysis') return appType !== 'flink'
    return true
  })
}

function statusLabel(value) {
  return ({
    running: '运行中',
    paused: '等待确认',
    completed: '已完成',
    failed: '失败',
    cancelled: '已取消',
    interrupted: '已中断',
  })[value] || value || '未知'
}

function fmtTime(value) {
  if (!value) return ''
  const date = new Date(value)
  if (Number.isNaN(date.getTime())) return ''
  const now = new Date()
  const sameDay = date.toDateString() === now.toDateString()
  const time = `${String(date.getHours()).padStart(2, '0')}:${String(date.getMinutes()).padStart(2, '0')}`
  if (sameDay) return time
  return `${date.getMonth() + 1}-${String(date.getDate()).padStart(2, '0')} ${time}`
}

/** thread_id 作为识别元素展示；太长时保留头尾，完整值放 title */
function shortThreadId(value) {
  const text = String(value || '')
  if (text.length <= 46) return text
  return `${text.slice(0, 26)}…${text.slice(-14)}`
}

function agentThreadId(agent) {
  const hit = (history.value?.agents || []).find((item) => item.agent === agent)
  if (hit?.thread_id) return hit.thread_id
  const suffix = { data_develop: 'dev', data_analysis: 'analysis', code_verify: 'verify', work_summary: 'summary' }[agent]
  return suffix && session.value?.thread_id ? `${session.value.thread_id}:${suffix}` : ''
}

async function loadSessions() {
  listLoading.value = true
  listError.value = ''
  try {
    sessions.value = (await listPrivateSessions(props.threadId)) || []
  } catch (exc) {
    listError.value = exc?.message || '加载私有图列表失败'
  } finally {
    listLoading.value = false
  }
}

function resetLive() {
  liveMessages.value = []
  liveMap.clear()
  liveTools.clear()
  streamNote.value = ''
}

async function openSession(target, agentKey = '') {
  closeStream()
  session.value = target
  agentFilter.value = agentKey
  mode.value = 'detail'
  history.value = null
  historyError.value = ''
  status.value = target.status || ''
  resetLive()
  const seq = ++loadSeq
  historyLoading.value = true
  try {
    const data = await getPrivateGraphHistory(target.thread_id)
    if (seq !== loadSeq) return
    history.value = data
    status.value = data.run_status || status.value
    if (status.value === 'running') startStream()
  } catch (exc) {
    if (seq === loadSeq) historyError.value = exc?.message || '加载私有图历史失败'
  } finally {
    if (seq === loadSeq) historyLoading.value = false
  }
}

async function refreshDetail() {
  if (!session.value) return
  closeStream()
  const seq = ++loadSeq
  historyLoading.value = true
  historyError.value = ''
  try {
    const data = await getPrivateGraphHistory(session.value.thread_id)
    if (seq !== loadSeq) return
    history.value = data
    status.value = data.run_status || status.value
    resetLive()
    if (status.value === 'running') startStream()
  } catch (exc) {
    if (seq === loadSeq) historyError.value = exc?.message || '加载私有图历史失败'
  } finally {
    if (seq === loadSeq) historyLoading.value = false
  }
}

function startStream() {
  closeStream()
  if (!session.value) return
  controller = new AbortController()
  streamPrivateGraph(
    { threadId: session.value.thread_id, signal: controller.signal },
    onEvent,
  ).catch((exc) => {
    if (exc?.name !== 'AbortError') {
      historyError.value = exc?.message || '实时流出错'
    }
  }).finally(() => {
    if (historyError.value) return
    if (status.value === 'running') streamNote.value = '实时流已结束，可刷新查看最新历史'
  })
}

function closeStream() {
  if (controller) {
    controller.abort()
    controller = null
  }
}

function ensureLive(id, agent) {
  let message = liveMap.get(id)
  if (!message) {
    message = reactive({
      id,
      role: 'ai',
      agent: agent || 'work_worker',
      content: '',
      reasoning: '',
      tool_calls: [],
      usage: null,
      content_truncated: false,
      streaming: true,
    })
    liveMap.set(id, message)
    liveMessages.value.push(message)
  }
  if (agent) message.agent = agent
  return message
}

function mergeToolCall(message, chunk) {
  if (!chunk) return
  const key = chunk.id || `index-${chunk.index}`
  let call = message.tool_calls.find((item) => (
    chunk.id ? item.id === chunk.id : item.index === chunk.index
  ))
  if (!call) {
    call = { id: chunk.id || key, name: chunk.name || '', args: '', index: chunk.index }
    message.tool_calls.push(call)
  }
  if (chunk.name && !call.name) call.name = chunk.name
  if (typeof chunk.args === 'string') {
    call.args = typeof call.args === 'string' ? call.args + chunk.args : chunk.args
  } else if (chunk.args) {
    call.args = chunk.args
  }
}

function upsertTool(record) {
  if (!record?.trace_id) return
  liveTools.set(record.trace_id, {
    ...(liveTools.get(record.trace_id) || {}),
    ...record,
  })
}

function onEvent(event, data) {
  if (!data) return
  if (event === 'ping' || event === 'run_start') return
  if (event === 'meta') {
    if (data.run_status) status.value = data.run_status
    return
  }
  if (agentFilter.value && data.agent && data.agent !== agentFilter.value) return
  if (event === 'done') {
    status.value = data.status || status.value
    closeStream()
    return
  }
  if (event === 'error') {
    historyError.value = data.detail || '实时流出错'
    return
  }
  if (event === 'tool') {
    upsertTool(data)
    return
  }
  const messageId = data.message_id
  if (!messageId) return
  if (!['token', 'reasoning', 'tool_call', 'message_end'].includes(event)) return

  const message = ensureLive(messageId, data.agent)
  message.streaming = event !== 'message_end'
  if (event === 'token') {
    message.content += data.content || ''
  } else if (event === 'reasoning') {
    message.reasoning += data.content || ''
  } else if (event === 'tool_call') {
    mergeToolCall(message, data.tool_call)
  } else {
    if (typeof data.text === 'string') message.content = data.text
    if (Array.isArray(data.tool_calls)) message.tool_calls = data.tool_calls
    message.content_truncated = Boolean(data.text_truncated)
    message.usage = data.usage || null
    message.streaming = false
  }
}

function backToList() {
  closeStream()
  loadSeq += 1
  mode.value = 'list'
  session.value = null
  agentFilter.value = ''
  history.value = null
  historyError.value = ''
  resetLive()
  loadSessions()
}

onMounted(loadSessions)
onBeforeUnmount(closeStream)
</script>

<template>
  <div class="pg-panel">
    <header class="pg-head">
      <button
          class="back"
          :title="mode === 'detail' ? '返回私有图列表' : '返回会话'"
          @click="mode === 'detail' ? backToList() : emit('back')"
      >
        ←
      </button>
      <div class="head-main">
        <div class="head-title">{{ viewTitle }}</div>
        <div class="head-sub">
          <template v-if="mode === 'detail'">
            <span v-if="status" class="status" :class="status">{{ statusLabel(status) }}</span>
            <span v-if="session">第 {{ session.attempt_no }} 次 · {{ fmtTime(session.created_at) }}</span>
            <span v-if="viewThreadId" class="thread-id" :title="viewThreadId">
              {{ shortThreadId(viewThreadId) }}
            </span>
          </template>
          <template v-else>{{ threadTitle || '当前会话' }}提交的任务</template>
        </div>
      </div>
      <UsageChip v-if="mode === 'detail' && usageTotal && Number(usageTotal.total)" :usage="usageTotal"
                 variant="total" label="Token 用量" />
      <button v-if="mode === 'detail'" class="ghost small" :disabled="historyLoading" @click="refreshDetail">
        刷新
      </button>
      <button v-else class="ghost small" :disabled="listLoading" @click="loadSessions">刷新</button>
    </header>

    <div class="pg-body">
      <template v-if="mode === 'list'">
        <p v-if="listLoading" class="muted pad">加载中…</p>
        <p v-else-if="listError" class="error pad">{{ listError }}</p>
        <p v-else-if="!sessions.length" class="muted pad">本会话还没有私有图任务。</p>
        <div v-else class="session-list">
          <section v-for="item in sessions" :key="item.thread_id" class="session-group">
            <div class="group-head">
              <button class="group-main" title="查看该 run 的全部 Agent" @click="openSession(item, '')">
                <span class="row-main">
                  <span class="row-thread" :title="item.thread_id">
                    <span v-if="item.status === 'running'" class="run-dot"></span>
                    {{ shortThreadId(item.thread_id) }}
                  </span>
                  <span class="row-title">{{ item.title }}</span>
                  <span class="row-sub muted">
                    {{ statusLabel(item.status) }} · 第 {{ item.attempt_no }} 次
                    <template v-if="fmtTime(item.created_at)"> · {{ fmtTime(item.created_at) }}</template>
                  </span>
                </span>
              </button>
              <UsageChip
                  v-if="item.usage && Number(item.usage.total)"
                  :usage="item.usage"
                  variant="total"
                  label="Token 总量"
              />
              <span class="row-status" :class="item.status">{{ statusLabel(item.status) }}</span>
            </div>
            <div class="group-agents">
              <button
                  v-for="spec in agentsForSession(item)"
                  :key="spec.suffix"
                  class="agent-row"
                  @click="openSession(item, spec.key)"
              >
                <span class="agent-row-label">{{ spec.label }}</span>
                <span class="agent-suffix">:{{ spec.suffix }}</span>
                <span class="agent-row-thread" :title="`${item.thread_id}:${spec.suffix}`">
                  {{ shortThreadId(`${item.thread_id}:${spec.suffix}`) }}
                </span>
              </button>
            </div>
          </section>
        </div>
      </template>

      <template v-else>
        <p v-if="historyLoading" class="muted pad">加载历史…</p>
        <p v-if="historyError" class="error pad">{{ historyError }}</p>
        <p v-if="streamNote" class="muted pad">{{ streamNote }}</p>

        <section v-for="section in sections" :key="section.agent" class="agent-block">
          <header class="agent-head">
            <span>{{ section.label }}</span>
            <span class="agent-key muted">{{ section.agent }}</span>
            <span class="agent-right">
              <UsageChip
                  v-if="section.usage && Number(section.usage.total)"
                  :usage="section.usage"
                  variant="total"
                  label="Agent 用量"
              />
              <span
                  v-if="agentThreadId(section.agent)"
                  class="agent-thread"
                  :title="agentThreadId(section.agent)"
              >
                {{ shortThreadId(agentThreadId(section.agent)) }}
              </span>
            </span>
          </header>
          <template
              v-for="(item, index) in section.items"
              :key="item.message.id || `${section.agent}-${index}`"
          >
            <ToolTracePanel
                v-if="item.tools.length"
                :traces="item.tools"
                class="agent-tools"
            />
            <PrivateGraphMessage
                v-if="item.message.role !== 'ai' || item.message.content || item.message.reasoning || item.message.streaming"
                :message="item.message"
            />
          </template>
          <template v-if="section.leftover.length">
            <div class="agent-subhead muted">其他工具</div>
            <ToolTracePanel :traces="section.leftover" :default-open="false" class="agent-tools" />
          </template>
        </section>

        <p v-if="!historyLoading && !sections.length" class="muted pad">
          暂无消息；运行中的内容会实时出现在这里。
        </p>
      </template>
    </div>
  </div>
</template>

<style scoped>
.pg-panel {
  display: flex;
  flex: 1;
  flex-direction: column;
  min-width: 0;
  height: 100%;
}

.pg-head {
  display: flex;
  flex-shrink: 0;
  align-items: center;
  gap: 10px;
  min-height: 52px;
  padding: 8px 16px;
  border-bottom: 1px solid var(--border);
}
.back {
  width: 28px;
  height: 28px;
  padding: 0;
  font-size: 15px;
  color: var(--text-muted);
  background: transparent;
  border: 1px solid var(--border);
  border-radius: 8px;
}
.back:hover {
  color: var(--text);
  border-color: var(--primary);
}
.head-main {
  flex: 1;
  min-width: 0;
}
.head-title {
  overflow: hidden;
  font-size: 14px;
  white-space: nowrap;
  text-overflow: ellipsis;
}
.head-sub {
  display: flex;
  align-items: center;
  gap: 6px;
  margin-top: 2px;
  overflow: hidden;
  font-size: 11.5px;
  color: var(--text-muted);
  white-space: nowrap;
  text-overflow: ellipsis;
}
.status {
  padding: 1px 6px;
  font-size: 11px;
  border: 1px solid var(--border);
  border-radius: 999px;
}
.status.running {
  color: var(--primary);
  border-color: var(--primary);
}
.status.failed,
.status.cancelled,
.status.interrupted {
  color: var(--danger);
}

.pg-body {
  flex: 1;
  min-height: 0;
  padding: 14px 20px 28px;
  overflow-y: auto;
}
.pad {
  margin: 8px 0;
  font-size: 12.5px;
}

.session-list {
  display: flex;
  flex-direction: column;
  gap: 10px;
  max-width: 880px;
  margin: 0 auto;
}
.session-group {
  overflow: hidden;
  background: var(--bg-elevated);
  border: 1px solid var(--border);
  border-radius: 10px;
}
.session-group:hover {
  border-color: var(--primary);
}
.group-head {
  display: flex;
  align-items: center;
  gap: 10px;
  padding-right: 12px;
}
.group-head:hover {
  background: rgba(127, 127, 127, 0.05);
}
.group-main {
  display: flex;
  flex: 1;
  align-items: center;
  min-width: 0;
  padding: 11px 0 11px 14px;
  color: var(--text);
  text-align: left;
  background: transparent;
  border: 0;
}
.group-agents {
  display: flex;
  flex-direction: column;
  gap: 4px;
  padding: 7px;
  background: var(--bg-soft);
  border-top: 1px solid var(--border);
}
.agent-row {
  display: flex;
  align-items: center;
  gap: 8px;
  width: 100%;
  padding: 7px 10px;
  color: var(--text);
  text-align: left;
  background: var(--bg-elevated);
  border: 1px solid var(--border);
  border-radius: 8px;
}
.agent-row:hover {
  border-color: var(--primary);
}
.agent-row-label {
  flex-shrink: 0;
  font-size: 12.5px;
}
.agent-suffix {
  flex-shrink: 0;
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  font-size: 11px;
  color: var(--text-muted);
}
.agent-row-thread {
  max-width: 58%;
  margin-left: auto;
  overflow: hidden;
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  font-size: 10.5px;
  color: var(--text-muted);
  white-space: nowrap;
  text-overflow: ellipsis;
}
.row-main {
  display: flex;
  flex: 1;
  flex-direction: column;
  gap: 3px;
  min-width: 0;
}
.row-title {
  overflow: hidden;
  font-size: 12.5px;
  color: var(--text-muted);
  white-space: nowrap;
  text-overflow: ellipsis;
}
.row-sub {
  font-size: 11.5px;
}
.row-thread,
.agent-thread,
.thread-id {
  overflow: hidden;
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  font-size: 10.5px;
  color: var(--text-muted);
  white-space: nowrap;
  text-overflow: ellipsis;
}
.row-thread {
  font-size: 11.5px;
  color: var(--text);
  opacity: 0.92;
}
.thread-id {
  max-width: 46%;
  margin-left: auto;
  opacity: 0.75;
}
.agent-thread {
  margin-left: 0;
  opacity: 0.7;
}
.row-status {
  flex-shrink: 0;
  padding: 2px 8px;
  font-size: 11px;
  color: var(--text-muted);
  border: 1px solid var(--border);
  border-radius: 999px;
}
.row-status.running {
  color: var(--primary);
  border-color: var(--primary);
}
.run-dot {
  display: inline-block;
  width: 6px;
  height: 6px;
  margin-right: 6px;
  vertical-align: middle;
  background: var(--primary);
  border-radius: 50%;
  animation: run-pulse 1.2s ease-in-out infinite;
}
@keyframes run-pulse {
  0%,
  100% {
    opacity: 1;
  }
  50% {
    opacity: 0.25;
  }
}

.agent-block {
  max-width: 900px;
  margin: 0 auto 18px;
}
.agent-tools {
  margin-bottom: 10px;
}
.agent-head {
  display: flex;
  align-items: center;
  gap: 8px;
  margin: 0 2px 8px;
  font-size: 12.5px;
  color: var(--text);
}
.agent-key {
  font-size: 11px;
}
.agent-right {
  display: flex;
  align-items: center;
  gap: 8px;
  min-width: 0;
  margin-left: auto;
}
.agent-subhead {
  margin: 10px 2px 4px;
  font-size: 11px;
}
.small {
  font-size: 12px;
}
</style>
