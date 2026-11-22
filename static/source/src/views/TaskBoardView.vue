<script setup>
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { listProjects } from '@/api/project'
import {
  answerGate,
  archiveTask,
  cancelTask,
  createTaskWsTicket,
  getTask,
  getWorkspaceCard,
  listNotices,
  listTasks,
  markNoticeRead,
  openTaskSocket,
  reopenTask,
  submitWorkspace,
  unbindTask,
  unbindWorkspace,
  verifyWorkspace,
} from '@/api/task'
import NoticesDrawer from '@/components/NoticesDrawer.vue'
import TaskDetailPanel from '@/components/TaskDetailPanel.vue'
import WorkspaceOverviewPanel from '@/components/WorkspaceOverviewPanel.vue'
import {
  fmtTime,
  reasonMessage,
  shortId,
  taskStatusLabel,
  verifyStatusLabel,
  workspaceStatusLabel,
} from '@/utils/work'

const route = useRoute()
const router = useRouter()

const tab = ref('tasks')
const tasks = ref([])
const tasksLoaded = ref(false)
const taskLoading = ref(false)
const taskError = ref('')
const workspaces = ref([])
const workspacesLoaded = ref(false)
const wsLoading = ref(false)
const wsError = ref('')
const selectedTaskId = ref('')
const selectedWorkspaceId = ref('')
const detail = ref(null)
const detailLoading = ref(false)
const detailError = ref('')
const workspaceCard = ref(null)
const cardLoading = ref(false)
const cardError = ref('')
const filters = ref({ status: '', workspace_id: '', search: '', hideArchived: true })
const notices = ref([])
const noticesLoaded = ref(false)
const noticesLoading = ref(false)
const noticesError = ref('')
const noticesOpen = ref(false)
const markingNoticeId = ref('')
const viewedReports = ref([])
const health = ref({ enabled: null, supervisorRunning: null })
const wsState = ref('closed')
const wsConnError = ref('')
const busy = ref('')
const actionError = ref('')
const gateBusy = ref(false)
const gateError = ref('')
const toasts = ref([])

let socket = null
let disposed = false
let wsRetryTimer = null
let wsRetries = 0
let refreshTimer = null
let pollTimer = null
let taskSeq = 0
let detailSeq = 0
let wsSeq = 0
let cardSeq = 0
let noticeSeq = 0
let autoSelectPending = true
const pendingRefresh = { tasks: false, notices: false, detail: false, card: false, workspaces: false }
const toastTimers = new Map()

const workspaceMap = computed(() => {
  const map = new Map()
  for (const row of workspaces.value) {
    map.set(String(row.project_id || row.workspace_id || ''), row)
  }
  return map
})
const filteredTasks = computed(() => {
  const text = filters.value.search.trim().toLowerCase()
  return tasks.value.filter((row) => {
    if (filters.value.hideArchived && row.archived_at) return false
    if (filters.value.status && row.status !== filters.value.status) return false
    if (filters.value.workspace_id && row.workspace_id !== filters.value.workspace_id) return false
    if (text) {
      const haystack = `${row.title || ''} ${row.headline || ''} ${workspaceName(row.workspace_id)}`.toLowerCase()
      if (!haystack.includes(text)) return false
    }
    return true
  })
})
const unreadCount = computed(() => notices.value.length)
const wsText = computed(() => (
  wsState.value === 'open' ? '实时已连接'
    : wsState.value === 'connecting' ? '实时连接中'
      : '实时已断开'
))
const healthText = computed(() => {
  if (health.value.enabled === false) {
    return '新任务通道未开启：任务不会自动执行，仅可查看和处理已有卡片。'
  }
  if (health.value.enabled === true && health.value.supervisorRunning === false) {
    return '任务通道已开启，但 supervisor 未运行。'
  }
  return ''
})

function workspaceName(workspaceId) {
  const row = workspaceMap.value.get(String(workspaceId || ''))
  return row?.title || row?.project_name || workspaceId || '-'
}

function patchTaskRow(event) {
  const row = tasks.value.find((item) => item.task_id === event.task_id)
  if (!row) return
  if (event.status) row.status = event.status
  if (event.headline !== undefined) row.headline = event.headline
}

async function loadTasks() {
  const seq = ++taskSeq
  taskLoading.value = !tasksLoaded.value
  taskError.value = ''
  try {
    const data = await listTasks({ limit: 50 })
    if (seq !== taskSeq) return
    tasks.value = Array.isArray(data?.tasks) ? data.tasks : []
    tasksLoaded.value = true
    if (autoSelectPending && tab.value === 'tasks' && !selectedTaskId.value
        && !selectedWorkspaceId.value && !route.query.workspace_id && tasks.value.length) {
      autoSelectPending = false
      selectTask(tasks.value[0].task_id)
    }
    if (selectedTaskId.value && !tasks.value.some((row) => row.task_id === selectedTaskId.value)) {
      selectedTaskId.value = ''
      detail.value = null
      syncQuery()
    }
  } catch (e) {
    if (seq === taskSeq && !tasks.value.length) {
      taskError.value = e?.message || '加载任务失败'
    }
  } finally {
    if (seq === taskSeq) taskLoading.value = false
  }
}

async function loadWorkspaces() {
  const seq = ++wsSeq
  wsLoading.value = !workspacesLoaded.value
  wsError.value = ''
  try {
    const data = await listProjects({ limit: 100 })
    if (seq !== wsSeq) return
    workspaces.value = Array.isArray(data?.log_data) ? data.log_data : []
    workspacesLoaded.value = true
    if (selectedWorkspaceId.value
        && !workspaces.value.some((row) => (row.project_id || row.workspace_id) === selectedWorkspaceId.value)) {
      selectedWorkspaceId.value = ''
      workspaceCard.value = null
      syncQuery()
    }
  } catch (e) {
    if (seq === wsSeq && !workspaces.value.length) {
      wsError.value = e?.message || '加载工作区失败'
    }
  } finally {
    if (seq === wsSeq) wsLoading.value = false
  }
}

async function loadNotices() {
  const seq = ++noticeSeq
  noticesLoading.value = !noticesLoaded.value
  noticesError.value = ''
  try {
    const [pending, presented] = await Promise.all([
      listNotices({ status: 'pending', limit: 50 }),
      listNotices({ status: 'presented', limit: 50 }),
    ])
    if (seq !== noticeSeq) return
    const map = new Map()
    for (const item of [...(pending?.notices || []), ...(presented?.notices || [])]) {
      if (item?.notice_id) map.set(item.notice_id, item)
    }
    notices.value = [...map.values()]
      .filter((item) => item.status !== 'read')
      .sort((a, b) => String(b.created_at || '').localeCompare(String(a.created_at || '')))
    noticesLoaded.value = true
  } catch (e) {
    if (seq === noticeSeq && !notices.value.length) {
      noticesError.value = e?.message || '加载消息失败'
    }
  } finally {
    if (seq === noticeSeq) noticesLoading.value = false
  }
}

async function loadDetail(taskId = selectedTaskId.value) {
  if (!taskId) {
    detail.value = null
    return
  }
  const seq = ++detailSeq
  detailLoading.value = !detail.value
  detailError.value = ''
  try {
    const data = await getTask(taskId)
    if (seq !== detailSeq || selectedTaskId.value !== taskId) return
    detail.value = data || null
  } catch (e) {
    if (seq !== detailSeq || selectedTaskId.value !== taskId) return
    if (!detail.value) detailError.value = e?.message || '加载任务详情失败'
    if (String(e?.message || '').includes('不存在')) {
      selectedTaskId.value = ''
      detail.value = null
      syncQuery()
    }
  } finally {
    if (seq === detailSeq) detailLoading.value = false
  }
}

async function loadWorkspaceCard(workspaceId = selectedWorkspaceId.value) {
  if (!workspaceId) {
    workspaceCard.value = null
    return
  }
  const seq = ++cardSeq
  cardLoading.value = !workspaceCard.value
  cardError.value = ''
  try {
    const data = await getWorkspaceCard(workspaceId)
    if (seq !== cardSeq || selectedWorkspaceId.value !== workspaceId) return
    workspaceCard.value = data || null
  } catch (e) {
    if (seq !== cardSeq || selectedWorkspaceId.value !== workspaceId) return
    if (!workspaceCard.value) cardError.value = e?.message || '加载工作区卡片失败'
  } finally {
    if (seq === cardSeq) cardLoading.value = false
  }
}

function refreshAll() {
  loadTasks()
  loadWorkspaces()
  loadNotices()
  if (selectedTaskId.value) loadDetail()
  if (selectedWorkspaceId.value) loadWorkspaceCard()
}

function syncQuery() {
  const query = {}
  if (selectedTaskId.value) query.task_id = selectedTaskId.value
  else if (selectedWorkspaceId.value) query.workspace_id = selectedWorkspaceId.value
  router.replace({ path: route.path, query }).catch(() => {})
}

function selectTask(taskId, { sync = true } = {}) {
  const id = String(taskId || '')
  if (!id || id === selectedTaskId.value) return
  autoSelectPending = false
  selectedTaskId.value = id
  selectedWorkspaceId.value = ''
  workspaceCard.value = null
  detail.value = null
  detailError.value = ''
  actionError.value = ''
  gateError.value = ''
  tab.value = 'tasks'
  if (sync) syncQuery()
  loadDetail(id)
}

function selectWorkspace(workspaceId, { sync = true } = {}) {
  const id = String(workspaceId || '')
  if (!id) return
  autoSelectPending = false
  selectedWorkspaceId.value = id
  selectedTaskId.value = ''
  detail.value = null
  workspaceCard.value = null
  cardError.value = ''
  actionError.value = ''
  gateError.value = ''
  tab.value = 'workspaces'
  if (sync) syncQuery()
  loadWorkspaceCard(id)
}

function switchTab(next) {
  tab.value = next
  if (next === 'tasks') {
    if (!selectedTaskId.value && tasks.value.length) {
      selectTask(tasks.value[0].task_id)
    } else if (selectedTaskId.value) {
      loadDetail()
    } else {
      selectedWorkspaceId.value = ''
      workspaceCard.value = null
      syncQuery()
    }
  } else {
    selectedTaskId.value = ''
    detail.value = null
    if (!selectedWorkspaceId.value && workspaces.value.length) {
      selectWorkspace(workspaces.value[0].project_id || workspaces.value[0].workspace_id)
    } else if (selectedWorkspaceId.value) {
      syncQuery()
      loadWorkspaceCard()
    } else {
      syncQuery()
    }
  }
}

function bump(flags) {
  Object.assign(pendingRefresh, flags)
  clearTimeout(refreshTimer)
  refreshTimer = setTimeout(flushRefresh, 600)
}

function flushRefresh() {
  const current = { ...pendingRefresh }
  for (const key of Object.keys(pendingRefresh)) pendingRefresh[key] = false
  if (current.tasks) loadTasks()
  if (current.workspaces) loadWorkspaces()
  if (current.notices) loadNotices()
  if (current.detail && selectedTaskId.value) loadDetail()
  if (current.card && selectedWorkspaceId.value) loadWorkspaceCard()
}

function closeSocket() {
  if (!socket) return
  const current = socket
  socket = null
  current.onopen = null
  current.onmessage = null
  current.onclose = null
  current.onerror = null
  try {
    current.close()
  } catch {
    /* 忽略 */
  }
}

function scheduleReconnect(minDelay = null) {
  if (disposed) return
  const delay = minDelay ?? Math.min(1000 * 2 ** wsRetries, 15000)
  wsRetries = Math.min(wsRetries + 1, 5)
  clearTimeout(wsRetryTimer)
  wsRetryTimer = setTimeout(connectWs, delay)
}

async function connectWs() {
  if (disposed) return
  closeSocket()
  clearTimeout(wsRetryTimer)
  wsRetryTimer = null
  wsState.value = 'connecting'
  wsConnError.value = ''
  try {
    const info = await createTaskWsTicket()
    health.value = {
      enabled: info?.enabled ?? null,
      supervisorRunning: info?.supervisor_running ?? null,
    }
    if (!info?.ticket) throw new Error('未拿到任务板连接凭证')
    const ws = openTaskSocket(info.ticket)
    socket = ws
    ws.onopen = () => {
      wsState.value = 'open'
      wsRetries = 0
      refreshAll()
    }
    ws.onmessage = (event) => {
      try {
        handleWsEvent(JSON.parse(event.data))
      } catch {
        /* 非 JSON 消息忽略 */
      }
    }
    ws.onclose = (event) => {
      if (socket !== ws) return
      socket = null
      wsState.value = 'closed'
      scheduleReconnect(event?.code === 1008 || event?.code === 4008 ? 5000 : null)
    }
    ws.onerror = () => {}
  } catch (e) {
    wsState.value = 'closed'
    wsConnError.value = e?.message || '实时连接失败'
    scheduleReconnect()
  }
}

function handleWsEvent(event) {
  if (!event || !event.type) return
  if (event.type === 'gate') {
    patchTaskRow(event)
    bump({ tasks: true, notices: true, detail: event.task_id === selectedTaskId.value })
    pushToast({
      key: `gate:${event.gate_id || event.task_id}`,
      title: '任务等待确认',
      desc: '有一个确认项需要处理',
      taskId: event.task_id,
    })
  } else if (event.type === 'task') {
    patchTaskRow(event)
    bump({
      tasks: true,
      notices: true,
      workspaces: true,
      detail: event.task_id === selectedTaskId.value,
      card: true,
    })
  } else if (event.type === 'reminder') {
    bump({ tasks: true, notices: true, detail: event.task_id === selectedTaskId.value })
    pushToast({
      key: `reminder:${event.gate_id || event.task_id}`,
      title: '任务提醒',
      desc: event.headline || '有任务等待处理',
      taskId: event.task_id,
    })
  }
}

function pushToast({ key, title, desc, taskId }) {
  const dedupe = String(key || `${taskId}:${title}`)
  const existing = toasts.value.find((item) => item.key === dedupe)
  if (existing) {
    clearTimeout(toastTimers.get(existing.id))
    existing.desc = desc
    existing.createdAt = Date.now()
    toastTimers.set(existing.id, setTimeout(() => removeToast(existing.id), 20000))
    return
  }
  const id = `${Date.now()}-${Math.random().toString(16).slice(2)}`
  toasts.value.push({ id, key: dedupe, title, desc, taskId, createdAt: Date.now() })
  while (toasts.value.length > 4) {
    const dropped = toasts.value.shift()
    clearTimeout(toastTimers.get(dropped.id))
    toastTimers.delete(dropped.id)
  }
  toastTimers.set(id, setTimeout(() => removeToast(id), 20000))
}

function removeToast(id) {
  clearTimeout(toastTimers.get(id))
  toastTimers.delete(id)
  toasts.value = toasts.value.filter((item) => item.id !== id)
}

function openToast(toast) {
  if (toast.taskId) selectTask(toast.taskId)
  removeToast(toast.id)
}

function startPolling() {
  stopPolling()
  if (document.visibilityState === 'visible') {
    pollTimer = setInterval(() => {
      if (document.visibilityState === 'visible') refreshAll()
    }, 20000)
  }
}

function stopPolling() {
  clearInterval(pollTimer)
  pollTimer = null
}

function onVisibility() {
  if (document.visibilityState === 'visible') {
    refreshAll()
    startPolling()
    if (!socket && wsState.value !== 'connecting') connectWs()
  } else {
    stopPolling()
  }
}

function ensureOk(result, fallback = '操作失败') {
  if (result && (result.ok === false || result.accepted === false)) {
    throw new Error(reasonMessage(result.reason, fallback))
  }
  return result
}

async function runAction(label, fn) {
  if (busy.value) return
  busy.value = label
  actionError.value = ''
  try {
    await fn()
  } catch (e) {
    actionError.value = e?.data?.reason
      ? reasonMessage(e.data.reason, e?.message || '操作失败')
      : (e?.message || '操作失败')
  } finally {
    busy.value = ''
  }
}

function doCancel() {
  if (!detail.value?.task) return
  const running = detail.value.task.status === 'running'
  const text = running
    ? '请求取消正在运行的任务？将在安全点停止。'
    : `取消任务「${detail.value.task.title || detail.value.task.task_id}」？`
  if (!window.confirm(text)) return
  runAction('cancel', async () => {
    ensureOk(await cancelTask(detail.value.task.task_id), '取消失败')
    pushToast({ key: `action:${Date.now()}`, title: '任务已取消', desc: '取消请求已提交' })
    await Promise.all([loadDetail(), loadTasks(), loadNotices()])
    if (selectedWorkspaceId.value) await loadWorkspaceCard()
  })
}

function doReopen() {
  if (!detail.value?.task) return
  if (!window.confirm('重开任务会把 attempt 归零，确定？')) return
  runAction('reopen', async () => {
    ensureOk(await reopenTask(detail.value.task.task_id), '重开失败')
    pushToast({ key: `action:${Date.now()}`, title: '任务已重开', desc: '已重新进入队列' })
    await Promise.all([loadDetail(), loadTasks(), loadNotices()])
  })
}

function doArchive() {
  if (!detail.value?.task) return
  if (!window.confirm('归档后任务仍保留，确定归档？')) return
  runAction('archive', async () => {
    ensureOk(await archiveTask(detail.value.task.task_id), '归档失败')
    pushToast({ key: `action:${Date.now()}`, title: '任务已归档', desc: '' })
    await Promise.all([loadDetail(), loadTasks(), loadNotices()])
  })
}

function doUnbind() {
  if (!detail.value?.task) return
  if (!window.confirm('解绑会删除报告、确认项、通知与 worker 线程，仅保留精简任务卡，不可恢复。')) return
  const taskId = detail.value.task.task_id
  runAction('unbind', async () => {
    ensureOk(await unbindTask(taskId), '解绑失败')
    selectedTaskId.value = ''
    detail.value = null
    syncQuery()
    pushToast({ key: `action:${Date.now()}`, title: '任务已解绑', desc: '相关明细已删除' })
    await Promise.all([loadTasks(), loadNotices()])
  })
}

function doVerify() {
  const workspace = workspaceCard.value?.workspace
  if (!workspace) return
  if (!window.confirm('仅验证现有项目，不会运行开发 Agent，确定？')) return
  runAction('verify', async () => {
    const result = ensureOk(await verifyWorkspace(workspace.workspace_id, {}), '创建验证任务失败')
    pushToast({ key: `action:${Date.now()}`, title: '验证任务已创建', desc: shortId(result.task_id) })
    if (result.task_id) {
      tab.value = 'tasks'
      selectTask(result.task_id)
    }
    await Promise.all([loadTasks(), loadWorkspaces(), loadNotices()])
  })
}

function doSubmit() {
  const workspace = workspaceCard.value?.workspace
  if (!workspace) return
  if (!window.confirm('提交现有项目；若验证未读或未通过，会先打开确认门，确定？')) return
  runAction('submit', async () => {
    const result = ensureOk(await submitWorkspace(workspace.workspace_id, {}), '创建提交任务失败')
    if (result.status === 'waiting_human' || result.gate_id) {
      pushToast({
        key: `action:${Date.now()}`,
        title: '需要确认后才会提交',
        desc: '请处理新任务上的提交确认项',
        taskId: result.task_id,
      })
    } else {
      pushToast({ key: `action:${Date.now()}`, title: '提交任务已创建', desc: shortId(result.task_id) })
    }
    if (result.task_id) {
      tab.value = 'tasks'
      selectTask(result.task_id)
    }
    await Promise.all([loadTasks(), loadWorkspaces(), loadNotices()])
  })
}

function doUnbindWorkspace() {
  const workspace = workspaceCard.value?.workspace
  if (!workspace) return
  if (!window.confirm('将逐个解绑该工作区所有任务并归档工作区，不可恢复，确定？')) return
  runAction('unbind-workspace', async () => {
    ensureOk(await unbindWorkspace(workspace.workspace_id), '解绑工作区失败')
    selectedWorkspaceId.value = ''
    workspaceCard.value = null
    syncQuery()
    pushToast({ key: `action:${Date.now()}`, title: '工作区已解绑', desc: '' })
    await Promise.all([loadWorkspaces(), loadTasks(), loadNotices()])
  })
}

async function onGateAnswer(answer) {
  const gate = detail.value?.gate
  if (!gate || gateBusy.value) return
  gateBusy.value = true
  gateError.value = ''
  try {
    await answerGate(gate.gate_id, answer)
    pushToast({ key: `gate:${gate.gate_id}`, title: '已提交确认', desc: '任务状态正在更新' })
    await Promise.all([loadDetail(), loadTasks(), loadNotices()])
    if (selectedWorkspaceId.value) await loadWorkspaceCard()
  } catch (e) {
    gateError.value = e?.data?.reason
      ? reasonMessage(e.data.reason, e?.message || '答复失败')
      : (e?.message || '答复失败')
    if (String(e?.message || '').includes('gate_not_open')) {
      await loadDetail()
    }
  } finally {
    gateBusy.value = false
  }
}

async function autoReadTaskNotices(taskId) {
  if (!taskId) return
  const targets = notices.value.filter((item) => (
    item.task_id === taskId && !['gate', 'reminder'].includes(item.kind)
  ))
  for (const item of targets) {
    try {
      await markNoticeRead(item.notice_id)
      notices.value = notices.value.filter((row) => row.notice_id !== item.notice_id)
    } catch {
      /* 自动收口失败不阻塞阅读 */
    }
  }
}

function onSummaryViewed({ reportId, reviewed }) {
  if (!viewedReports.value.includes(reportId)) viewedReports.value.push(reportId)
  if (detail.value?.latest_summary?.report_id === reportId) {
    detail.value.latest_summary.viewed_at = new Date().toISOString()
  }
  autoReadTaskNotices(detail.value?.task?.task_id)
  pushToast({
    key: `viewed:${reportId}`,
    title: reviewed ? '验证结果已标记已读' : '总结已标记已读',
    desc: reviewed ? '现在可以直接提交' : '',
  })
}

function openTaskFromNotice(notice) {
  noticesOpen.value = false
  const taskId = typeof notice === 'string' ? notice : notice?.task_id
  if (taskId) selectTask(taskId)
  // 打开任务即为查看；gate/reminder 保持未读，直到真正答复
  if (notice && typeof notice === 'object'
      && !['gate', 'reminder'].includes(notice.kind) && notice.notice_id) {
    readNotice(notice.notice_id)
  }
}

async function readNotice(noticeId) {
  if (markingNoticeId.value) return
  markingNoticeId.value = noticeId
  noticesError.value = ''
  try {
    await markNoticeRead(noticeId)
    notices.value = notices.value.filter((item) => item.notice_id !== noticeId)
  } catch (e) {
    noticesError.value = e?.message || '标记已读失败'
  } finally {
    markingNoticeId.value = ''
  }
}

watch(
  () => [route.query.task_id, route.query.workspace_id],
  ([taskId, workspaceId]) => {
    const tid = String(taskId || '')
    const wid = String(workspaceId || '')
    if (tid && tid !== selectedTaskId.value) selectTask(tid, { sync: false })
    else if (!tid && wid && wid !== selectedWorkspaceId.value) selectWorkspace(wid, { sync: false })
  },
)

onMounted(() => {
  const tid = String(route.query.task_id || '')
  const wid = String(route.query.workspace_id || '')
  if (tid) selectTask(tid, { sync: false })
  else if (wid) selectWorkspace(wid, { sync: false })
  else autoSelectPending = true
  loadTasks()
  loadWorkspaces()
  loadNotices()
  connectWs()
  startPolling()
  document.addEventListener('visibilitychange', onVisibility)
})

onBeforeUnmount(() => {
  disposed = true
  closeSocket()
  clearTimeout(wsRetryTimer)
  clearTimeout(refreshTimer)
  stopPolling()
  for (const timer of toastTimers.values()) clearTimeout(timer)
  toastTimers.clear()
  document.removeEventListener('visibilitychange', onVisibility)
})
</script>

<template>
  <div class="task-board">
    <header class="board-head">
      <nav class="tabs">
        <button :class="['tab', { active: tab === 'tasks' }]" @click="switchTab('tasks')">
          任务
          <span class="count">{{ tasks.length }}</span>
        </button>
        <button :class="['tab', { active: tab === 'workspaces' }]" @click="switchTab('workspaces')">
          工作区
          <span class="count">{{ workspaces.length }}</span>
        </button>
      </nav>
      <div class="head-actions">
        <span class="ws-state" :class="wsState">{{ wsText }}</span>
        <button class="ghost small" @click="refreshAll">刷新</button>
        <button class="ghost small" @click="noticesOpen = true">
          未读 {{ unreadCount > 99 ? '99+' : unreadCount }}
        </button>
      </div>
    </header>

    <p v-if="healthText" class="banner">{{ healthText }}</p>
    <p v-if="wsConnError" class="banner error">{{ wsConnError }}</p>

    <main v-if="tab === 'tasks'" class="layout">
      <aside class="list-pane">
        <div class="filters">
          <select v-model="filters.status">
            <option value="">全部状态</option>
            <option value="proposed">待审批</option>
            <option value="active">排队中</option>
            <option value="running">运行中</option>
            <option value="waiting_human">待人工</option>
            <option value="blocked">阻塞</option>
            <option value="completed">已完成</option>
            <option value="failed">失败</option>
            <option value="cancelled">已取消</option>
          </select>
          <select v-model="filters.workspace_id">
            <option value="">全部工作区</option>
            <option v-for="row in workspaces" :key="row.project_id || row.workspace_id"
                    :value="row.project_id || row.workspace_id">
              {{ row.title || row.project_name || row.project_id }}
            </option>
          </select>
          <input v-model="filters.search" type="search" placeholder="搜索标题 / headline" />
          <label class="check">
            <input v-model="filters.hideArchived" type="checkbox" />
            隐藏已归档
          </label>
        </div>

        <p v-if="taskLoading" class="muted pad">加载中…</p>
        <p v-else-if="taskError" class="error pad">{{ taskError }}</p>
        <p v-else-if="!filteredTasks.length" class="muted pad">没有符合条件的任务</p>
        <div v-else class="task-rows">
          <button
            v-for="row in filteredTasks"
            :key="row.task_id"
            :class="['task-row', { active: row.task_id === selectedTaskId }]"
            @click="selectTask(row.task_id)"
          >
            <div class="row-top">
              <span class="pill" :class="'status-' + row.status">{{ taskStatusLabel(row.status) }}</span>
              <span class="row-title">{{ row.title || row.task_id }}</span>
            </div>
            <p v-if="row.headline" class="headline">{{ row.headline }}</p>
            <div class="row-meta muted small">
              <span>{{ workspaceName(row.workspace_id) }}</span>
              <span>attempt {{ row.attempt }}/{{ row.max_attempts }}</span>
              <span v-if="row.archived_at">已归档</span>
              <span>{{ fmtTime(row.updated_at) }}</span>
            </div>
          </button>
          <p class="muted small pad">最多显示最近 50 条，可用筛选缩小范围。</p>
        </div>
      </aside>

      <TaskDetailPanel
        class="detail-pane"
        :detail="detail"
        :loading="detailLoading"
        :error="detailError"
        :busy="busy"
        :action-error="actionError"
        :gate-busy="gateBusy"
        :gate-error="gateError"
        :already-viewed="Boolean(detail?.latest_summary && viewedReports.includes(detail.latest_summary.report_id))"
        @answer-gate="onGateAnswer"
        @cancel="doCancel"
        @reopen="doReopen"
        @archive="doArchive"
        @unbind="doUnbind"
        @open-workspace="selectWorkspace"
        @summary-viewed="onSummaryViewed"
        @refresh="loadDetail()"
      />
    </main>

    <main v-else class="layout">
      <aside class="list-pane">
        <p v-if="wsLoading" class="muted pad">加载中…</p>
        <p v-else-if="wsError" class="error pad">{{ wsError }}</p>
        <p v-else-if="!workspaces.length" class="muted pad">还没有工作区</p>
        <div v-else class="ws-rows">
          <button
            v-for="row in workspaces"
            :key="row.project_id || row.workspace_id"
            :class="['ws-row', { active: (row.project_id || row.workspace_id) === selectedWorkspaceId }]"
            @click="selectWorkspace(row.project_id || row.workspace_id)"
          >
            <div class="row-top">
              <span class="row-title">{{ row.title || row.project_name || row.project_id }}</span>
              <span class="pill">{{ workspaceStatusLabel(row.status) }}</span>
            </div>
            <div class="row-meta muted small">
              <span>{{ row.app_type || '-' }}</span>
              <span>{{ row.project_date || '-' }} / {{ row.project_name || '-' }}</span>
            </div>
            <div class="row-meta muted small">
              <span class="pill" :class="{ ok: row.verify_status === 'passed' }">
                {{ verifyStatusLabel(row.verify_status) }}
              </span>
              <span>{{ fmtTime(row.updated_at) }}</span>
            </div>
          </button>
          <p class="muted small pad">最多显示最近 100 个工作区。</p>
        </div>
      </aside>

      <WorkspaceOverviewPanel
        class="detail-pane"
        :workspace="workspaceCard?.workspace || null"
        :tasks="workspaceCard?.tasks || []"
        :loading="cardLoading"
        :error="cardError"
        :busy="busy"
        :action-error="actionError"
        @verify="doVerify"
        @submit="doSubmit"
        @unbind="doUnbindWorkspace"
        @select-task="selectTask"
        @refresh="loadWorkspaceCard()"
      />
    </main>

    <NoticesDrawer
      v-if="noticesOpen"
      :notices="notices"
      :loading="noticesLoading"
      :error="noticesError"
      :marking-id="markingNoticeId"
      @close="noticesOpen = false"
      @read="readNotice"
      @open-task="openTaskFromNotice"
    />

    <div class="toast-stack">
      <div v-for="toast in toasts" :key="toast.id" class="toast" @click="openToast(toast)">
        <div class="toast-head">
          <strong>{{ toast.title }}</strong>
          <button class="ghost small" @click.stop="removeToast(toast.id)">×</button>
        </div>
        <p v-if="toast.desc" class="toast-desc">{{ toast.desc }}</p>
      </div>
    </div>
  </div>
</template>

<style scoped>
.task-board {
  display: flex;
  flex-direction: column;
  height: 100%;
  min-height: 0;
  background: var(--bg);
}

.board-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding: 8px 14px;
  border-bottom: 1px solid var(--border);
}

.tabs {
  display: flex;
  gap: 4px;
}

.tab {
  padding: 6px 10px;
  font-size: 13px;
  color: var(--text-muted);
  background: transparent;
  border: 1px solid transparent;
  border-radius: 8px;
}

.tab.active {
  color: var(--text);
  background: var(--bg-elevated);
  border-color: var(--border);
}

.count {
  margin-left: 4px;
  font-size: 11px;
  color: var(--text-muted);
}

.head-actions {
  display: flex;
  align-items: center;
  gap: 8px;
}

.ws-state {
  font-size: 12px;
  color: var(--text-muted);
}

.ws-state.open {
  color: #16a34a;
}

.ws-state.connecting {
  color: #d97706;
}

.ws-state.closed {
  color: var(--danger);
}

.banner {
  margin: 0;
  padding: 7px 14px;
  font-size: 12px;
  color: #92400e;
  background: rgba(245, 158, 11, 0.12);
  border-bottom: 1px solid var(--border);
}

.banner.error {
  color: var(--danger);
}

.layout {
  display: flex;
  flex: 1;
  min-height: 0;
}

.list-pane {
  display: flex;
  flex-direction: column;
  width: 360px;
  min-width: 280px;
  border-right: 1px solid var(--border);
  overflow-y: auto;
}

.detail-pane {
  flex: 1;
  min-width: 0;
}

.filters {
  display: flex;
  flex-direction: column;
  gap: 6px;
  padding: 10px;
  border-bottom: 1px solid var(--border);
}

.filters select,
.filters input[type='search'] {
  width: 100%;
  padding: 6px 8px;
  color: var(--text);
  background: var(--bg-elevated);
  border: 1px solid var(--border);
  border-radius: 7px;
}

.check {
  display: flex;
  align-items: center;
  gap: 6px;
  font-size: 12px;
  color: var(--text-muted);
}

.task-rows,
.ws-rows {
  display: flex;
  flex-direction: column;
  gap: 4px;
  padding: 8px;
}

.task-row,
.ws-row {
  display: flex;
  flex-direction: column;
  gap: 4px;
  padding: 9px 10px;
  color: var(--text);
  text-align: left;
  background: transparent;
  border: 1px solid transparent;
  border-radius: 8px;
}

.task-row:hover,
.ws-row:hover {
  background: var(--bg-elevated);
}

.task-row.active,
.ws-row.active {
  background: var(--bg-elevated);
  border-color: var(--primary);
}

.row-top,
.row-meta {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px;
}

.row-title {
  flex: 1;
  min-width: 0;
  overflow: hidden;
  font-weight: 600;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.headline {
  margin: 0;
  overflow: hidden;
  font-size: 12px;
  color: var(--text-muted);
  text-overflow: ellipsis;
  white-space: nowrap;
}

.pill {
  flex-shrink: 0;
  padding: 1px 7px;
  font-size: 11px;
  color: var(--text-muted);
  background: var(--bg-elevated);
  border: 1px solid var(--border);
  border-radius: 999px;
}

.pill.ok {
  color: #16a34a;
  border-color: #16a34a;
}

.status-running,
.status-active {
  color: #2563eb;
  border-color: #2563eb;
}

.status-completed {
  color: #16a34a;
  border-color: #16a34a;
}

.status-waiting_human,
.status-proposed {
  color: #d97706;
  border-color: #d97706;
}

.status-failed,
.status-cancelled {
  color: var(--danger);
  border-color: var(--danger);
}

.pad {
  padding: 12px 10px;
}

.toast-stack {
  position: fixed;
  right: 18px;
  bottom: 18px;
  z-index: 80;
  display: flex;
  flex-direction: column;
  gap: 8px;
  width: min(340px, 90vw);
}

.toast {
  padding: 10px 12px;
  cursor: pointer;
  background: var(--bg-elevated);
  border: 1px solid var(--primary);
  border-radius: 10px;
  box-shadow: 0 8px 22px rgba(0, 0, 0, 0.35);
}

.toast-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
}

.toast-head strong {
  font-size: 13px;
}

.toast-desc {
  margin: 4px 0 0;
  font-size: 12px;
  color: var(--text-muted);
  white-space: pre-wrap;
}

@media (max-width: 1000px) {
  .layout {
    flex-direction: column;
  }

  .list-pane {
    width: 100%;
    max-height: 42%;
    border-right: 0;
    border-bottom: 1px solid var(--border);
  }
}
</style>
