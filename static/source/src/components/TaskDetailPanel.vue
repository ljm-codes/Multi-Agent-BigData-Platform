<script setup>
import { computed } from 'vue'
import JsonView from '@/components/JsonView.vue'
import SummaryReader from '@/components/SummaryReader.vue'
import TaskGatePanel from '@/components/TaskGatePanel.vue'
import {
  canCancel,
  fmtTime,
  isTerminal,
  reasonMessage,
  runStatusLabel,
  shortId,
  taskStatusLabel,
} from '@/utils/work'

const props = defineProps({
  detail: { type: Object, default: null },
  loading: { type: Boolean, default: false },
  error: { type: String, default: '' },
  busy: { type: String, default: '' },
  actionError: { type: String, default: '' },
  gateBusy: { type: Boolean, default: false },
  gateError: { type: String, default: '' },
  alreadyViewed: { type: Boolean, default: false },
})
const emit = defineEmits([
  'answer-gate', 'cancel', 'reopen', 'archive', 'unbind',
  'open-workspace', 'summary-viewed', 'refresh',
])

const task = computed(() => props.detail?.task || null)
const run = computed(() => props.detail?.run || null)
const gate = computed(() => props.detail?.gate || null)
const summary = computed(() => props.detail?.latest_summary || null)
const archived = computed(() => Boolean(task.value?.archived_at))
const terminal = computed(() => isTerminal(task.value?.status))
const showCancel = computed(() => Boolean(task.value) && canCancel(task.value.status) && !archived.value)
const showReopen = computed(() => Boolean(task.value) && terminal.value && !archived.value)
const showArchive = computed(() => Boolean(task.value) && terminal.value && !archived.value)
</script>

<template>
  <section class="detail">
    <p v-if="loading" class="muted pad">加载中…</p>
    <p v-else-if="error" class="error pad">{{ error }}</p>
    <p v-else-if="!detail || !task" class="muted pad">选择左侧任务查看详情</p>
    <template v-else>
      <header class="head">
        <div class="title-wrap">
          <h2>{{ task.title || '未命名任务' }}</h2>
          <div class="meta muted small">
            <span>{{ shortId(task.task_id) }}</span>
            <span>attempt {{ task.attempt }}/{{ task.max_attempts }}</span>
            <span v-if="task.archived_at">已归档 {{ fmtTime(task.archived_at) }}</span>
          </div>
        </div>
        <span class="pill" :class="'status-' + task.status">{{ taskStatusLabel(task.status) }}</span>
        <button class="ghost small" :disabled="Boolean(busy)" @click="emit('refresh')">刷新</button>
      </header>

      <div class="workspace">
        <span class="muted small">工作区</span>
        <button
          v-if="detail.workspace"
          class="link"
          @click="emit('open-workspace', detail.workspace.workspace_id)"
        >
          {{ detail.workspace.title || detail.workspace.workspace_id }}
        </button>
        <span v-else class="muted small">-</span>
        <span v-if="detail.workspace" class="muted small">
          {{ detail.workspace.app_type }} · {{ detail.workspace.project_date }} /
          {{ detail.workspace.project_name }}
        </span>
      </div>

      <p v-if="task.status_reason" class="reason muted small">
        状态说明：{{ reasonMessage(task.status_reason) }}
      </p>

      <div class="actions">
        <button v-if="showCancel" class="ghost" :disabled="Boolean(busy)" @click="emit('cancel')">
          {{ busy === 'cancel' ? '取消中…' : '取消任务' }}
        </button>
        <button v-if="showReopen" class="ghost" :disabled="Boolean(busy)" @click="emit('reopen')">
          {{ busy === 'reopen' ? '重开中…' : '重开' }}
        </button>
        <button v-if="showArchive" class="ghost" :disabled="Boolean(busy)" @click="emit('archive')">
          {{ busy === 'archive' ? '归档中…' : '归档' }}
        </button>
        <button class="ghost danger" :disabled="Boolean(busy)" @click="emit('unbind')">
          {{ busy === 'unbind' ? '解绑中…' : '解绑任务' }}
        </button>
      </div>
      <p v-if="actionError" class="error">{{ actionError }}</p>

      <TaskGatePanel
        v-if="gate"
        :gate="gate"
        :busy="gateBusy"
        :error="gateError"
        variant="board"
        @answer="emit('answer-gate', $event)"
      />

      <SummaryReader
        v-if="summary"
        :key="summary.report_id"
        :summary="summary"
        :already-viewed="alreadyViewed"
        @viewed="emit('summary-viewed', $event)"
      />
      <p v-else class="muted small">还没有总结报告</p>

      <section v-if="run" class="block">
        <h3>当前/最近运行</h3>
        <div class="run-head">
          <span class="pill" :class="'run-' + run.status">{{ runStatusLabel(run.status) }}</span>
          <span class="muted small">attempt {{ run.attempt_no }}</span>
          <span v-if="run.outcome" class="muted small">outcome: {{ run.outcome }}</span>
          <span class="muted small">心跳 {{ fmtTime(run.heartbeat_at) }}</span>
        </div>
        <details v-if="run.progress && Object.keys(run.progress).length" class="raw">
          <summary>进度</summary>
          <JsonView :data="run.progress" />
        </details>
      </section>

      <section v-if="task.goal" class="block">
        <h3>任务目标</h3>
        <p class="text">{{ task.goal }}</p>
      </section>
      <section v-if="task.acceptance" class="block">
        <h3>验收标准</h3>
        <p class="text">{{ task.acceptance }}</p>
      </section>
    </template>
  </section>
</template>

<style scoped>
.detail {
  height: 100%;
  overflow-y: auto;
  padding: 16px 18px;
  background: var(--bg);
}

.pad {
  padding: 12px 0;
}

.head {
  display: flex;
  align-items: flex-start;
  gap: 10px;
  margin-bottom: 8px;
}

.title-wrap {
  flex: 1;
  min-width: 0;
}

.head h2 {
  margin: 0 0 3px;
  font-size: 16px;
  line-height: 1.4;
  word-break: break-word;
}

.meta {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
}

.pill {
  flex-shrink: 0;
  padding: 2px 8px;
  font-size: 11px;
  color: var(--text-muted);
  background: var(--bg-elevated);
  border: 1px solid var(--border);
  border-radius: 999px;
}

.status-running,
.status-active,
.run-running {
  color: #2563eb;
  border-color: #2563eb;
}

.status-completed,
.run-ended {
  color: #16a34a;
  border-color: #16a34a;
}

.status-waiting_human,
.status-proposed {
  color: #d97706;
  border-color: #d97706;
}

.status-failed,
.status-cancelled,
.run-failed,
.run-cancelled,
.run-interrupted {
  color: var(--danger);
  border-color: var(--danger);
}

.workspace {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  padding: 8px 10px;
  margin-bottom: 8px;
  background: var(--bg-elevated);
  border: 1px solid var(--border);
  border-radius: 8px;
}

.link {
  padding: 0;
  color: var(--primary);
  background: transparent;
  border: 0;
  text-decoration: underline;
}

.reason {
  margin: 0 0 8px;
}

.actions {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  margin-bottom: 12px;
}

.ghost.danger {
  color: var(--danger);
  border-color: var(--danger);
}

.block {
  margin-top: 16px;
}

.block h3 {
  margin: 0 0 6px;
  font-size: 13px;
}

.text {
  margin: 0;
  font-size: 13px;
  line-height: 1.7;
  white-space: pre-wrap;
  word-break: break-word;
}

.run-head {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
}

.raw {
  margin-top: 8px;
  font-size: 12px;
  color: var(--text-muted);
}

.raw summary {
  cursor: pointer;
}

.raw :deep(.json-node) {
  margin-top: 6px;
  padding: 8px;
  max-height: 220px;
  overflow: auto;
  background: var(--bg-elevated);
  border-radius: 6px;
}
</style>
