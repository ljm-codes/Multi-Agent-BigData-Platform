<script setup>
import { computed } from 'vue'
import MarkdownText from '@/components/MarkdownText.vue'
import {
  fmtTime,
  shortId,
  taskStatusLabel,
  verifyStatusLabel,
  workspaceStatusLabel,
} from '@/utils/work'

const props = defineProps({
  workspace: { type: Object, default: null },
  tasks: { type: Array, default: () => [] },
  loading: { type: Boolean, default: false },
  error: { type: String, default: '' },
  busy: { type: String, default: '' },
  actionError: { type: String, default: '' },
})
const emit = defineEmits(['verify', 'submit', 'unbind', 'select-task', 'refresh'])

const ready = computed(() => Boolean(
  props.workspace
  && props.workspace.status === 'active'
  && props.workspace.project_date
  && props.workspace.project_name
))
</script>

<template>
  <section class="ws-panel">
    <p v-if="loading" class="muted">加载中…</p>
    <p v-else-if="error" class="error">{{ error }}</p>
    <template v-else-if="workspace">
      <header class="ws-head">
        <div>
          <h2>{{ workspace.title || workspace.workspace_id }}</h2>
          <p class="muted small">
            {{ workspace.app_type || '-' }} · {{ workspace.project_date || '-' }} /
            {{ workspace.project_name || '-' }}
          </p>
        </div>
        <span class="pill">{{ workspaceStatusLabel(workspace.status) }}</span>
        <span class="pill" :class="{ ok: workspace.verify_status === 'passed' }">
          {{ verifyStatusLabel(workspace.verify_status) }}
        </span>
        <button class="ghost small" :disabled="Boolean(busy)" @click="emit('refresh')">刷新</button>
      </header>

      <div class="ws-actions">
        <button class="primary" :disabled="Boolean(busy) || !ready" @click="emit('verify')">
          {{ busy === 'verify' ? '创建中…' : '仅验证' }}
        </button>
        <button class="primary" :disabled="Boolean(busy) || !ready" @click="emit('submit')">
          {{ busy === 'submit' ? '创建中…' : '提交' }}
        </button>
        <button class="ghost danger" :disabled="Boolean(busy)" @click="emit('unbind')">
          解绑工作区
        </button>
        <span v-if="!ready" class="muted small">
          工作区需为 active 且已完成项目初始化
        </span>
      </div>

      <p v-if="actionError" class="error">{{ actionError }}</p>

      <div v-if="workspace.summary" class="ws-summary">
        <MarkdownText :text="workspace.summary" />
      </div>

      <h3 class="section-title">该工作区任务（{{ tasks.length }}）</h3>
      <p v-if="!tasks.length" class="muted">还没有任务</p>
      <div v-else class="ws-tasks">
        <button
          v-for="task in tasks"
          :key="task.task_id"
          class="ws-task"
          @click="emit('select-task', task.task_id)"
        >
          <span class="t-title">{{ task.title || task.task_id }}</span>
          <span class="pill">{{ taskStatusLabel(task.status) }}</span>
          <span class="muted small">
            {{ shortId(task.task_id) }} · {{ fmtTime(task.updated_at) }}
          </span>
          <span v-if="task.headline" class="t-headline">{{ task.headline }}</span>
        </button>
      </div>

      <details class="raw">
        <summary>工作区原始数据</summary>
        <pre>{{ JSON.stringify(workspace, null, 2) }}</pre>
      </details>
    </template>
    <p v-else class="muted">选择一个工作区查看详情</p>
  </section>
</template>

<style scoped>
.ws-panel {
  height: 100%;
  overflow-y: auto;
  padding: 16px 18px;
  background: var(--bg);
}

.ws-head {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  margin-bottom: 12px;
}

.ws-head h2 {
  margin: 0 0 2px;
  font-size: 16px;
}

.pill {
  padding: 2px 8px;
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

.ws-actions {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  margin-bottom: 12px;
}

.ghost.danger {
  color: var(--danger);
  border-color: var(--danger);
}

.ws-summary {
  padding: 10px 12px;
  margin-bottom: 14px;
  background: var(--bg-elevated);
  border: 1px solid var(--border);
  border-radius: 8px;
}

.section-title {
  margin: 0 0 8px;
  font-size: 13px;
}

.ws-tasks {
  display: flex;
  flex-direction: column;
  gap: 6px;
}

.ws-task {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  padding: 9px 10px;
  color: var(--text);
  text-align: left;
  background: var(--bg-elevated);
  border: 1px solid var(--border);
  border-radius: 8px;
}

.ws-task:hover {
  border-color: var(--primary);
}

.t-title {
  font-weight: 600;
}

.t-headline {
  width: 100%;
  overflow: hidden;
  font-size: 12px;
  color: var(--text-muted);
  text-overflow: ellipsis;
  white-space: nowrap;
}

.raw {
  margin-top: 16px;
  font-size: 12px;
  color: var(--text-muted);
}

.raw pre {
  padding: 10px;
  max-height: 260px;
  overflow: auto;
  background: var(--bg-elevated);
  border-radius: 8px;
}
</style>
