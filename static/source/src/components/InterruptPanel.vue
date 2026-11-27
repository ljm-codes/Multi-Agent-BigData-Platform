<script setup>
import { computed, ref } from 'vue'
import { escapeHtml, renderMarkdownLite } from '@/utils/text'

const props = defineProps({
  interrupt: { type: Object, required: true },
})

const emit = defineEmits(['submit', 'open-ide'])

const reason = ref('')

function onClickBody(event) {
  const target = event.target
  if (!(target instanceof Element)) return
  const link = target.closest('a')
  if (!link) return
  const href = link.getAttribute('href') || ''
  if (!href.toLowerCase().startsWith('ide://')) return
  event.preventDefault()
  event.stopPropagation()
  emit('open-ide', href)
}

const isManual = computed(() => props.interrupt.kind === 'manual')
const isTool = computed(() => props.interrupt.kind === 'tool')

/** 工具中断约定：正文可带一个居中的 h1 作标题（submit_task），其余按 markdown 渲染 */
function splitToolText(raw) {
  const text = String(raw || '')
  const match = text.match(/^\s*<h1[^>]*>([\s\S]*?)<\/h1>\s*/i)
  if (!match) return { title: '', body: text }
  return { title: match[1].replace(/<[^>]*>/g, '').trim(), body: text.slice(match[0].length) }
}

const html = computed(() => {
  if (!isTool.value) return renderMarkdownLite(props.interrupt.text || '')
  const { title, body } = splitToolText(props.interrupt.text)
  const head = title ? `<h1 class="tool-title">${escapeHtml(title)}</h1>` : ''
  return head + renderMarkdownLite(body)
})

function allow() {
  emit('submit', { pass: true, msg: '', force_terminate: false })
}

function reject() {
  const msg = reason.value.trim()
  if (!msg) return
  emit('submit', { pass: false, msg, force_terminate: false })
}

function terminate() {
  emit('submit', { pass: false, msg: reason.value.trim() || '人工强制终止', force_terminate: true })
}

function allowTool() {
  emit('submit', { passed: true, reason: null })
}

function rejectTool() {
  const msg = reason.value.trim()
  if (!msg) return
  emit('submit', { passed: false, reason: msg })
}

function autoSubmit() {
  emit('submit', 'yes')
}

function manualSubmit() {
  emit('submit', 'no')
}
</script>

<template>
  <div class="interrupt">
    <div class="head">
      <span class="tag">{{ isTool ? '任务确认' : isManual ? '人工确认' : '提交确认' }}</span>
      <span class="hint">
        {{ isTool
            ? '请核对以下任务内容，确认后才会创建任务；有异议请说明原因，退回调度修改'
            : isManual
                ? '请核对结果后选择：允许继续 / 拒绝并给出建议 / 强制终止'
                : '请选择提交方式' }}
      </span>
    </div>

    <div class="body md" v-html="html" @click="onClickBody"></div>

    <div v-if="isManual || isTool" class="reason">
      <label for="interrupt-reason">
        {{ isTool ? '修改意见（选择“退回修改”时必填）' : '拒绝原因（选择“拒绝”时必填）' }}
      </label>
      <textarea id="interrupt-reason" v-model="reason" rows="2"
                :placeholder="isTool ? '说明任务标题/目标哪里需要调整' : '说明哪里不符合预期'"></textarea>
    </div>

    <div class="actions">
      <template v-if="isTool">
        <button class="primary" @click="allowTool">确认无误，继续</button>
        <button class="ghost" :disabled="!reason.trim()" @click="rejectTool">退回修改</button>
      </template>
      <template v-else-if="isManual">
        <button class="primary" @click="allow">允许</button>
        <button class="ghost" :disabled="!reason.trim()" @click="reject">拒绝</button>
        <button class="ghost danger" @click="terminate">强制终止</button>
      </template>
      <template v-else>
        <button class="primary" @click="autoSubmit">自动提交</button>
        <button class="ghost" @click="manualSubmit">手动提交</button>
      </template>
    </div>
  </div>
</template>

<style scoped>
.interrupt {
  margin: 0 24px 12px;
  padding: 14px 16px;
  background: var(--bg-elevated);
  border: 1px solid var(--primary);
  border-radius: 12px;
}
.head {
  display: flex;
  align-items: center;
  gap: 10px;
  margin-bottom: 10px;
}
.tag {
  padding: 2px 8px;
  font-size: 12px;
  color: #fff;
  background: var(--primary);
  border-radius: 999px;
}
.hint {
  font-size: 12px;
  color: var(--text-muted);
}
.body {
  max-height: 260px;
  overflow-y: auto;
  padding: 10px 12px;
  font-size: 13px;
  line-height: 1.7;
  background: var(--bg);
  border-radius: 8px;
}
.body :deep(pre) {
  margin: 8px 0;
  padding: 10px;
  overflow-x: auto;
  background: var(--bg-elevated);
  border: 1px solid var(--border);
  border-radius: 6px;
}
.body :deep(pre code) {
  padding: 0;
  background: transparent;
  border-radius: 0;
}
.body :deep(code) {
  padding: 1px 4px;
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  font-size: 12px;
  background: var(--bg-elevated);
  border-radius: 4px;
}
.body :deep(a) {
  color: var(--primary);
}
.body :deep(p) {
  margin: 0 0 8px;
}
.body :deep(h1),
.body :deep(h2),
.body :deep(h3),
.body :deep(h4),
.body :deep(h5),
.body :deep(h6) {
  margin: 10px 0 6px;
  font-size: 13px;
}
/* 工具中断（submit_task）的居中任务标题 */
.body :deep(.tool-title) {
  margin: 0 0 10px;
  font-size: 17px;
  font-weight: 700;
  text-align: center;
}
.body :deep(.md-table-wrap) {
  margin: 8px 0;
  overflow-x: auto;
}
.body :deep(table) {
  width: 100%;
  font-size: 12px;
  border-collapse: collapse;
}
.body :deep(table th),
.body :deep(table td) {
  padding: 5px 8px;
  text-align: left;
  border: 1px solid var(--border);
}
.body :deep(pre.mermaid) {
  padding: 0;
  background: transparent;
  border: 0;
}
.body :deep(pre.mermaid-error) {
  padding: 10px;
  white-space: pre-wrap;
  background: var(--bg-elevated);
  border: 1px solid var(--danger);
}
.body :deep(pre.mermaid svg),
.body :deep(pre.mermaid + svg) {
  max-width: 100%;
  height: auto;
}
.reason {
  margin-top: 10px;
}
.reason label {
  display: block;
  margin-bottom: 4px;
  font-size: 12px;
  color: var(--text-muted);
}
.reason textarea {
  width: 100%;
  padding: 8px 10px;
  color: var(--text);
  background: var(--bg);
  border: 1px solid var(--border);
  border-radius: 8px;
  resize: vertical;
  outline: none;
}
.actions {
  display: flex;
  gap: 10px;
  margin-top: 12px;
}
.ghost.danger {
  color: var(--danger);
  border-color: var(--danger);
}
.ghost:disabled {
  cursor: not-allowed;
  opacity: 0.5;
}
</style>
