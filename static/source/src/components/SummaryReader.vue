<script setup>
import { computed, nextTick, onBeforeUnmount, onMounted, ref } from 'vue'
import MarkdownText from '@/components/MarkdownText.vue'
import { markReportViewed } from '@/api/task'
import { renderMermaid } from '@/utils/mermaid'

const props = defineProps({
  summary: { type: Object, required: true },
  alreadyViewed: { type: Boolean, default: false },
})
const emit = defineEmits(['viewed'])

const DWELL_MS = 5200
const body = ref(null)
const sentinel = ref(null)
const done = ref(Boolean(props.summary?.viewed_at || props.alreadyViewed))
const posting = ref(false)
const error = ref('')
const started = ref(false)
const bottomReached = ref(false)
const visible = ref(document.visibilityState === 'visible')
const covers = computed(() => Boolean(props.summary?.covers_verify))

let alive = true
let timer = null
let startedAt = 0
let remaining = DWELL_MS
let io = null

function schedule(ms) {
  clearTimeout(timer)
  timer = null
  if (!alive || done.value || posting.value || !visible.value) return
  startedAt = performance.now()
  timer = setTimeout(fire, Math.max(0, ms))
}

function startIfReady() {
  if (started.value || done.value || posting.value) return
  if (!alive || !visible.value || !bottomReached.value) return
  started.value = true
  remaining = DWELL_MS
  schedule(remaining)
}

function fire() {
  clearTimeout(timer)
  timer = null
  const reportId = props.summary?.report_id
  if (!alive || done.value || posting.value || !reportId || !visible.value) return
  posting.value = true
  error.value = ''
  markReportViewed(reportId, { read_to_end: true, dwell_ms: DWELL_MS })
    .then((result) => {
      if (!alive) return
      done.value = true
      started.value = false
      emit('viewed', {
        reportId,
        reviewed: Boolean(result?.reviewed),
        read_ms: result?.read_ms ?? DWELL_MS,
      })
    })
    .catch((e) => {
      if (alive) error.value = e?.message || '记录查看失败'
    })
    .finally(() => {
      if (alive) posting.value = false
    })
}

function onVisibility() {
  visible.value = document.visibilityState === 'visible'
  if (!started.value || done.value || posting.value) {
    if (visible.value) startIfReady()
    return
  }
  if (!visible.value) {
    remaining = Math.max(0, remaining - (performance.now() - startedAt))
    clearTimeout(timer)
    timer = null
    return
  }
  if (remaining <= 0) {
    fire()
    return
  }
  schedule(remaining)
}

onMounted(async () => {
  document.addEventListener('visibilitychange', onVisibility)
  await nextTick()
  renderMermaid(body.value).catch(() => {})
  if (sentinel.value) {
    io = new IntersectionObserver(([entry]) => {
      if (!entry?.isIntersecting) return
      bottomReached.value = true
      startIfReady()
    }, { threshold: 0.01 })
    io.observe(sentinel.value)
  }
})

onBeforeUnmount(() => {
  alive = false
  clearTimeout(timer)
  document.removeEventListener('visibilitychange', onVisibility)
  io?.disconnect()
})
</script>

<template>
  <section class="summary">
    <header class="summary-head">
      <strong>最新总结</strong>
      <span v-if="covers" class="chip ok">含验证结果</span>
      <span v-else class="chip">摘要未含验证</span>
      <span class="chip" :class="{ ok: done }">
        {{ done ? '已读' : (started ? '计时中…' : '未读') }}
      </span>
    </header>
    <div ref="body" class="summary-body">
      <MarkdownText :text="summary.content_md || ''" />
    </div>
    <div ref="sentinel" class="summary-sentinel" aria-hidden="true"></div>
    <p v-if="!done" class="hint">滚到摘要底部停留 5 秒自动标记已读</p>
    <p v-if="error" class="error hint">
      {{ error }}
      <button class="ghost small" :disabled="posting" @click="fire">重试</button>
    </p>
    <p v-if="done && covers" class="hint ok">验证结果已视为已读，可直接提交</p>
  </section>
</template>

<style scoped>
.summary {
  padding: 14px 16px;
  margin-bottom: 12px;
  background: var(--bg-elevated);
  border: 1px solid var(--border);
  border-radius: 12px;
}

.summary-head {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  margin-bottom: 10px;
}

.chip {
  padding: 2px 8px;
  font-size: 11px;
  color: var(--text-muted);
  background: var(--bg);
  border: 1px solid var(--border);
  border-radius: 999px;
}

.chip.ok {
  color: #16a34a;
  border-color: #16a34a;
}

.summary-body {
  padding: 10px 12px;
  background: var(--bg);
  border-radius: 8px;
}

.summary-sentinel {
  width: 100%;
  height: 1px;
}

.hint {
  margin: 8px 0 0;
  font-size: 12px;
  color: var(--text-muted);
}

.hint.ok {
  color: #16a34a;
}
</style>
