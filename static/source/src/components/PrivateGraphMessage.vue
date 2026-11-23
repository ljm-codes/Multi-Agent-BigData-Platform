<script setup>
import { computed, ref, watch } from 'vue'
import MarkdownText from '@/components/MarkdownText.vue'
import UsageChip from '@/components/UsageChip.vue'

const props = defineProps({
  message: { type: Object, required: true },
})

const role = computed(() => props.message.role || 'ai')
const isAi = computed(() => role.value === 'ai')
const isHuman = computed(() => role.value === 'human')
const isSystem = computed(() => role.value === 'system')
const isTool = computed(() => role.value === 'tool')

const content = computed(() => String(props.message.content || ''))
const reasoning = computed(() => String(props.message.reasoning || ''))
const hasContent = computed(() => Boolean(content.value.trim()))
const hasReasoning = computed(() => Boolean(reasoning.value.trim()))

// 思考链：正文未到默认展开；正文到达时默认收缩。用户手动点过就不再自动改。
const manual = ref(false)
const reasoningOpen = ref(!hasContent.value)
watch(hasContent, (value) => {
  if (manual.value) return
  reasoningOpen.value = !value
})
function toggleReasoning() {
  manual.value = true
  reasoningOpen.value = !reasoningOpen.value
}
</script>

<template>
  <div class="pg-msg" :class="role">
    <template v-if="isHuman || isSystem">
      <div class="label">{{ isHuman ? '输入' : '系统' }}</div>
      <div class="plain">{{ content }}</div>
    </template>

    <template v-else-if="isTool">
      <div class="tool-head">
        <span>工具返回</span>
        <span v-if="message.name" class="muted">· {{ message.name }}</span>
        <span v-if="message.status" class="tool-status" :class="message.status">{{ message.status }}</span>
      </div>
      <pre class="tool-output">{{ content }}</pre>
    </template>

    <template v-else>
      <div v-if="hasReasoning" class="reasoning">
        <button class="reasoning-head" @click="toggleReasoning">
          <span class="chev">{{ reasoningOpen ? '▾' : '▸' }}</span>
          <span>思考链</span>
        </button>
        <div v-show="reasoningOpen" class="reasoning-body">{{ reasoning }}</div>
      </div>

      <MarkdownText v-if="hasContent" :text="content" class="content" />
      <div v-else-if="message.streaming" class="cursor">▍</div>
      <div v-if="message.content_truncated" class="muted tiny">内容已截断</div>
      <div v-if="message.usage && hasContent" class="usage">
        <UsageChip :usage="message.usage" variant="bubble" />
      </div>
    </template>
  </div>
</template>

<style scoped>
.pg-msg {
  padding: 10px 12px;
  background: var(--bg-elevated);
  border: 1px solid var(--border);
  border-radius: 10px;
}
.pg-msg + .pg-msg {
  margin-top: 8px;
}
.pg-msg.human,
.pg-msg.system {
  background: var(--bg-soft);
  border-style: dashed;
}
.pg-msg.tool {
  background: rgba(127, 127, 127, 0.06);
}

.label {
  margin-bottom: 5px;
  font-size: 11px;
  color: var(--text-muted);
}
.plain {
  max-height: 220px;
  overflow: auto;
  font-size: 12.5px;
  color: var(--text-muted);
  white-space: pre-wrap;
  line-height: 1.6;
}

.reasoning {
  margin-bottom: 8px;
  overflow: hidden;
  background: var(--bg-soft);
  border: 1px solid var(--border);
  border-radius: 8px;
}
.reasoning-head {
  display: flex;
  align-items: center;
  gap: 4px;
  width: 100%;
  padding: 6px 9px;
  font-size: 12px;
  color: var(--text-muted);
  text-align: left;
  background: transparent;
  border: 0;
}
.reasoning-body {
  max-height: 240px;
  padding: 0 10px 8px;
  overflow: auto;
  font-size: 12px;
  color: var(--text-muted);
  white-space: pre-wrap;
  line-height: 1.65;
}
.chev {
  width: 10px;
}

.content {
  font-size: 13.5px;
  line-height: 1.7;
}
.cursor {
  color: var(--primary);
  animation: blink 1s steps(2, start) infinite;
}
@keyframes blink {
  50% {
    opacity: 0;
  }
}

.tool-head {
  display: flex;
  align-items: center;
  gap: 5px;
  margin-bottom: 5px;
  font-size: 12px;
  color: var(--text-muted);
}
.tool-status {
  margin-left: auto;
  font-size: 11px;
}
.tool-status.success {
  color: var(--primary);
}
.tool-status.error {
  color: var(--danger);
}
.tool-output {
  max-height: 240px;
  margin: 0;
  overflow: auto;
  font-size: 12px;
  color: var(--text-muted);
  white-space: pre-wrap;
  word-break: break-word;
}

.usage {
  margin-top: 8px;
}
.tiny {
  font-size: 11px;
}
</style>
