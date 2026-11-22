<script setup>
import { computed, nextTick, onMounted, ref, watch } from 'vue'
import JsonView from '@/components/JsonView.vue'
import MarkdownText from '@/components/MarkdownText.vue'
import { gateKindLabel } from '@/utils/work'
import { renderMermaid } from '@/utils/mermaid'

const props = defineProps({
  gate: { type: Object, required: true },
  busy: { type: Boolean, default: false },
  error: { type: String, default: '' },
  variant: { type: String, default: 'board' },
})

const emit = defineEmits(['answer', 'view-only'])

const hasInquiry = computed(() => (
  Array.isArray(props.gate?.payload?.info_inquiry)
  && props.gate.payload.info_inquiry.length > 0
))
const kind = computed(() => (hasInquiry.value ? 'info_inquiry' : (props.gate?.kind || 'info')))
const kindLabel = computed(() => gateKindLabel(kind.value))
const question = computed(() => (
  props.gate?.question
  || props.gate?.payload?.title
  || props.gate?.payload?.description
  || '需要人工确认'
))
const payloadMsg = computed(() => String(props.gate?.payload?.msg || ''))
const options = computed(() => {
  if (Array.isArray(props.gate?.options) && props.gate.options.length) return props.gate.options
  if (kind.value === 'submit') return ['提交', '取消']
  if (kind.value === 'proposal') return ['开始', '拒绝']
  if (kind.value === 'retry' || kind.value === 'loop_escalation') return ['换方案重试', '停止']
  return []
})
const isChoice = computed(() => ['submit', 'proposal', 'retry', 'loop_escalation'].includes(kind.value))
const isManual = computed(() => kind.value === 'verify_manual')
const isFreeText = computed(() => kind.value === 'info')
const isInquiry = computed(() => kind.value === 'info_inquiry')
const isChat = computed(() => props.variant === 'chat')

const freeText = ref('')
const reason = ref('')
const activeQuestion = ref(0)
const replies = ref({})
const bodyRef = ref(null)

async function renderBodyMermaid() {
  await nextTick()
  renderMermaid(bodyRef.value).catch(() => {})
}

onMounted(renderBodyMermaid)
watch(payloadMsg, renderBodyMermaid)

const questions = computed(() => (
  Array.isArray(props.gate?.payload?.info_inquiry)
    ? props.gate.payload.info_inquiry.map((item, index) => ({
      id: index,
      question: String(item?.question || ''),
      suggestion: Array.isArray(item?.suggestion) ? item.suggestion : [],
      suggestionIndex: item?.suggestion_index,
    }))
    : []
))
const currentQuestion = computed(() => questions.value[activeQuestion.value] || null)
const inquiryReady = computed(() => (
  questions.value.length > 0
  && questions.value.every((item) => String(replies.value[item.id] ?? '').trim())
))

watch(() => props.gate?.gate_id, () => {
  freeText.value = ''
  reason.value = ''
  activeQuestion.value = 0
  replies.value = {}
})

function pickSuggestion(text) {
  if (!currentQuestion.value || props.busy) return
  replies.value = { ...replies.value, [currentQuestion.value.id]: String(text ?? '') }
}

function setReply(value) {
  if (!currentQuestion.value) return
  replies.value = { ...replies.value, [currentQuestion.value.id]: value }
}

function choose(option) {
  if (props.busy) return
  emit('answer', option)
}

function submitFreeText() {
  const text = freeText.value.trim()
  if (!text || props.busy) return
  emit('answer', text)
}

function submitInquiry() {
  if (!inquiryReady.value || props.busy) return
  emit('answer', questions.value.map((item) => ({
    question: item.question,
    reply: String(replies.value[item.id] ?? '').trim(),
  })))
}

function submitManual(mode) {
  if (props.busy) return
  const text = reason.value.trim()
  if (mode === 'allow') {
    emit('answer', { pass: true, msg: '', force_terminate: false })
    return
  }
  if (mode === 'reject' && !text) return
  emit('answer', {
    pass: false,
    msg: mode === 'terminate' ? (text || '人工强制终止') : text,
    force_terminate: mode === 'terminate',
  })
}

function viewOnly() {
  if (props.busy) return
  emit('view-only')
}
</script>

<template>
  <div class="gate" :class="{ chat: isChat }">
    <div class="gate-head">
      <span class="tag">{{ kindLabel }}</span>
      <span class="question">{{ question }}</span>
      <button v-if="isChat" class="ghost small view-only" :disabled="busy" @click="viewOnly">
        仅查看
      </button>
    </div>

    <p v-if="gate.payload_note" class="gate-note">{{ gate.payload_note }}</p>

    <div v-if="payloadMsg" ref="bodyRef" class="gate-body md-scroll">
      <MarkdownText :text="payloadMsg" />
    </div>

    <div v-if="isInquiry" class="inquiry">
      <div class="q-tabs">
        <button
          v-for="(item, index) in questions"
          :key="item.id"
          :class="['q-tab', { active: index === activeQuestion, done: String(replies[item.id] ?? '').trim() }]"
          :disabled="busy"
          @click="activeQuestion = index"
        >
          {{ index + 1 }}. {{ item.question || '问题' }}
        </button>
      </div>
      <div v-if="currentQuestion" class="q-body">
        <p class="q-text">{{ currentQuestion.question }}</p>
        <div v-if="currentQuestion.suggestion.length" class="suggestions">
          <button
            v-for="(suggestion, index) in currentQuestion.suggestion"
            :key="index"
            :class="['chip', { picked: replies[currentQuestion.id] === suggestion }]"
            :disabled="busy"
            @click="pickSuggestion(suggestion)"
          >
            {{ suggestion }}
          </button>
        </div>
        <textarea
          :value="replies[currentQuestion.id] || ''"
          rows="3"
          :disabled="busy"
          placeholder="填写这个问题的答复"
          @input="setReply($event.target.value)"
        ></textarea>
      </div>
      <div class="gate-actions">
        <button class="primary" :disabled="busy || !inquiryReady" @click="submitInquiry">
          {{ busy ? '提交中…' : '提交全部回答' }}
        </button>
        <span v-if="!inquiryReady" class="muted small">还有问题未填写</span>
      </div>
    </div>

    <div v-else-if="isManual" class="manual">
      <label class="reason-label" for="gate-reason">拒绝原因（拒绝时必填，强制终止可留空）</label>
      <textarea
        id="gate-reason"
        v-model="reason"
        rows="2"
        :disabled="busy"
        placeholder="说明哪里不符合预期"
      ></textarea>
      <div class="gate-actions">
        <button class="primary" :disabled="busy" @click="submitManual('allow')">允许</button>
        <button class="ghost" :disabled="busy || !reason.trim()" @click="submitManual('reject')">拒绝</button>
        <button class="ghost danger" :disabled="busy" @click="submitManual('terminate')">强制终止</button>
      </div>
    </div>

    <div v-else-if="isChoice" class="gate-actions">
      <button
        v-for="option in options"
        :key="option"
        :class="['primary', { danger: ['取消', '拒绝', '停止'].includes(option) }]"
        :disabled="busy"
        @click="choose(option)"
      >
        {{ option }}
      </button>
    </div>

    <div v-else-if="isFreeText" class="free-text">
      <textarea
        v-model="freeText"
        rows="3"
        :disabled="busy"
        placeholder="输入你的答复"
      ></textarea>
      <div class="gate-actions">
        <button class="primary" :disabled="busy || !freeText.trim()" @click="submitFreeText">
          {{ busy ? '提交中…' : '提交答复' }}
        </button>
      </div>
    </div>

    <div v-else class="gate-actions">
      <button
        v-for="option in options"
        :key="option"
        class="ghost"
        :disabled="busy"
        @click="choose(option)"
      >
        {{ option }}
      </button>
    </div>

    <p v-if="error" class="error gate-error">{{ error }}</p>

    <details v-if="gate.payload && Object.keys(gate.payload).length" class="raw">
      <summary>原始数据</summary>
      <JsonView :data="gate.payload" />
    </details>
  </div>
</template>

<style scoped>
.gate {
  margin: 0 0 12px;
  padding: 14px 16px;
  background: var(--bg-elevated);
  border: 1px solid var(--primary);
  border-radius: 12px;
}

.gate.chat {
  margin: 0 24px 12px;
}

.gate-head {
  display: flex;
  align-items: center;
  gap: 10px;
  margin-bottom: 10px;
}

.tag {
  flex-shrink: 0;
  padding: 2px 8px;
  font-size: 12px;
  color: #fff;
  background: var(--primary);
  border-radius: 999px;
}

.question {
  flex: 1;
  font-size: 13px;
  line-height: 1.5;
  white-space: pre-wrap;
  word-break: break-word;
}

.view-only {
  flex-shrink: 0;
}

.gate-body {
  max-height: 300px;
  overflow-y: auto;
  padding: 10px 12px;
  margin-bottom: 10px;
  background: var(--bg);
  border-radius: 8px;
}

.gate-note {
  margin: 0 0 8px;
  font-size: 12px;
  color: var(--danger);
}

.gate-actions {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 10px;
  margin-top: 10px;
}

.primary.danger,
.ghost.danger {
  color: #fff;
  background: var(--danger);
  border-color: var(--danger);
}

.q-tabs {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  margin-bottom: 8px;
}

.q-tab {
  max-width: 100%;
  padding: 5px 10px;
  overflow: hidden;
  font-size: 12px;
  color: var(--text-muted);
  text-overflow: ellipsis;
  white-space: nowrap;
  background: var(--bg);
  border: 1px solid var(--border);
  border-radius: 999px;
}

.q-tab.active,
.q-tab.done {
  color: var(--text);
  border-color: var(--primary);
}

.q-tab.active {
  background: rgba(37, 99, 235, 0.12);
}

.q-body {
  padding: 10px 12px;
  background: var(--bg);
  border-radius: 8px;
}

.q-text {
  margin: 0 0 8px;
  font-size: 13px;
  line-height: 1.6;
  white-space: pre-wrap;
}

.suggestions {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  margin-bottom: 8px;
}

.chip {
  padding: 4px 10px;
  font-size: 12px;
  color: var(--text-muted);
  background: var(--bg-elevated);
  border: 1px solid var(--border);
  border-radius: 999px;
}

.chip.picked {
  color: #fff;
  background: var(--primary);
  border-color: var(--primary);
}

textarea {
  width: 100%;
  padding: 8px 10px;
  color: var(--text);
  background: var(--bg);
  border: 1px solid var(--border);
  border-radius: 8px;
  resize: vertical;
  outline: none;
}

.q-body textarea,
.free-text textarea {
  background: var(--bg-elevated);
}

.reason-label {
  display: block;
  margin-bottom: 4px;
  font-size: 12px;
  color: var(--text-muted);
}

.gate-error {
  margin: 10px 0 0;
}

.raw {
  margin-top: 10px;
  font-size: 12px;
  color: var(--text-muted);
}

.raw summary {
  cursor: pointer;
}

.raw :deep(.json-node) {
  margin-top: 6px;
  padding: 8px;
  max-height: 260px;
  overflow: auto;
  background: var(--bg);
  border-radius: 6px;
}

button:disabled,
textarea:disabled {
  cursor: not-allowed;
  opacity: 0.55;
}
</style>
