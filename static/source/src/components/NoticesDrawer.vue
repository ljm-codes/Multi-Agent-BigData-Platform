<script setup>
import { noticeKindLabel, fmtTime, shortId } from '@/utils/work'

defineProps({
  notices: { type: Array, default: () => [] },
  loading: { type: Boolean, default: false },
  error: { type: String, default: '' },
  markingId: { type: String, default: '' },
})
const emit = defineEmits(['close', 'read', 'open-task'])
</script>

<template>
  <Teleport to="body">
    <div class="drawer-mask" @click.self="emit('close')">
      <aside class="drawer">
        <header class="drawer-head">
          <h2>未读消息</h2>
          <button class="ghost small" @click="emit('close')">关闭</button>
        </header>
        <p v-if="loading" class="muted">加载中…</p>
        <p v-else-if="error" class="error">{{ error }}</p>
        <p v-else-if="!notices.length" class="muted">没有未读消息</p>
        <div v-else class="list">
          <article v-for="notice in notices" :key="notice.notice_id" class="item">
            <button class="item-main" @click="emit('open-task', notice)">
              <div class="item-top">
                <span class="kind">{{ noticeKindLabel(notice.kind) }}</span>
                <span class="muted small">{{ fmtTime(notice.created_at) }}</span>
              </div>
              <p class="headline">{{ notice.headline }}</p>
              <p class="muted small">task {{ shortId(notice.task_id) }}</p>
            </button>
            <button
              class="ghost small read"
              :disabled="markingId === notice.notice_id"
              @click="emit('read', notice.notice_id)"
            >
              {{ markingId === notice.notice_id ? '处理中…' : '标为已读' }}
            </button>
          </article>
        </div>
      </aside>
    </div>
  </Teleport>
</template>

<style scoped>
.drawer-mask {
  position: fixed;
  inset: 0;
  z-index: 70;
  display: flex;
  justify-content: flex-end;
  background: rgba(0, 0, 0, 0.45);
}

.drawer {
  display: flex;
  flex-direction: column;
  width: min(420px, 92vw);
  height: 100%;
  padding: 14px 16px;
  overflow-y: auto;
  background: var(--bg);
  border-left: 1px solid var(--border);
}

.drawer-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-bottom: 12px;
}

.drawer-head h2 {
  margin: 0;
  font-size: 15px;
}

.list {
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.item {
  display: flex;
  align-items: flex-start;
  gap: 8px;
  padding: 10px;
  background: var(--bg-elevated);
  border: 1px solid var(--border);
  border-radius: 10px;
}

.item-main {
  flex: 1;
  min-width: 0;
  padding: 0;
  color: var(--text);
  text-align: left;
  background: transparent;
  border: 0;
}

.item-top {
  display: flex;
  align-items: center;
  gap: 8px;
}

.kind {
  padding: 1px 7px;
  font-size: 11px;
  color: #fff;
  background: var(--primary);
  border-radius: 999px;
}

.headline {
  margin: 6px 0 4px;
  font-size: 13px;
  line-height: 1.5;
  white-space: pre-wrap;
  word-break: break-word;
}

.read {
  flex-shrink: 0;
}
</style>
