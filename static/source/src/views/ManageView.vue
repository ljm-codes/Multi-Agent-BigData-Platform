<script setup>
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { useUserStore } from '@/stores/user'

const router = useRouter()
const route = useRoute()
const user = useUserStore()

const collapsed = ref(localStorage.getItem('manage-collapsed') === '1')
const sidebarWidth = ref(Number(localStorage.getItem('manage-side-width')) || 220)
const resizing = ref(false)

const floors = computed(() => {
  const items = [
    { key: 'cluster', label: '集群环境', icon: '🌐', path: '/manage/cluster' },
    { key: 'project', label: '项目', icon: '📁', path: '/manage/project' },
    { key: 'task', label: '任务板', icon: '📋', path: '/manage/task' },
  ]
  if (Number(user.permission ?? 0) >= 1) {
    items.push({ key: 'ops', label: '运维看板', icon: '🛠', path: '/manage/ops' })
  }
  items.push({ key: 'admin', label: '用户管理', icon: '⚙', path: '/manage/admin' })
  return items
})

const activeKey = computed(() => {
  const floor = floors.value.find((item) => route.path.startsWith(item.path))
  return floor?.key || 'cluster'
})

const pageTitle = computed(() => (
  route.meta.title
  || floors.value.find((item) => item.key === activeKey.value)?.label
  || '管理'
))

function toggleCollapse() {
  collapsed.value = !collapsed.value
  localStorage.setItem('manage-collapsed', collapsed.value ? '1' : '0')
}

function startResize(event) {
  if (collapsed.value) return
  resizing.value = true
  const startX = event.clientX
  const startWidth = sidebarWidth.value
  const onMove = (e) => {
    sidebarWidth.value = Math.min(460, Math.max(180, startWidth + e.clientX - startX))
  }
  const onUp = () => {
    resizing.value = false
    document.removeEventListener('mousemove', onMove)
    document.removeEventListener('mouseup', onUp)
    localStorage.setItem('manage-side-width', String(sidebarWidth.value))
  }
  document.addEventListener('mousemove', onMove)
  document.addEventListener('mouseup', onUp)
}

onMounted(() => {
  if (Number(user.permission ?? 0) < 1 && route.path.startsWith('/manage/ops')) {
    router.replace('/manage/cluster')
  }
})

onBeforeUnmount(() => {
  resizing.value = false
})

function go(floor) {
  router.push(floor.path)
}
</script>

<template>
  <div class="manage">
    <aside class="manage-side" :class="{ collapsed }" :style="{ width: collapsed ? '64px' : sidebarWidth + 'px' }">
      <div class="side-head">
        <button class="ghost side-back" :title="collapsed ? '返回对话' : ''" @click="router.push('/')">
          {{ collapsed ? '←' : '← 返回对话' }}
        </button>
        <button class="ghost toggle" :title="collapsed ? '展开' : '收起'" @click="toggleCollapse">
          {{ collapsed ? '»' : '«' }}
        </button>
      </div>

      <nav class="floors">
        <button
          v-for="floor in floors"
          :key="floor.key"
          :class="['floor', { active: activeKey === floor.key }]"
          :title="collapsed ? floor.label : ''"
          @click="go(floor)"
        >
          <span class="icon">{{ floor.icon }}</span>
          <span v-if="!collapsed" class="label">{{ floor.label }}</span>
        </button>
      </nav>

      <div v-if="!collapsed" class="side-foot muted">
        {{ user.username }} · 权限 {{ user.permission }}
      </div>

      <div v-show="!collapsed" class="resizer" :class="{ active: resizing }" @mousedown="startResize"></div>
    </aside>

    <main class="manage-main">
      <header class="manage-head">
        <h1>{{ pageTitle }}</h1>
        <span class="muted">{{ user.username }}</span>
      </header>
      <div class="manage-body">
        <router-view />
      </div>
    </main>
  </div>
</template>

<style scoped>
.manage {
  display: flex;
  height: 100%;
  background: var(--bg);
}

.manage-side {
  position: relative;
  display: flex;
  flex-direction: column;
  flex-shrink: 0;
  background: var(--bg-soft);
  border-right: 1px solid var(--border);
  transition: width 0.15s ease;
}

.side-head {
  display: flex;
  align-items: center;
  gap: 6px;
  padding: 12px;
}

.manage-side.collapsed .side-head {
  flex-direction: column;
  gap: 8px;
  padding: 10px 12px;
}

.manage-side.collapsed .side-back,
.manage-side.collapsed .toggle {
  width: 40px;
}

.side-back {
  flex: 1;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.toggle {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 40px;
  height: 32px;
  padding: 0;
  font-size: 17px;
  line-height: 1;
}

.floors {
  display: flex;
  flex-direction: column;
  gap: 4px;
  padding: 4px 10px;
}

.floor {
  display: flex;
  align-items: center;
  gap: 10px;
  width: 100%;
  padding: 9px 10px;
  color: var(--text-muted);
  text-align: left;
  background: transparent;
  border: 1px solid transparent;
  border-radius: 8px;
}

.floor:hover {
  color: var(--text);
  background: var(--bg);
}

.floor.active {
  color: #fff;
  background: var(--primary);
  border-color: var(--primary);
}

.manage-side.collapsed .floor {
  justify-content: center;
  padding: 9px 0;
}

.floor .icon {
  width: 18px;
  text-align: center;
}

.side-foot {
  margin-top: auto;
  padding: 12px;
  font-size: 12px;
  border-top: 1px solid var(--border);
}

.resizer {
  position: absolute;
  top: 0;
  right: -3px;
  width: 6px;
  height: 100%;
  cursor: col-resize;
  z-index: 3;
}

.resizer.active,
.resizer:hover {
  background: var(--primary);
  opacity: 0.25;
}

.manage-main {
  display: flex;
  flex-direction: column;
  flex: 1;
  min-width: 0;
  height: 100%;
}

.manage-head {
  display: flex;
  align-items: center;
  gap: 12px;
  height: 52px;
  padding: 0 20px;
  border-bottom: 1px solid var(--border);
}

.manage-head h1 {
  margin: 0;
  font-size: 15px;
  font-weight: 600;
}

.manage-body {
  flex: 1;
  min-height: 0;
  overflow: auto;
}
</style>
