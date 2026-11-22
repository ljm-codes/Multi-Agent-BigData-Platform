import { createRouter, createWebHistory } from 'vue-router'
import { useUserStore } from '@/stores/user'

const routes = [
  {
    path: '/login',
    name: 'login',
    component: () => import('@/views/LoginView.vue'),
    meta: { public: true },
  },
  {
    path: '/',
    name: 'chat',
    component: () => import('@/views/ChatView.vue'),
  },
  {
    path: '/manage',
    component: () => import('@/views/ManageView.vue'),
    redirect: '/manage/cluster',
    children: [
      {
        path: 'cluster',
        name: 'manage-cluster',
        component: () => import('@/views/ClusterEnvView.vue'),
        meta: { embedded: true, title: '集群环境' },
      },
      {
        path: 'project',
        name: 'manage-project',
        component: () => import('@/views/ProjectView.vue'),
        meta: { embedded: true, title: '项目' },
      },
      {
        path: 'task',
        name: 'manage-task',
        component: () => import('@/views/TaskBoardView.vue'),
        meta: { embedded: true, title: '任务板' },
      },
      {
        path: 'ops',
        name: 'manage-ops',
        component: () => import('@/views/OpsView.vue'),
        meta: { embedded: true, title: '运维看板' },
      },
      {
        path: 'admin',
        name: 'manage-admin',
        component: () => import('@/views/AdminView.vue'),
        meta: { embedded: true, title: '用户管理' },
      },
    ],
  },
  { path: '/admin', redirect: '/manage/admin' },
  { path: '/ops', redirect: '/manage/ops' },
  { path: '/cluster', redirect: '/manage/cluster' },
  { path: '/project', redirect: '/manage/project' },
  { path: '/task', redirect: '/manage/task' },
  {
    path: '/recommend/register',
    name: 'register',
    component: () => import('@/views/RegisterView.vue'),
    meta: { public: true },
  },
  { path: '/:pathMatch(.*)*', redirect: '/' },
]

const router = createRouter({
  history: createWebHistory(),
  routes,
})

router.beforeEach((to) => {
  const user = useUserStore()
  if (!to.meta.public && !user.isLoggedIn) {
    return { name: 'login', query: { redirect: to.fullPath } }
  }
  if (to.name === 'login' && user.isLoggedIn) {
    return { name: 'chat' }
  }
  return true
})

export default router
