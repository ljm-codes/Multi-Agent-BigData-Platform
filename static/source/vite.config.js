import { fileURLToPath, URL } from 'node:url'
import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'

// 开发时走 vite 代理到后端 8000，生产由后端静态托管，所以 base 用 /
const backend = 'http://127.0.0.1:8000'

export default defineConfig({
  plugins: [vue()],
  resolve: {
    alias: { '@': fileURLToPath(new URL('./src', import.meta.url)) },
  },
  build: {
    // 构建产物直接落到 static/dist，后端从这里托管
    outDir: fileURLToPath(new URL('../dist', import.meta.url)),
    emptyOutDir: true,
  },
  server: {
    port: 5173,
    proxy: {
      // ws: true 是给 /ai/ws/background 用的，否则 dev 下 WebSocket 连不上
      '/ai': { target: backend, changeOrigin: true, ws: true },
      // 只代理 ops 的接口；/ops 页面本身留给 Vite，避免刷新页面被代理到后端
      '/ops/checker': backend,
      '/ops/agent': backend,
      '/ops/ws': { target: backend, changeOrigin: true, ws: true },
      '/auth/admin': backend,
      '/open/app': backend,
      // /cluster 是前端页面路由，只代理 API 子路径，避免刷新页面被代理成后端 404
      '/cluster/profiles': backend,
      '/cluster/public': backend,
      '/cluster/archives': backend,
      '/cluster/projects': backend,
      // /project 是前端页面路由，只代理带子路径的接口
      '/project/': backend,
      // /task 页面在 /manage/task；/task/ 全是任务板 API 和 WS
      '/task/': { target: backend, changeOrigin: true, ws: true },
    },
  },
})
