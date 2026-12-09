import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import tailwindcss from '@tailwindcss/vite'

// The build goes into studio/dist, which the Go binary embeds with the
// `studioui` build tag. In dev, /api is proxied to a running `msdb --studio`.
export default defineConfig({
  plugins: [react(), tailwindcss()],
  build: { outDir: '../studio/dist', emptyOutDir: true, chunkSizeWarningLimit: 900 },
  server: { proxy: { '/api': 'http://127.0.0.1:7461' } },
})
