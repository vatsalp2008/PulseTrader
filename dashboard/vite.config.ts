import tailwindcss from '@tailwindcss/vite'
import react from '@vitejs/plugin-react'
import { defineConfig } from 'vite'

const api = process.env.API_URL ?? 'http://localhost:18000'

export default defineConfig(({ mode }) => ({
  base: './', // works from any path, such as the demo's
  publicDir: mode === 'demo' && 'src/demo/public', // the recording
  plugins: [react(), tailwindcss()],
  server: {
    port: 15173, // not Vite's default, which other local projects often use
    strictPort: true,
    proxy: {
      '/api': api,
      '/ws': { target: api, ws: true },
    },
  },
}))
