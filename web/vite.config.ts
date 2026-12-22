import { defineConfig } from "vite"

export default defineConfig({
  server: {
    proxy: {
      "/api": {
        target: process.env.AGENT_WEB_BACKEND || "http://127.0.0.1:8000",
        rewrite: path => path.slice(4)
      }
    }
  }
})
