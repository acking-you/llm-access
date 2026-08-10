import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

export default defineConfig({
  plugins: [react()],
  base: "/",
  server: {
    port: Number(process.env.PORT) || 19191,
    proxy: {
      "/api/ai-review": "http://127.0.0.1:19190",
    },
  },
  preview: {
    port: Number(process.env.PORT) || 19191,
    proxy: {
      "/api/ai-review": "http://127.0.0.1:19190",
    },
  },
});
