import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

const llmAccessTarget = process.env.LLM_ACCESS_TARGET || "http://127.0.0.1:19182";
const aiReviewTarget = process.env.AI_REVIEW_TARGET || "http://127.0.0.1:19190";

const proxy = {
  "/api/ai-review": aiReviewTarget,
  "/admin": llmAccessTarget,
  "/healthz": llmAccessTarget,
  "/version": llmAccessTarget,
};

export default defineConfig({
  plugins: [react()],
  base: "/",
  server: {
    port: Number(process.env.PORT) || 19191,
    proxy,
  },
  preview: {
    port: Number(process.env.PORT) || 19191,
    proxy,
  },
});
