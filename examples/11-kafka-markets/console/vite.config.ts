import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// `npm run dev` proxies the API to a BFF on localhost:8080 (e.g. a port-forward
// to oauth2-proxy is not needed: pass a token with the browser extension of your
// choice, or run the BFF locally). The production build is served by the BFF.
export default defineConfig({
  plugins: [react()],
  build: { outDir: "dist", sourcemap: false },
  server: { proxy: { "/api": "http://localhost:8080" } },
});
