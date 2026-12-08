import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import { viteSingleFile } from "vite-plugin-singlefile";

export default defineConfig({
  plugins: [react(), viteSingleFile()],
  server: {
    proxy: {
      "/admin": "http://127.0.0.1:8080",
      "/v1": "http://127.0.0.1:8080",
      "/subjects": "http://127.0.0.1:8080",
      "/schemas": "http://127.0.0.1:8080",
      "/config": "http://127.0.0.1:8080",
      "/compatibility": "http://127.0.0.1:8080",
      "/healthz": "http://127.0.0.1:8080",
      "/ui/logo.jpg": "http://127.0.0.1:8080",
    },
  },
});
