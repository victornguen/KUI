import path from 'node:path';
import { fileURLToPath } from 'node:url';

import react from '@vitejs/plugin-react';
import { defineConfig } from 'vitest/config';

const rootDirectory = path.dirname(fileURLToPath(import.meta.url));

// `pnpm dev` proxies the API and SSO routes to a backend on :8080 (override with KUI_BACKEND).
const backend = process.env.KUI_BACKEND ?? 'http://localhost:8080';

export default defineConfig({
  plugins: [react()],
  resolve: { alias: { '@': path.resolve(rootDirectory, 'src') } },
  server: { port: 5173, proxy: { '/api': backend, '/auth': backend } },
  build: { outDir: 'dist', sourcemap: true, target: 'es2022' },
  test: {
    environment: 'jsdom',
    globals: true,
    setupFiles: ['./tests/setup.ts'],
    exclude: ['node_modules/**', 'dist/**'],
  },
});
