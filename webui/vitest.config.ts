import { defineConfig } from 'vitest/config'
import react from '@vitejs/plugin-react-swc'

export default defineConfig({
  define: { __HORIZON_DEMO_BUILD_ALLOWED__: 'true', 'import.meta.env.DEV': 'true' },
  plugins: [react()],
  test: {
    environment: 'jsdom',
    setupFiles: ['./src/test/setup.ts'],
    include: ['src/**/*.{test,spec}.{ts,tsx}'],
    maxWorkers: 1,
    fileParallelism: false,
    testTimeout: 15_000,
    restoreMocks: true,
  },
})
