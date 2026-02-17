import { defineConfig } from 'vitest/config'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const thisFile = fileURLToPath(new URL(import.meta.url))
const rootDir = dirname(thisFile)

export default defineConfig({
  resolve: {
    alias: [
      {
        find: '@electric-sql/pg-protocol/messages',
        replacement: resolve(rootDir, '../pg-protocol/src/messages.ts'),
      },
      {
        find: '@electric-sql/pg-protocol',
        replacement: resolve(
          rootDir,
          '../pg-protocol/src/index.ts',
        ),
      },
    ],
  },
  test: {
    name: 'pglite',
    dir: './tests',
    watch: false,
    typecheck: { enabled: true },
    testTimeout: 30000,
    hookTimeout: 30000,
    include: ['**/*.{test,test.web}.{js,ts}'],
    server: {
      deps: {
        external: [/\/tests\/targets\/web\//],
      },
    },
  },
})
