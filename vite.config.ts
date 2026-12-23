import { createHash } from 'node:crypto';
import { readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join, relative, resolve } from 'node:path';
import { defineConfig, type Plugin } from 'vite';
import react from '@vitejs/plugin-react';

/** Fills in the list of built files and a version derived from their contents in the built sw.js. */
function precacheServiceWorker(): Plugin {
  let outDir = '';
  return {
    name: 'precache-service-worker',
    apply: 'build',
    configResolved(config) {
      outDir = resolve(config.root, config.build.outDir);
    },
    // Vite copies public/ before it writes the bundle, so all files are in place here.
    writeBundle: {
      order: 'post',
      sequential: true,
      handler() {
        const files = readdirSync(outDir, { recursive: true, withFileTypes: true })
          .filter((entry) => entry.isFile())
          .map((entry) => relative(outDir, join(entry.parentPath, entry.name)).replaceAll('\\', '/'))
          .filter((file) => file !== 'sw.js' && !file.endsWith('.map'))
          .sort();

        const swPath = join(outDir, 'sw.js');
        const template = readFileSync(swPath, 'utf8');
        const hash = createHash('sha256').update(template);
        for (const file of files) hash.update(`\0${file}\0`).update(readFileSync(join(outDir, file)));

        const urls = files.map((file) => (file === 'index.html' ? '/' : `/${encodeURI(file)}`));
        let output = template;
        for (const [placeholder, value] of [
          ['__BUILD_VERSION__', hash.digest('hex').slice(0, 16)],
          ["['__PRECACHE_URLS__']", JSON.stringify(urls)]
        ]) {
          if (!output.includes(placeholder)) throw new Error(`sw.js does not contain ${placeholder}`);
          output = output.replace(placeholder, () => value);
        }
        writeFileSync(swPath, output);
      }
    }
  };
}

export default defineConfig({
  plugins: [react(), precacheServiceWorker()],
  build: {
    outDir: 'dist/client',
    emptyOutDir: true
  },
  server: {
    port: 5173,
    proxy: {
      '/ws': {
        target: 'ws://127.0.0.1:3000',
        ws: true
      },
      '/api': {
        target: 'http://127.0.0.1:3000'
      }
    }
  }
});
