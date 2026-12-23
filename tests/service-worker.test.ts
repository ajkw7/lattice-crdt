import { mkdtempSync, readdirSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { runInNewContext } from 'node:vm';
import { build } from 'vite';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

const ORIGIN = 'http://app.test';

interface FakeRequest {
  url: string;
  method: string;
  mode: string;
}

type Handler = (event: { request?: FakeRequest; waitUntil(p: Promise<unknown>): void; respondWith(p: Promise<unknown>): void }) => void;

/** Runs a service worker script against in-memory caches and a replaceable network. */
class FakeBrowser {
  readonly caches = new Map<string, Map<string, string>>();
  network: (path: string) => string | null = () => null;
  private handlers = new Map<string, Handler>();

  async install(script: string): Promise<void> {
    const handlers = new Map<string, Handler>();
    const load = async (request: string | { url: string }): Promise<string> => {
      const body = this.network(new URL(typeof request === 'string' ? request : request.url, ORIGIN).pathname);
      if (body === null) throw new TypeError('Failed to fetch');
      return body;
    };
    const pathOf = (key: string | { url: string }) => new URL(typeof key === 'string' ? key : key.url, ORIGIN).pathname;
    const self = {
      location: { origin: ORIGIN },
      addEventListener: (type: string, handler: Handler) => handlers.set(type, handler),
      skipWaiting: async () => undefined,
      clients: { claim: async () => undefined }
    };
    runInNewContext(script, {
      self,
      URL,
      Promise,
      fetch: load,
      Request: class {
        constructor(readonly url: string) {}
      },
      Response: { error: () => 'network error' },
      caches: {
        keys: async () => Array.from(this.caches.keys()),
        delete: async (name: string) => this.caches.delete(name),
        open: async (name: string) => {
          const cache = this.caches.get(name) ?? new Map<string, string>();
          this.caches.set(name, cache);
          return {
            match: async (key: string | { url: string }) => cache.get(pathOf(key)),
            addAll: async (keys: Array<string | { url: string }>) => {
              const bodies = await Promise.all(keys.map(load));
              keys.forEach((key, i) => cache.set(pathOf(key), bodies[i]));
            }
          };
        }
      }
    });
    for (const type of ['install', 'activate']) {
      let done: Promise<unknown> = Promise.resolve();
      handlers.get(type)!({ waitUntil: (p) => (done = p), respondWith: () => undefined });
      await done;
    }
    this.handlers = handlers;
  }

  async load(path: string, mode = 'no-cors'): Promise<unknown> {
    let response: Promise<unknown> | undefined;
    this.handlers.get('fetch')!({
      request: { url: ORIGIN + path, method: 'GET', mode },
      waitUntil: () => undefined,
      respondWith: (p) => (response = p)
    });
    return response;
  }
}

describe('built service worker', () => {
  let dir: string;
  let script: string;
  let files: string[];

  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), 'lattice-build-'));
    await build({ logLevel: 'silent', build: { outDir: dir, emptyOutDir: true } });
    script = readFileSync(join(dir, 'sw.js'), 'utf8');
    files = readdirSync(dir, { recursive: true, withFileTypes: true })
      .filter((f) => f.isFile() && f.name !== 'sw.js')
      .map((f) => join(f.parentPath, f.name).slice(dir.length).replaceAll('\\', '/'));
  }, 120_000);

  afterAll(() => rmSync(dir, { recursive: true, force: true }));

  const deployed = (version: string) => (path: string) => {
    const file = path === '/' ? '/index.html' : path;
    return files.includes(file) ? `${version}:${file}` : null;
  };

  it('loads the page and every built asset offline after one visit', async () => {
    const browser = new FakeBrowser();
    browser.network = deployed('v1');
    await browser.install(script);
    browser.network = () => null;

    const html = readFileSync(join(dir, 'index.html'), 'utf8');
    const assets = Array.from(html.matchAll(/(?:src|href)="([^"]+)"/g), (m) => m[1]);
    expect(assets.some((a) => /^\/assets\/.+\.js$/.test(a))).toBe(true);
    expect(assets.some((a) => /^\/assets\/.+\.css$/.test(a))).toBe(true);
    for (const asset of assets) expect(await browser.load(asset)).toBe(`v1:${asset}`);
    for (const page of ['/', '/index.html', '/?room=x&peer=peer-a']) {
      expect(await browser.load(page, 'navigate')).toBe('v1:/index.html');
    }
  });

  it('replaces the whole cache with the next build', async () => {
    const browser = new FakeBrowser();
    browser.network = deployed('v1');
    await browser.install(script);
    browser.network = deployed('v2');
    await browser.install(script.replace(/lattice-shell-[0-9a-f]{16}/, 'lattice-shell-next'));
    browser.network = () => null;
    expect(Array.from(browser.caches.keys())).toEqual(['lattice-shell-next']);
    expect(await browser.load('/', 'navigate')).toBe('v2:/index.html');
  });

  it('does not install half a cache', async () => {
    const browser = new FakeBrowser();
    browser.network = (path) => (path.endsWith('.js') ? null : deployed('v1')(path));
    await expect(browser.install(script)).rejects.toThrow('Failed to fetch');
  });
});
