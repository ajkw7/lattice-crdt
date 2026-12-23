import { DEFAULT_ROOM_ID, sanitizeRoomId } from '../shared/sync/room-state.js';
import type { WorkerEnv } from './cf-types.js';
import { RoomDurableObject } from './room-do.js';

export { RoomDurableObject };

const DEV_SERVER_ORIGINS = ['http://localhost:5173', 'http://127.0.0.1:5173', 'http://[::1]:5173'];

async function sha256Bytes(value: string): Promise<Uint8Array> {
  const encoded = new TextEncoder().encode(value);
  const digest = await crypto.subtle.digest('SHA-256', encoded);
  return new Uint8Array(digest);
}

/** Constant-time token comparison using WebCrypto SHA-256 digests. */
export async function secretsMatch(a: string, b: string): Promise<boolean> {
  const [da, db] = await Promise.all([sha256Bytes(a), sha256Bytes(b)]);
  let diff = 0;
  for (let i = 0; i < da.length; i++) {
    diff |= da[i] ^ db[i];
  }
  return diff === 0;
}

export async function hasRoomAccess(url: URL, roomToken: string | undefined): Promise<boolean> {
  if (!roomToken) return true;
  return secretsMatch(url.searchParams.get('token') ?? '', roomToken);
}

function isAllowedOrigin(origin: string | null, hostHeader: string | null, extraOrigins: string | undefined): boolean {
  if (origin === null) return true;
  const allowed = new Set(DEV_SERVER_ORIGINS);
  if (extraOrigins) {
    for (const item of extraOrigins.split(',')) {
      const trimmed = item.trim();
      if (trimmed) allowed.add(trimmed);
    }
  }
  if (allowed.has(origin)) return true;
  if (!hostHeader) return false;
  try {
    const own = new URL(origin);
    const requested = new URL(`${own.protocol}//${hostHeader}`);
    return own.host !== '' && own.host === requested.host;
  } catch {
    return false;
  }
}

export default {
  async fetch(request: Request, env: WorkerEnv): Promise<Response> {
    const url = new URL(request.url);

    if (url.pathname === '/api/health') {
      return new Response(JSON.stringify({ ok: true, runtime: 'cloudflare-workers' }), {
        status: 200,
        headers: {
          'Content-Type': 'application/json; charset=utf-8',
          'Cache-Control': 'no-store'
        }
      });
    }

    if (url.pathname === '/api/access') {
      const ok = await hasRoomAccess(url, env.ROOM_TOKEN);
      return new Response(null, {
        status: ok ? 204 : 401,
        headers: { 'Cache-Control': 'no-store' }
      });
    }

    if (url.pathname === '/ws') {
      if (!isAllowedOrigin(request.headers.get('Origin'), request.headers.get('Host'), env.ALLOWED_ORIGINS)) {
        return new Response('Forbidden origin', { status: 403 });
      }
      if (!(await hasRoomAccess(url, env.ROOM_TOKEN))) {
        return new Response('Unauthorized', { status: 401 });
      }
      const roomId = sanitizeRoomId(url.searchParams.get('room') ?? DEFAULT_ROOM_ID);
      const stub = env.ROOMS.get(env.ROOMS.idFromName(roomId));
      return stub.fetch(request);
    }

    if (env.ASSETS) {
      return env.ASSETS.fetch(request);
    }

    return new Response(JSON.stringify({ error: 'Not found' }), {
      status: 404,
      headers: { 'Content-Type': 'application/json; charset=utf-8' }
    });
  }
};
