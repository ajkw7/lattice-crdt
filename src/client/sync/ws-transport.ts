import type { ClientWsMessage, ServerWsMessage } from '../../shared/protocol/types.js';

export type NetworkMode = 'online' | 'slow' | 'offline';

/** 'unauthorized' means the server refused the room token; no further attempts are made. */
export type TransportStatus = 'connected' | 'connecting' | 'reconnecting' | 'offline' | 'unauthorized';

export interface WebSocketLike {
  readonly readyState: number;
  send(data: string): void;
  close(code?: number, reason?: string): void;
  onopen: ((ev: unknown) => void) | null;
  onclose: ((ev: unknown) => void) | null;
  onerror: ((ev: unknown) => void) | null;
  onmessage: ((ev: { data: unknown }) => void) | null;
}

export interface WsTransportOptions {
  url: string;
  onOpen: () => void;
  onClose: () => void;
  onMessage: (msg: ServerWsMessage) => void;
  onStatusChange: (status: TransportStatus) => void;
  webSocketFactory?: (url: string) => WebSocketLike;
  slowLatencyMs?: number;
  /** Asked after a connection attempt failed; true stops the retries. */
  isAccessDenied?: () => Promise<boolean>;
}

const WS_OPEN = 1;
const MIN_BACKOFF_MS = 500;
const MAX_BACKOFF_MS = 10_000;
const PING_INTERVAL_MS = 15_000;

export class WsTransport {
  private readonly url: string;
  private readonly onOpenCb: () => void;
  private readonly onCloseCb: () => void;
  private readonly onMessageCb: (msg: ServerWsMessage) => void;
  private readonly onStatusChangeCb: (status: TransportStatus) => void;
  private readonly factory: (url: string) => WebSocketLike;
  private readonly slowLatencyMs: number;
  private readonly isAccessDenied: () => Promise<boolean>;

  private ws: WebSocketLike | null = null;
  private networkMode: NetworkMode = 'online';
  private status: TransportStatus = 'offline';
  private disposed = false;
  private attempt = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private pingTimer: ReturnType<typeof setInterval> | null = null;
  private readonly delayTimers = new Set<ReturnType<typeof setTimeout>>();

  constructor(options: WsTransportOptions) {
    this.url = options.url;
    this.onOpenCb = options.onOpen;
    this.onCloseCb = options.onClose;
    this.onMessageCb = options.onMessage;
    this.onStatusChangeCb = options.onStatusChange;
    this.slowLatencyMs = options.slowLatencyMs ?? 400;
    this.isAccessDenied = options.isAccessDenied ?? (() => Promise.resolve(false));
    this.factory = options.webSocketFactory ?? ((u) => new WebSocket(u) as unknown as WebSocketLike);
  }

  start(): void {
    this.disposed = false;
    if (this.networkMode === 'offline') {
      this.setStatus('offline');
      return;
    }
    this.connect();
  }

  stop(): void {
    this.disposed = true;
    this.clearTimers();
    if (this.ws) {
      const sock = this.ws;
      this.ws = null;
      sock.onopen = null;
      sock.onclose = null;
      sock.onerror = null;
      sock.onmessage = null;
      try {
        sock.close(1000, 'Client disposed');
      } catch {
        // Ignore close errors
      }
    }
    this.setStatus('offline');
  }

  getNetworkMode(): NetworkMode {
    return this.networkMode;
  }

  setNetworkMode(mode: NetworkMode): void {
    if (this.networkMode === mode) return;
    this.networkMode = mode;

    if (mode === 'offline') {
      this.clearReconnectTimer();
      this.clearPingTimer();
      if (this.ws) {
        const sock = this.ws;
        this.ws = null;
        try {
          sock.close(1000, 'Simulated offline');
        } catch {
          // Ignore close errors
        }
      }
      this.setStatus('offline');
      this.onCloseCb();
    } else if (!this.disposed && !this.ws) {
      this.attempt = 0;
      this.connect();
    }
  }

  isOpen(): boolean {
    return this.networkMode !== 'offline' && this.ws !== null && this.ws.readyState === WS_OPEN;
  }

  send(msg: ClientWsMessage): boolean {
    if (this.networkMode === 'offline') return false;
    const sock = this.ws;
    if (!sock || sock.readyState !== WS_OPEN) return false;

    const payload = JSON.stringify(msg);
    if (this.networkMode === 'slow') {
      const timer = setTimeout(() => {
        this.delayTimers.delete(timer);
        if (this.networkMode !== 'offline' && this.ws === sock && sock.readyState === WS_OPEN) {
          sock.send(payload);
        }
      }, this.slowLatencyMs);
      this.delayTimers.add(timer);
      return true;
    }

    sock.send(payload);
    return true;
  }

  private setStatus(next: TransportStatus): void {
    if (this.status === next) return;
    this.status = next;
    this.onStatusChangeCb(next);
  }

  private connect(): void {
    if (this.disposed || this.networkMode === 'offline') return;
    this.clearReconnectTimer();
    this.setStatus(this.attempt === 0 ? 'connecting' : 'reconnecting');

    let sock: WebSocketLike;
    try {
      sock = this.factory(this.url);
    } catch {
      this.scheduleReconnect();
      return;
    }

    this.ws = sock;
    let opened = false;

    sock.onopen = () => {
      opened = true;
      if (this.ws !== sock || this.disposed || this.networkMode === 'offline') return;
      this.attempt = 0;
      this.setStatus('connected');
      this.startPing();
      this.onOpenCb();
    };

    sock.onmessage = (ev) => {
      if (this.ws !== sock || this.disposed || this.networkMode === 'offline') return;
      let parsed: ServerWsMessage;
      try {
        const raw = typeof ev.data === 'string' ? ev.data : String(ev.data);
        parsed = JSON.parse(raw) as ServerWsMessage;
      } catch {
        return;
      }

      if (this.networkMode === 'slow') {
        const timer = setTimeout(() => {
          this.delayTimers.delete(timer);
          if (this.ws === sock && !this.disposed && this.networkMode !== 'offline') {
            this.onMessageCb(parsed);
          }
        }, this.slowLatencyMs);
        this.delayTimers.add(timer);
      } else {
        this.onMessageCb(parsed);
      }
    };

    sock.onerror = () => {
      // onclose handles retry scheduling
    };

    sock.onclose = () => {
      if (this.ws !== sock) return;
      this.ws = null;
      this.clearPingTimer();
      this.onCloseCb();

      if (this.disposed || this.networkMode === 'offline') {
        this.setStatus('offline');
        return;
      }
      if (opened) this.scheduleReconnect();
      else void this.retryUnlessDenied();
    };
  }

  /** A refused upgrade looks like any other failure to a browser, so the reason is asked for separately. */
  private async retryUnlessDenied(): Promise<void> {
    this.setStatus('reconnecting');
    const denied = await this.isAccessDenied().catch(() => false);
    // The network mode may have been switched while waiting, which starts its own connection.
    if (this.disposed || this.networkMode === 'offline' || this.ws || this.reconnectTimer) return;
    if (denied) this.setStatus('unauthorized');
    else this.scheduleReconnect();
  }

  private scheduleReconnect(): void {
    if (this.disposed || this.networkMode === 'offline') return;
    this.clearReconnectTimer();
    this.attempt += 1;

    const exp = Math.min(MAX_BACKOFF_MS, MIN_BACKOFF_MS * Math.pow(2, this.attempt - 1));
    const jitter = Math.floor(Math.random() * 250);
    this.setStatus('reconnecting');

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.connect();
    }, exp + jitter);
  }

  private startPing(): void {
    this.clearPingTimer();
    this.pingTimer = setInterval(() => {
      if (this.isOpen()) {
        this.send({ type: 'ping', ts: Date.now() });
      }
    }, PING_INTERVAL_MS);
  }

  private clearReconnectTimer(): void {
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }

  private clearPingTimer(): void {
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
  }

  private clearTimers(): void {
    this.clearReconnectTimer();
    this.clearPingTimer();
    for (const timer of this.delayTimers) {
      clearTimeout(timer);
    }
    this.delayTimers.clear();
  }
}
