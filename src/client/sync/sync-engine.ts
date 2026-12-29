import { createSeedOps, SEED_REPLICA_ID, WorkspaceCRDT, type DocumentSummaryView, type DocumentView, type WorkspaceDebugSnapshot, type WorkspaceStats } from '../../shared/crdt/workspace-crdt.js';
import { compareHlc } from '../../shared/crdt/hlc.js';
import type { RgaId } from '../../shared/crdt/rga-text.js';
import { unpackLine } from '../../shared/protocol/op-runs.js';
import { isSeqRanges, SeqRangeSet } from '../../shared/protocol/seq-ranges.js';
import { hasStandardId } from '../../shared/protocol/compaction.js';
import { MAX_OP_CHARS, type CrdtOp, type PeerProfile, type PresenceState, type ServerWsMessage, type TaskPriority, type VersionVector } from '../../shared/protocol/types.js';
import { renewReplicaId } from '../replica-id.js';
import type { FreeReplicaId, LocalMetadata, StorageAdapter } from '../storage/adapter.js';
import { WsTransport, type NetworkMode, type TransportStatus, type WebSocketLike } from './ws-transport.js';

export type SyncStatusLabel = 'synced' | 'syncing' | 'offline' | 'reconnecting' | 'unauthorized';

export interface SyncEventEntry {
  id: number;
  ts: number;
  direction: 'local' | 'send' | 'recv' | 'ack' | 'system';
  summary: string;
}

export interface SyncEngineSnapshot {
  initialized: boolean;
  roomId: string;
  namespace: string;
  profile: PeerProfile;
  documents: DocumentSummaryView[];
  activeDocId: string | null;
  activeDoc: DocumentView | null;
  transportStatus: TransportStatus;
  networkMode: NetworkMode;
  syncStatus: SyncStatusLabel;
  outboxCount: number;
  outboxOps: CrdtOp[];
  /** Outbox ops that the server refused or that are too large to sync; they stay in the outbox but are not sent again. */
  rejectedCount: number;
  /** Why local storage currently fails, or null while it works. */
  storageError: string | null;
  /** Ops held only in memory while local storage fails. */
  unsavedCount: number;
  serverVersionVector: VersionVector;
  peers: PresenceState[];
  stats: WorkspaceStats;
  events: SyncEventEntry[];
  lastRemoteEditAt: number;
}

export interface SyncEngineOptions {
  roomId: string;
  namespace: string;
  replicaId: string;
  displayName: string;
  color: string;
  wsUrl: string;
  storage: StorageAdapter;
  webSocketFactory?: (url: string) => WebSocketLike;
  disableBroadcastChannel?: boolean;
  seedIfEmpty?: boolean;
  slowLatencyMs?: number;
  /** Delay before trying again after the server or local storage reported an error. */
  retryDelayMs?: number;
  /** Stored ops are compacted after this many new ones, or more in large rooms. */
  compactAfter?: number;
}

const MAX_EVENT_LOG = 100;
/**
 * Limits for one sync:ops message; a single larger op is sent on its own, in parts. The Cloudflare
 * Worker accepts messages of 256 KiB, which leaves 16 KiB for what surrounds the ops.
 */
const MAX_BATCH_OPS = 500;
const MAX_BATCH_BYTES = 240 * 1024;
/**
 * Pause after sending, per message sent. The Worker accepts 60 messages in 10 seconds. The parts
 * of one large op may come as a burst, so their pause is capped.
 */
const SEND_PAUSE_MS = 200;
const MAX_SEND_PAUSE_MS = 3000;
const DEFAULT_RETRY_DELAY_MS = 5000;
const DEFAULT_COMPACT_AFTER = 5000;
const ACCESS_CHECK_TIMEOUT_MS = 5000;

/** Asks the server whether it refuses the token in `wsUrl`. Rejects when it cannot be reached. */
async function isAccessDenied(wsUrl: string): Promise<boolean> {
  const url = new URL(wsUrl);
  url.protocol = url.protocol === 'wss:' ? 'https:' : 'http:';
  url.pathname = '/api/access';
  const res = await fetch(url, { cache: 'no-store', signal: AbortSignal.timeout(ACCESS_CHECK_TIMEOUT_MS) });
  return res.status === 401;
}

function utf8Length(text: string): number {
  return new TextEncoder().encode(text).byteLength;
}

/** Cuts JSON text into pieces that each take at most `maxBytes` as a string inside a JSON message. */
export function splitJsonText(text: string, maxBytes: number): string[] {
  const pieces: string[] = [];
  let start = 0;
  let bytes = 0;
  for (let i = 0; i < text.length; ) {
    const code = text.codePointAt(i)!;
    const units = code > 0xffff ? 2 : 1;
    const isEscaped = code === 0x22 || code === 0x5c;
    const size = code < 0x80 ? (isEscaped ? 2 : 1) : code < 0x800 ? 2 : units + 2;
    if (bytes + size > maxBytes) {
      pieces.push(text.slice(start, i));
      start = i;
      bytes = 0;
    }
    bytes += size;
    i += units;
  }
  pieces.push(text.slice(start));
  return pieces;
}

type LocalPresence = Omit<PresenceState, 'replicaId' | 'displayName' | 'color' | 'lastSeen'>;

export class SyncEngine {
  readonly crdt: WorkspaceCRDT;
  readonly roomId: string;
  readonly namespace: string;

  private readonly storage: StorageAdapter;
  private readonly transport: WsTransport;
  private readonly disableBroadcastChannel: boolean;
  private readonly seedIfEmpty: boolean;

  private profile: PeerProfile;
  private activeDocId: string | null = null;
  private initialized = false;
  private loading: Promise<void> | null = null;
  private running = false;
  private connected = false;
  /** Whether the server answered `sync:hello` on the current connection. */
  private welcomed = false;
  private transportStatus: TransportStatus = 'offline';
  private serverVersionVector: VersionVector = {};
  /** Seqs the server has although its version vector does not cover them. */
  private serverKnownSeqs = new SeqRangeSet();
  private droppedSeqs = new SeqRangeSet();
  private readonly outboxMap = new Map<string, CrdtOp>();
  private readonly rejectedOpIds = new Set<string>();
  private readonly peersMap = new Map<string, PresenceState>();
  private readonly listeners = new Set<() => void>();
  private readonly events: SyncEventEntry[] = [];
  private nextEventId = 1;
  private lastRemoteEditAt = 0;
  private channel: BroadcastChannel | null = null;
  private snapshotCache: SyncEngineSnapshot | null = null;
  /** Ops in the one batch that awaits an acknowledgement. */
  private readonly inFlightOpIds = new Set<string>();
  private readonly retryDelayMs: number;
  private resendTimer: ReturnType<typeof setTimeout> | null = null;
  /** Runs while nothing may be sent; edits and cursor moves made meanwhile go out together after it. */
  private sendTimer: ReturnType<typeof setTimeout> | null = null;
  private waitingPresence: LocalPresence | null = null;
  /** Largest op the server stores, if it announced one. */
  private maxOpBytes = Infinity;
  private readonly unsavedOps = new Map<string, CrdtOp>();
  private readonly unsavedOutbox = new Map<string, CrdtOp>();
  private storageError: string | null = null;
  private storageTimer: ReturnType<typeof setTimeout> | null = null;
  /** False until the stored ops were read; a failed read is retried with the writes. */
  private storageLoaded = false;
  private readonly compactAfter: number;
  /** Ops stored since the last look at whether to compact; the first look is after connecting. */
  private opsSinceCompactionCheck = Infinity;

  constructor(options: SyncEngineOptions) {
    this.roomId = options.roomId;
    this.namespace = options.namespace;
    this.storage = options.storage;
    this.disableBroadcastChannel = options.disableBroadcastChannel ?? false;
    this.seedIfEmpty = options.seedIfEmpty ?? true;
    this.retryDelayMs = options.retryDelayMs ?? DEFAULT_RETRY_DELAY_MS;
    this.compactAfter = options.compactAfter ?? DEFAULT_COMPACT_AFTER;
    this.profile = {
      replicaId: options.replicaId,
      displayName: options.displayName,
      color: options.color
    };
    this.crdt = new WorkspaceCRDT(options.replicaId);

    const url = new URL(options.wsUrl);
    url.searchParams.set('room', this.roomId);
    url.searchParams.set('replica', this.profile.replicaId);

    this.transport = new WsTransport({
      url: url.toString(),
      webSocketFactory: options.webSocketFactory,
      slowLatencyMs: options.slowLatencyMs,
      isAccessDenied: () => isAccessDenied(options.wsUrl),
      onOpen: () => this.handleTransportOpen(),
      onClose: () => this.handleTransportClose(),
      onMessage: (msg) => this.handleServerMessage(msg),
      onStatusChange: (status) => {
        this.transportStatus = status;
        this.logEvent('system', `Transport status → ${status}`);
        this.emit();
      }
    });
  }

  /** Loads the local state once and connects. Works again after `dispose`, as React effects need. */
  async init(): Promise<void> {
    if (this.running) return this.loading ?? undefined;
    this.running = true;
    this.loading ??= this.load();
    await this.loading;
    if (!this.running || this.connected) return;
    this.connected = true;
    this.setupBroadcastChannel();
    this.transport.start();
  }

  private async load(): Promise<void> {
    // Requested before the ops, so that all ops of the tab that freed the id are among them.
    const freeId = this.storage.takeReplicaId(this.namespace).catch(() => null);
    let persistedOps: CrdtOp[] = [];
    let meta: LocalMetadata | null = null;
    try {
      ({ persistedOps, meta } = await this.loadStoredState());
      this.continueReplica(await freeId);
    } catch (err) {
      this.handleStorageFailure(err);
    }

    if (meta) {
      this.profile = {
        ...this.profile,
        displayName: meta.profile.displayName || this.profile.displayName,
        color: meta.profile.color || this.profile.color
      };
      this.activeDocId = meta.lastActiveDocId;
    }

    if (this.seedIfEmpty && persistedOps.length === 0 && !meta?.seeded) {
      const seedOps = createSeedOps();
      this.crdt.applyOps(seedOps);
      await this.saveLocally(seedOps, []);
      await this.saveMeta(true);
      this.logEvent('system', `Initialized workspace with ${seedOps.length} starter CRDT ops`);
    } else if (!meta) {
      await this.saveMeta(true);
    }

    const docs = this.crdt.listDocuments();
    if (!this.activeDocId || !docs.some((d) => d.id === this.activeDocId)) {
      this.activeDocId = docs[0]?.id ?? null;
    }

    this.initialized = true;
    this.emit();
  }

  /**
   * Goes on with the id of a closed tab, so that not every session adds an entry to all version
   * vectors. If any of that tab's ops are not stored here, its last ids may be unknown and could
   * be given out twice; the id is then abandoned.
   */
  private continueReplica(free: FreeReplicaId | null): void {
    if (!free || this.crdt.lastSeq > 0 || !this.crdt.hasAllOpsOf(free.replicaId, free.lastSeq)) return;
    this.useReplica(free.replicaId, free.lastSeq);
  }

  private useReplica(replicaId: string, lastSeq = 0): void {
    this.crdt.switchReplica(replicaId, lastSeq);
    this.profile = { ...this.profile, replicaId };
  }

  /** Lets a later tab continue with this tab's id. Only for a page that will never run again. */
  async releaseReplicaId(): Promise<void> {
    // The last edits may be waiting for the pause to end, which this page will not live to see.
    this.clearSendTimer();
    this.flushOutbox();
    const { replicaId, lastSeq } = this.crdt;
    if (lastSeq > 0) await this.storage.freeReplicaId(this.namespace, { replicaId, lastSeq });
  }

  dispose(): void {
    this.running = false;
    this.connected = false;
    this.welcomed = false;
    this.transport.stop();
    this.clearInFlight();
    this.clearSendTimer();
    this.waitingPresence = null;
    this.clearStorageTimer();
    if (this.channel) {
      this.channel.close();
      this.channel = null;
    }
    this.listeners.clear();
  }

  private setupBroadcastChannel(): void {
    if (this.disableBroadcastChannel || typeof BroadcastChannel === 'undefined') return;
    try {
      this.channel = new BroadcastChannel(`lattice:${this.roomId}`);
      this.channel.onmessage = (ev: MessageEvent) => {
        if (this.transport.getNetworkMode() === 'offline') return;
        const data = ev.data as { type?: string; from?: string; ops?: CrdtOp[] } | null;
        if (!data || data.from === this.profile.replicaId) return;
        if (data.type === 'ops' && Array.isArray(data.ops) && data.ops.length > 0) {
          void this.applyRemoteOps(data.ops, 'BroadcastChannel');
        }
      };
    } catch {
      this.channel = null;
    }
  }

  private async loadStoredState(): Promise<{ persistedOps: CrdtOp[]; meta: LocalMetadata | null }> {
    const [persistedOps, droppedLocally, persistedOutbox, meta] = await Promise.all([
      this.storage.loadAllOps(this.namespace),
      this.storage.loadDroppedSeqs(this.namespace),
      this.storage.loadOutbox(this.namespace),
      this.storage.loadMeta(this.namespace)
    ]);
    this.storageLoaded = true;

    if (persistedOps.length > 0) {
      this.crdt.applyOps(persistedOps);
      this.logEvent('system', `Hydrated ${persistedOps.length} ops from local storage`);
    }

    for (const op of persistedOutbox) {
      this.outboxMap.set(op.opId, op);
      this.crdt.applyOp(op);
    }
    this.crdt.skipSeqs(droppedLocally);
    if (isSeqRanges(meta?.droppedSeqs)) {
      this.droppedSeqs.addAll(meta.droppedSeqs);
      this.crdt.skipSeqs(meta.droppedSeqs);
    }
    return { persistedOps, meta };
  }

  /** Stores ops; whatever cannot be stored is kept in memory, reported, and tried again. */
  private async saveLocally(ops: readonly CrdtOp[], outboxOps: readonly CrdtOp[]): Promise<void> {
    for (const op of ops) this.unsavedOps.set(op.opId, op);
    for (const op of outboxOps) this.unsavedOutbox.set(op.opId, op);
    // While storage fails, the retry writes everything that is waiting.
    if (this.storageError !== null) return;
    try {
      await this.writeLocally(ops, outboxOps);
    } catch (err) {
      this.handleStorageFailure(err);
    }
  }

  private async writeLocally(ops: readonly CrdtOp[], outboxOps: readonly CrdtOp[]): Promise<void> {
    await Promise.all([
      this.storage.saveOps(this.namespace, ops),
      this.storage.saveOutboxOps(this.namespace, outboxOps)
    ]);
    for (const op of ops) this.unsavedOps.delete(op.opId);
    for (const op of outboxOps) this.unsavedOutbox.delete(op.opId);
    this.opsSinceCompactionCheck += ops.length;
  }

  /**
   * Compacts the stored ops that the server is known to have. If that fails, the stored log is
   * unchanged and complete, so it is only tried again after as many new ops.
   */
  private async compactIfDue(): Promise<void> {
    if (!this.storageLoaded || this.storageError !== null || this.opsSinceCompactionCheck < this.compactAfter) return;
    // Waiting ops cannot be compacted yet; the acknowledgement of the last one comes back here.
    if (this.outboxMap.size > this.rejectedOpIds.size) return;
    this.opsSinceCompactionCheck = 0;
    try {
      if (!(await this.storage.compactLog(this.namespace, (op) => this.isOnServer(op), this.compactAfter))) return;
      this.logEvent('system', 'Compacted the local log');
    } catch (err) {
      this.logEvent('system', `Could not compact the local log: ${err instanceof Error ? err.message : String(err)}`);
    }
    this.emit();
  }

  private handleStorageFailure(err: unknown): void {
    this.storageError = err instanceof Error ? err.message : String(err);
    this.logEvent('system', `Local storage failed: ${this.storageError}`);
    this.clearStorageTimer();
    this.storageTimer = setTimeout(() => void this.retryStorage(), this.retryDelayMs);
    this.emit();
  }

  private async retryStorage(): Promise<void> {
    this.storageTimer = null;
    try {
      if (!this.storageLoaded) {
        const { meta } = await this.loadStoredState();
        if (!meta) await this.saveMeta(true);
        this.flushOutbox();
      }
      await this.writeLocally(Array.from(this.unsavedOps.values()), Array.from(this.unsavedOutbox.values()));
    } catch (err) {
      this.handleStorageFailure(err);
      return;
    }
    this.storageError = null;
    this.logEvent('system', 'Local storage works again');
    // Edits made during the write above were left for this moment.
    void this.saveLocally(Array.from(this.unsavedOps.values()), Array.from(this.unsavedOutbox.values()));
    this.emit();
  }

  private isOnServer(op: CrdtOp): boolean {
    return (
      op.seq <= (this.serverVersionVector[op.replicaId] ?? 0) ||
      (hasStandardId(op) && this.serverKnownSeqs.has(op.replicaId, op.seq))
    );
  }

  private noteOnServer(op: CrdtOp): void {
    if (!this.isOnServer(op) && hasStandardId(op)) this.serverKnownSeqs.add(op.replicaId, op.seq);
  }

  private clearStorageTimer(): void {
    if (this.storageTimer) {
      clearTimeout(this.storageTimer);
      this.storageTimer = null;
    }
  }

  private saveMeta(seeded = true): Promise<void> {
    // Do not overwrite a stored profile that could not be read yet.
    if (!this.storageLoaded) return Promise.resolve();
    const meta: LocalMetadata = {
      profile: { ...this.profile },
      lastActiveDocId: this.activeDocId,
      seeded,
      droppedSeqs: this.droppedSeqs.since()
    };
    return this.storage.saveMeta(this.namespace, meta).catch(() => undefined);
  }

  private logEvent(direction: SyncEventEntry['direction'], summary: string): void {
    this.events.push({
      id: this.nextEventId++,
      ts: Date.now(),
      direction,
      summary
    });
    if (this.events.length > MAX_EVENT_LOG) {
      this.events.splice(0, this.events.length - MAX_EVENT_LOG);
    }
  }

  private emit(): void {
    this.snapshotCache = null;
    for (const listener of this.listeners) {
      listener();
    }
  }

  subscribe(listener: () => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  getSnapshot(): SyncEngineSnapshot {
    if (this.snapshotCache) return this.snapshotCache;

    const documents = this.crdt.listDocuments();
    const activeDoc = this.activeDocId ? this.crdt.getDocument(this.activeDocId) : null;
    const mode = this.transport.getNetworkMode();

    let syncStatus: SyncStatusLabel;
    if (mode === 'offline' || this.transportStatus === 'offline') {
      syncStatus = 'offline';
    } else if (this.transportStatus === 'unauthorized') {
      syncStatus = 'unauthorized';
    } else if (this.transportStatus === 'connecting' || this.transportStatus === 'reconnecting') {
      syncStatus = 'reconnecting';
    } else if (!this.welcomed || this.outboxMap.size > this.rejectedOpIds.size || this.inFlightOpIds.size > 0) {
      syncStatus = 'syncing';
    } else {
      syncStatus = 'synced';
    }

    this.snapshotCache = {
      initialized: this.initialized,
      roomId: this.roomId,
      namespace: this.namespace,
      profile: { ...this.profile },
      documents,
      activeDocId: this.activeDocId,
      activeDoc,
      transportStatus: this.transportStatus,
      networkMode: mode,
      syncStatus,
      outboxCount: this.outboxMap.size,
      outboxOps: Array.from(this.outboxMap.values()),
      rejectedCount: this.rejectedOpIds.size,
      storageError: this.storageError,
      unsavedCount:
        this.storageError === null ? 0 : this.countUnsavedEdits(),
      serverVersionVector: { ...this.serverVersionVector },
      peers: Array.from(this.peersMap.values()).filter((p) => p.replicaId !== this.profile.replicaId),
      stats: this.crdt.getStats(this.activeDocId),
      events: this.events.slice(),
      lastRemoteEditAt: this.lastRemoteEditAt
    };

    return this.snapshotCache;
  }

  /** The starter document does not count: it is not the user's, and is created again if lost. */
  private countUnsavedEdits(): number {
    const unsaved = new Map([...this.unsavedOps, ...this.unsavedOutbox]);
    return Array.from(unsaved.values()).filter((op) => op.replicaId !== SEED_REPLICA_ID).length;
  }

  // --- Network & Sync Handlers ---

  setNetworkMode(mode: NetworkMode): void {
    this.logEvent('system', `Network mode → ${mode}`);
    if (mode === 'offline') this.welcomed = false;
    this.transport.setNetworkMode(mode);
    if (mode === 'offline') {
      this.peersMap.clear();
      this.clearInFlight();
    }
    this.emit();
  }

  private handleTransportOpen(): void {
    this.welcomed = false;
    const knownSeqs = this.crdt.getSeqsBeyondVersionVector();
    const versionVector = this.crdt.getVersionVector();
    // Without the list the server sends more than needed, which is better than a message it refuses.
    const sendsKnownSeqs = utf8Length(JSON.stringify([versionVector, knownSeqs])) <= MAX_BATCH_BYTES;
    this.logEvent('send', `sync:hello (VV keys: ${Object.keys(versionVector).length})`);
    this.transport.send({
      type: 'sync:hello',
      roomId: this.roomId,
      replicaId: this.profile.replicaId,
      versionVector,
      profile: { ...this.profile },
      acceptsRuns: true,
      ...(sendsKnownSeqs ? { knownSeqs } : {})
    });
  }

  private handleTransportClose(): void {
    this.welcomed = false;
    this.clearInFlight();
    this.clearSendTimer();
    this.waitingPresence = null;
    this.peersMap.clear();
    this.emit();
  }

  private handleServerMessage(msg: ServerWsMessage): void {
    switch (msg.type) {
      case 'sync:welcome': {
        // Happens when the browser profile was copied or restored from a backup.
        if ((msg.serverVersionVector[this.crdt.replicaId] ?? 0) > this.crdt.lastSeq) {
          this.useReplica(renewReplicaId(this.crdt.replicaId));
          this.logEvent('system', 'This replica id is in use elsewhere; switched to a new one');
          this.handleTransportOpen();
          return;
        }
        this.welcomed = true;
        this.serverVersionVector = { ...msg.serverVersionVector };
        this.maxOpBytes = msg.maxOpBytes ?? Infinity;
        this.serverKnownSeqs = new SeqRangeSet();
        if (isSeqRanges(msg.knownSeqs)) this.serverKnownSeqs.addAll(msg.knownSeqs);
        this.peersMap.clear();
        for (const peer of msg.peers) {
          this.peersMap.set(peer.replicaId, peer);
        }

        let saved = Promise.resolve();
        // A server of an older version sends no `packedOps`.
        const missingOps = msg.missingOps.concat((msg.packedOps ?? []).flatMap((entry) => unpackLine(entry) ?? []));
        if (missingOps.length > 0) {
          saved = this.applyRemoteOps(missingOps, 'sync:welcome');
        } else {
          this.logEvent('recv', 'sync:welcome (up to date)');
        }
        if (isSeqRanges(msg.droppedSeqs)) {
          this.droppedSeqs.addAll(msg.droppedSeqs);
          this.crdt.skipSeqs(msg.droppedSeqs);
          // Stored after the ops that replaced the dropped ones.
          void saved.then(() => this.saveMeta(true));
        }

        // Push any local ops that the server hasn't seen yet (including offline outbox).
        const serverMissing = this.crdt.getOpsSince(msg.serverVersionVector, this.serverKnownSeqs);
        for (const op of serverMissing) {
          this.outboxMap.set(op.opId, op);
        }
        if (serverMissing.length > 0) {
          saved = Promise.all([saved, this.saveLocally([], serverMissing)]).then(() => undefined);
        }
        void saved.then(() => this.compactIfDue());
        this.flushOutbox();
        this.emit();
        break;
      }

      case 'sync:ops': {
        this.serverVersionVector = { ...msg.serverVersionVector };
        for (const op of msg.ops) this.noteOnServer(op);
        void this.applyRemoteOps(msg.ops, 'WebSocket').then(() => this.compactIfDue());
        break;
      }

      case 'sync:ack': {
        this.serverVersionVector = { ...msg.serverVersionVector };
        const answered = [...msg.opIds, ...(msg.rejectedOpIds ?? [])].some((id) => this.inFlightOpIds.has(id));
        const acked: string[] = [];
        for (const opId of msg.opIds) {
          this.unsavedOutbox.delete(opId);
          const op = this.outboxMap.get(opId);
          if (op) {
            this.outboxMap.delete(opId);
            this.noteOnServer(op);
            this.rejectedOpIds.delete(opId);
            acked.push(opId);
          }
        }
        for (const opId of msg.rejectedOpIds ?? []) {
          if (this.outboxMap.has(opId)) this.rejectedOpIds.add(opId);
        }
        if (msg.rejectedOpIds?.length) {
          this.logEvent('system', `Server rejected ${msg.rejectedOpIds.length} op(s)`);
        }
        if (acked.length > 0) {
          void this.storage
            .removeOutboxOps(this.namespace, acked)
            .catch(() => undefined)
            .then(() => this.compactIfDue());
          this.logEvent('ack', `Server acknowledged ${acked.length} op(s)`);
        }
        if (answered) {
          this.clearInFlight();
          this.flushOutbox();
        }
        this.emit();
        break;
      }

      case 'presence:state': {
        this.peersMap.clear();
        for (const peer of msg.peers) {
          this.peersMap.set(peer.replicaId, peer);
        }
        this.emit();
        break;
      }

      case 'pong':
        break;

      case 'error': {
        this.logEvent('system', `Server error [${msg.code}]: ${msg.message}`);
        // Until the timer runs the batch stays in flight, so later edits cannot overtake it.
        if (this.inFlightOpIds.size > 0 && !this.resendTimer) {
          this.resendTimer = setTimeout(() => {
            this.clearInFlight();
            this.flushOutbox();
            this.emit();
          }, this.retryDelayMs);
        }
        this.emit();
        break;
      }
    }
  }

  /** Resolves once the ops were stored locally, or failed to be. */
  private applyRemoteOps(ops: readonly CrdtOp[], source: string): Promise<void> {
    const applied = this.crdt.applyOps(ops);
    if (applied.length === 0) return Promise.resolve();

    this.lastRemoteEditAt = Date.now();
    const saved = this.saveLocally(applied, []);
    this.logEvent('recv', `Applied ${applied.length} remote op(s) via ${source}`);

    const docs = this.crdt.listDocuments();
    if (!this.activeDocId || !docs.some((d) => d.id === this.activeDocId)) {
      this.activeDocId = docs[0]?.id ?? null;
    }

    this.emit();
    return saved;
  }

  private clearInFlight(): void {
    this.inFlightOpIds.clear();
    if (this.resendTimer) {
      clearTimeout(this.resendTimer);
      this.resendTimer = null;
    }
  }

  private clearSendTimer(): void {
    if (this.sendTimer) {
      clearTimeout(this.sendTimer);
      this.sendTimer = null;
    }
  }

  /** Sends what is waiting, unless the pause after the last messages is still running. */
  flushOutbox(): void {
    if (this.sendTimer || !this.transport.isOpen()) return;
    // Ops go first, because the cursor may be next to a character that was just typed.
    let messages = this.sendNextBatch();
    if (this.waitingPresence && this.sendPresence(this.waitingPresence)) messages += 1;
    this.waitingPresence = null;
    if (messages === 0) return;
    this.sendTimer = setTimeout(() => {
      this.sendTimer = null;
      this.flushOutbox();
      this.emit();
    }, Math.min(messages * SEND_PAUSE_MS, MAX_SEND_PAUSE_MS));
  }

  /**
   * Sends the next batch of waiting ops; its acknowledgement triggers the one after it.
   * Version vectors only record the highest seq per replica, so ops must reach the server in
   * order and without gaps, or peers that reconnect in between would never receive them.
   * Returns the number of messages sent.
   */
  private sendNextBatch(): number {
    if (this.inFlightOpIds.size > 0) return 0;
    const waiting = Array.from(this.outboxMap.values())
      .filter((op) => !this.rejectedOpIds.has(op.opId))
      .sort((a, b) => compareHlc(a.hlc, b.hlc));

    const ops: CrdtOp[] = [];
    let bytes = 0;
    for (const op of waiting) {
      const text = JSON.stringify(op);
      const size = utf8Length(text);
      if (text.length > MAX_OP_CHARS || size > this.maxOpBytes) {
        this.rejectedOpIds.add(op.opId);
        this.logEvent('system', `Op ${op.opId} is too large to sync`);
        continue;
      }
      // One more byte for the comma.
      if (ops.length > 0 && (ops.length === MAX_BATCH_OPS || bytes + size + 1 > MAX_BATCH_BYTES)) break;
      bytes += size + 1;
      ops.push(op);
      if (bytes > MAX_BATCH_BYTES) break;
    }
    if (ops.length === 0) return 0;

    const messages =
      bytes > MAX_BATCH_BYTES
        ? this.sendInParts(ops[0])
        : Number(this.transport.send({ type: 'sync:ops', roomId: this.roomId, ops }));
    if (messages > 0) {
      for (const op of ops) this.inFlightOpIds.add(op.opId);
      this.logEvent('send', `Flushed ${ops.length} queued op(s) to server`);
    }
    return messages;
  }

  /**
   * Sends one op as several messages that each fit the server's payload limit. The server
   * stores and acknowledges the op only once it is complete; after a disconnect halfway
   * through it drops the parts, and the op is sent again from the start. Returns the number of
   * messages, or 0 if the connection was lost.
   */
  private sendInParts(op: CrdtOp): number {
    const parts = splitJsonText(JSON.stringify(op), MAX_BATCH_BYTES);
    const total = parts.length;
    for (const [index, data] of parts.entries()) {
      if (!this.transport.send({ type: 'sync:ops-part', roomId: this.roomId, opId: op.opId, index, total, data })) {
        return 0;
      }
    }
    return total;
  }

  private commitLocalOps(ops: readonly CrdtOp[]): void {
    if (ops.length === 0) return;

    for (const op of ops) {
      this.outboxMap.set(op.opId, op);
    }

    // Persist asynchronously while keeping local UI latency at 0ms.
    void this.saveLocally(ops, ops);

    if (this.channel && this.transport.getNetworkMode() !== 'offline') {
      try {
        this.channel.postMessage({ type: 'ops', from: this.profile.replicaId, ops });
      } catch {
        // Ignore broadcast errors
      }
    }

    this.logEvent('local', `Generated ${ops.length} local op(s) (${ops[0].type})`);
    this.flushOutbox();
    this.emit();
  }

  // --- Profile & Selection ---

  setActiveDoc(docId: string | null): void {
    if (this.activeDocId === docId) return;
    this.activeDocId = docId;
    this.saveMeta(true);
    this.updatePresence({ activeDocId: docId, cursorAnchor: null, selectionEndAnchor: null, cursorIndex: null, isTyping: false });
    this.emit();
  }

  setDisplayName(displayName: string): void {
    const trimmed = displayName.trim() || this.profile.replicaId;
    this.profile = { ...this.profile, displayName: trimmed };
    this.saveMeta(true);
    this.updatePresence({ activeDocId: this.activeDocId, cursorAnchor: null, selectionEndAnchor: null, cursorIndex: null, isTyping: false });
    this.emit();
  }

  /** Only the newest update is sent when several are made during a pause. */
  updatePresence(partial: LocalPresence): void {
    if (!this.transport.isOpen()) return;
    this.waitingPresence = partial;
    this.flushOutbox();
  }

  private sendPresence(partial: LocalPresence): boolean {
    return this.transport.send({
      type: 'presence:update',
      roomId: this.roomId,
      presence: {
        ...this.profile,
        ...partial,
        lastSeen: Date.now()
      }
    });
  }

  // --- Local-First Mutations ---

  createDocument(title = 'Untitled Note', accent?: string): string {
    const { docId, ops } = this.crdt.createDocument(title, accent);
    this.activeDocId = docId;
    this.saveMeta(true);
    this.commitLocalOps(ops);
    return docId;
  }

  deleteDocument(docId: string): void {
    const ops = this.crdt.deleteDocument(docId);
    if (this.activeDocId === docId) {
      this.activeDocId = this.crdt.listDocuments()[0]?.id ?? null;
      this.saveMeta(true);
    }
    this.commitLocalOps(ops);
  }

  setDocumentTitle(docId: string, title: string): void {
    this.commitLocalOps(this.crdt.setDocumentTitle(docId, title));
  }

  setDocumentAccent(docId: string, accent: string): void {
    this.commitLocalOps(this.crdt.setDocumentAccent(docId, accent));
  }

  addTag(docId: string, tagName: string): void {
    this.commitLocalOps(this.crdt.addTag(docId, tagName));
  }

  removeTag(docId: string, tagName: string): void {
    this.commitLocalOps(this.crdt.removeTag(docId, tagName));
  }

  updateDocumentText(docId: string, nextText: string): void {
    this.commitLocalOps(this.crdt.updateDocumentText(docId, nextText));
  }

  addTask(docId: string, title: string, priority: TaskPriority = 'medium'): string {
    const { taskId, ops } = this.crdt.addTask(docId, title, priority);
    this.commitLocalOps(ops);
    return taskId;
  }

  deleteTask(docId: string, taskId: string): void {
    this.commitLocalOps(this.crdt.deleteTask(docId, taskId));
  }

  setTaskTitle(docId: string, taskId: string, title: string): void {
    this.commitLocalOps(this.crdt.setTaskTitle(docId, taskId, title));
  }

  setTaskDone(docId: string, taskId: string, done: boolean): void {
    this.commitLocalOps(this.crdt.setTaskDone(docId, taskId, done));
  }

  setTaskPriority(docId: string, taskId: string, priority: TaskPriority): void {
    this.commitLocalOps(this.crdt.setTaskPriority(docId, taskId, priority));
  }

  // --- Cursor Anchors ---

  getTextAnchorAt(docId: string, offset: number): RgaId | null {
    return this.crdt.getTextAnchorAt(docId, offset);
  }

  resolveTextAnchor(docId: string, anchor: RgaId | null): number {
    return this.crdt.resolveTextAnchor(docId, anchor);
  }

  // --- Diagnostics ---

  exportDebugSnapshot(): WorkspaceDebugSnapshot {
    return this.crdt.exportDebugSnapshot();
  }

  async resetLocalState(): Promise<void> {
    await this.storage.clearNamespace(this.namespace);
    this.droppedSeqs = new SeqRangeSet();
    this.outboxMap.clear();
    this.rejectedOpIds.clear();
    this.unsavedOps.clear();
    this.unsavedOutbox.clear();
    this.storageError = null;
    this.clearStorageTimer();
    this.logEvent('system', 'Cleared local storage namespace');
    this.emit();
  }
}
