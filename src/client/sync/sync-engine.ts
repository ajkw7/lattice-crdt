import { createSeedOps, WorkspaceCRDT, type DocumentSummaryView, type DocumentView, type WorkspaceDebugSnapshot, type WorkspaceStats } from '../../shared/crdt/workspace-crdt.js';
import type { RgaId } from '../../shared/crdt/rga-text.js';
import type { CrdtOp, PeerProfile, PresenceState, ServerWsMessage, TaskPriority, VersionVector } from '../../shared/protocol/types.js';
import type { LocalMetadata, StorageAdapter } from '../storage/adapter.js';
import { WsTransport, type NetworkMode, type TransportStatus, type WebSocketLike } from './ws-transport.js';

export type SyncStatusLabel = 'synced' | 'syncing' | 'offline' | 'reconnecting';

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
}

const MAX_EVENT_LOG = 100;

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
  private transportStatus: TransportStatus = 'offline';
  private serverVersionVector: VersionVector = {};
  private readonly outboxMap = new Map<string, CrdtOp>();
  private readonly peersMap = new Map<string, PresenceState>();
  private readonly listeners = new Set<() => void>();
  private readonly events: SyncEventEntry[] = [];
  private nextEventId = 1;
  private lastRemoteEditAt = 0;
  private channel: BroadcastChannel | null = null;
  private snapshotCache: SyncEngineSnapshot | null = null;
  private hasInFlightSync = false;

  constructor(options: SyncEngineOptions) {
    this.roomId = options.roomId;
    this.namespace = options.namespace;
    this.storage = options.storage;
    this.disableBroadcastChannel = options.disableBroadcastChannel ?? false;
    this.seedIfEmpty = options.seedIfEmpty ?? true;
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

  async init(): Promise<void> {
    if (this.initialized) return;

    const [persistedOps, persistedOutbox, meta] = await Promise.all([
      this.storage.loadAllOps(this.namespace),
      this.storage.loadOutbox(this.namespace),
      this.storage.loadMeta(this.namespace)
    ]);

    if (meta) {
      this.profile = {
        ...this.profile,
        displayName: meta.profile.displayName || this.profile.displayName,
        color: meta.profile.color || this.profile.color
      };
      this.activeDocId = meta.lastActiveDocId;
    }

    if (persistedOps.length > 0) {
      this.crdt.applyOps(persistedOps);
      this.logEvent('system', `Hydrated ${persistedOps.length} ops from local storage`);
    }

    for (const op of persistedOutbox) {
      this.outboxMap.set(op.opId, op);
      this.crdt.applyOp(op);
    }

    if (this.seedIfEmpty && persistedOps.length === 0 && !meta?.seeded) {
      const seedOps = createSeedOps();
      this.crdt.applyOps(seedOps);
      await this.storage.saveOps(this.namespace, seedOps);
      await this.saveMeta(true);
      this.logEvent('system', `Initialized workspace with ${seedOps.length} starter CRDT ops`);
    } else if (!meta) {
      await this.saveMeta(true);
    }

    const docs = this.crdt.listDocuments();
    if (!this.activeDocId || !docs.some((d) => d.id === this.activeDocId)) {
      this.activeDocId = docs[0]?.id ?? null;
    }

    this.setupBroadcastChannel();
    this.initialized = true;
    this.emit();

    this.transport.start();
  }

  dispose(): void {
    this.transport.stop();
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
          this.applyRemoteOps(data.ops, 'BroadcastChannel');
        }
      };
    } catch {
      this.channel = null;
    }
  }

  private saveMeta(seeded = true): Promise<void> {
    const meta: LocalMetadata = {
      profile: { ...this.profile },
      lastActiveDocId: this.activeDocId,
      seeded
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
    } else if (this.transportStatus === 'connecting' || this.transportStatus === 'reconnecting') {
      syncStatus = 'reconnecting';
    } else if (this.outboxMap.size > 0 || this.hasInFlightSync) {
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
      serverVersionVector: { ...this.serverVersionVector },
      peers: Array.from(this.peersMap.values()).filter((p) => p.replicaId !== this.profile.replicaId),
      stats: this.crdt.getStats(this.activeDocId),
      events: this.events.slice(),
      lastRemoteEditAt: this.lastRemoteEditAt
    };

    return this.snapshotCache;
  }

  // --- Network & Sync Handlers ---

  setNetworkMode(mode: NetworkMode): void {
    this.logEvent('system', `Network mode → ${mode}`);
    this.transport.setNetworkMode(mode);
    if (mode === 'offline') {
      this.peersMap.clear();
      this.hasInFlightSync = false;
    }
    this.emit();
  }

  private handleTransportOpen(): void {
    this.logEvent('send', `sync:hello (VV keys: ${Object.keys(this.crdt.getVersionVector()).length})`);
    this.transport.send({
      type: 'sync:hello',
      roomId: this.roomId,
      replicaId: this.profile.replicaId,
      versionVector: this.crdt.getVersionVector(),
      profile: { ...this.profile }
    });
  }

  private handleTransportClose(): void {
    this.hasInFlightSync = false;
    this.peersMap.clear();
    this.emit();
  }

  private handleServerMessage(msg: ServerWsMessage): void {
    switch (msg.type) {
      case 'sync:welcome': {
        this.serverVersionVector = { ...msg.serverVersionVector };
        this.peersMap.clear();
        for (const peer of msg.peers) {
          this.peersMap.set(peer.replicaId, peer);
        }

        if (msg.missingOps.length > 0) {
          this.applyRemoteOps(msg.missingOps, 'sync:welcome');
        } else {
          this.logEvent('recv', 'sync:welcome (up to date)');
        }

        // Push any local ops that the server hasn't seen yet (including offline outbox).
        const serverMissing = this.crdt.getOpsSince(msg.serverVersionVector);
        for (const op of serverMissing) {
          this.outboxMap.set(op.opId, op);
        }
        if (serverMissing.length > 0) {
          this.storage.saveOutboxOps(this.namespace, serverMissing).catch(() => undefined);
        }
        this.flushOutbox();
        this.emit();
        break;
      }

      case 'sync:ops': {
        this.serverVersionVector = { ...msg.serverVersionVector };
        this.applyRemoteOps(msg.ops, 'WebSocket');
        break;
      }

      case 'sync:ack': {
        this.serverVersionVector = { ...msg.serverVersionVector };
        this.hasInFlightSync = false;
        const acked: string[] = [];
        for (const opId of msg.opIds) {
          if (this.outboxMap.delete(opId)) {
            acked.push(opId);
          }
        }
        if (acked.length > 0) {
          this.storage.removeOutboxOps(this.namespace, acked).catch(() => undefined);
          this.logEvent('ack', `Server acknowledged ${acked.length} op(s)`);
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
        this.emit();
        break;
      }
    }
  }

  private applyRemoteOps(ops: readonly CrdtOp[], source: string): void {
    const applied = this.crdt.applyOps(ops);
    if (applied.length === 0) return;

    this.lastRemoteEditAt = Date.now();
    this.storage.saveOps(this.namespace, applied).catch(() => undefined);
    this.logEvent('recv', `Applied ${applied.length} remote op(s) via ${source}`);

    const docs = this.crdt.listDocuments();
    if (!this.activeDocId || !docs.some((d) => d.id === this.activeDocId)) {
      this.activeDocId = docs[0]?.id ?? null;
    }

    this.emit();
  }

  flushOutbox(): void {
    if (!this.transport.isOpen() || this.outboxMap.size === 0) return;
    const ops = Array.from(this.outboxMap.values());
    this.hasInFlightSync = true;
    const sent = this.transport.send({
      type: 'sync:ops',
      roomId: this.roomId,
      ops
    });
    if (sent) {
      this.logEvent('send', `Flushed ${ops.length} queued op(s) to server`);
    } else {
      this.hasInFlightSync = false;
    }
  }

  private commitLocalOps(ops: readonly CrdtOp[]): void {
    if (ops.length === 0) return;

    for (const op of ops) {
      this.outboxMap.set(op.opId, op);
    }

    // Persist asynchronously while keeping local UI latency at 0ms.
    this.storage.saveOps(this.namespace, ops).catch(() => undefined);
    this.storage.saveOutboxOps(this.namespace, ops).catch(() => undefined);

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

  updatePresence(partial: Omit<PresenceState, 'replicaId' | 'displayName' | 'color' | 'lastSeen'>): void {
    if (!this.transport.isOpen()) return;
    this.transport.send({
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

  getTextAnchorAt(docId: string, visibleIndex: number): RgaId | null {
    return this.crdt.getTextAnchorAt(docId, visibleIndex);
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
    this.outboxMap.clear();
    this.logEvent('system', 'Cleared local storage namespace');
    this.emit();
  }
}
