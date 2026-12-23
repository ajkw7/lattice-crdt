import { compareHlc, HlcClock, type HlcTimestamp } from './hlc.js';
import { LwwRegister } from './lww-register.js';
import { OrSet } from './or-set.js';
import { RgaText, type RgaId, type RgaStats } from './rga-text.js';
import { SeqRangeSet } from '../protocol/seq-ranges.js';
import { computeMissingOps } from '../protocol/sync-helpers.js';
import type { CrdtOp, CrdtOpPayload, SeqRanges, TaskPriority, VersionVector } from '../protocol/types.js';

export const DOC_ACCENT_COLORS = [
  '#38bdf8',
  '#818cf8',
  '#34d399',
  '#fbbf24',
  '#fb7185',
  '#a78bfa'
] as const;

interface TaskState {
  id: string;
  title: LwwRegister<string>;
  done: LwwRegister<boolean>;
  priority: LwwRegister<TaskPriority>;
  createdAt: number;
}

interface DocumentState {
  id: string;
  title: LwwRegister<string>;
  accent: LwwRegister<string>;
  tags: OrSet;
  text: RgaText;
  taskSet: OrSet;
  taskOrder: RgaText;
  tasks: Map<string, TaskState>;
  updatedAt: number;
}

export interface TaskView {
  id: string;
  title: string;
  done: boolean;
  priority: TaskPriority;
}

export interface DocumentSummaryView {
  id: string;
  title: string;
  accent: string;
  tags: string[];
  taskTotal: number;
  taskDone: number;
  charCount: number;
  updatedAt: number;
}

export interface DocumentView {
  id: string;
  title: string;
  accent: string;
  tags: string[];
  text: string;
  tasks: TaskView[];
  updatedAt: number;
  rgaStats: RgaStats;
}

export interface WorkspaceStats {
  replicaId: string;
  totalOps: number;
  documentCount: number;
  totalTasks: number;
  hlc: HlcTimestamp;
  versionVector: VersionVector;
  activeDocRgaStats: RgaStats | null;
}

export interface WorkspaceDebugSnapshot {
  replicaId: string;
  hlc: HlcTimestamp;
  versionVector: VersionVector;
  documents: DocumentView[];
  opCount: number;
}

function makeShortId(prefix: string, replicaId: string, seq: number): string {
  return `${prefix}-${replicaId}-${seq.toString(36)}`;
}

/**
 * Composite Workspace CRDT aggregating:
 * - Document collection: OR-Set (add-wins)
 * - Document title / accent: LWW-Registers (HLC)
 * - Document tags: OR-Set (add-wins)
 * - Document body text: RGA sequence CRDT
 * - Document tasks: OR-Set membership + RGA ordering + LWW fields
 */
export class WorkspaceCRDT {
  private localReplicaId: string;
  private clock: HlcClock;
  private seq = 0;

  private readonly appliedOpIds = new Set<string>();
  private readonly opLog: CrdtOp[] = [];
  private readonly versionVector: VersionVector = {};
  private readonly seenSeqByReplica = new Map<string, Set<number>>();

  private readonly docSet = new OrSet();
  private readonly docs = new Map<string, DocumentState>();

  constructor(replicaId: string) {
    this.localReplicaId = replicaId;
    this.clock = new HlcClock(replicaId);
  }

  get replicaId(): string {
    return this.localReplicaId;
  }

  /** The last seq used by this replica; 0 before its first op. */
  get lastSeq(): number {
    return this.seq;
  }

  /** Makes later local ops use another id. `lastSeq` is the last seq already used with it. */
  switchReplica(replicaId: string, lastSeq = 0): void {
    this.localReplicaId = replicaId;
    this.seq = lastSeq;
    this.clock = new HlcClock(replicaId, this.clock.current());
  }

  /** True when exactly the ops 1 to `lastSeq` of the replica are here or were counted as seen. */
  hasAllOpsOf(replicaId: string, lastSeq: number): boolean {
    const hasLaterOps = (this.seenSeqByReplica.get(replicaId)?.size ?? 0) > 0;
    return (this.versionVector[replicaId] ?? 0) === lastSeq && !hasLaterOps;
  }

  private getOrCreateDoc(docId: string): DocumentState {
    let doc = this.docs.get(docId);
    if (!doc) {
      doc = {
        id: docId,
        title: new LwwRegister<string>('Untitled Note'),
        accent: new LwwRegister<string>(DOC_ACCENT_COLORS[0]),
        tags: new OrSet(),
        text: new RgaText(),
        taskSet: new OrSet(),
        taskOrder: new RgaText(),
        tasks: new Map<string, TaskState>(),
        updatedAt: 0
      };
      this.docs.set(docId, doc);
    }
    return doc;
  }

  private getOrCreateTask(doc: DocumentState, taskId: string): TaskState {
    let task = doc.tasks.get(taskId);
    if (!task) {
      task = {
        id: taskId,
        title: new LwwRegister<string>(''),
        done: new LwwRegister<boolean>(false),
        priority: new LwwRegister<TaskPriority>('medium'),
        createdAt: 0
      };
      doc.tasks.set(taskId, task);
    }
    return task;
  }

  private createLocalOp(payload: CrdtOpPayload): CrdtOp {
    this.seq += 1;
    const hlc = this.clock.tick();
    const opId = `${this.replicaId}:${this.seq}`;
    const op: CrdtOp = {
      opId,
      replicaId: this.replicaId,
      seq: this.seq,
      hlc,
      ...payload
    };
    this.applyOp(op);
    return op;
  }

  private advanceVersionVector(replicaId: string, seq: number): void {
    const current = this.versionVector[replicaId] ?? 0;
    if (seq <= current) return;
    let seen = this.seenSeqByReplica.get(replicaId);
    if (!seen) {
      seen = new Set<number>();
      this.seenSeqByReplica.set(replicaId, seen);
    }
    seen.add(seq);

    let next = current;
    while (seen.has(next + 1)) {
      next += 1;
      seen.delete(next);
    }
    this.versionVector[replicaId] = next;
  }

  /** Counts ops as seen that no longer exist because newer ones made them ineffective. */
  skipSeqs(ranges: SeqRanges): void {
    for (const [replicaId, list] of Object.entries(ranges)) {
      for (const [from, to] of list) {
        for (let seq = Math.max(from, (this.versionVector[replicaId] ?? 0) + 1); seq <= to; seq++) {
          this.advanceVersionVector(replicaId, seq);
        }
      }
    }
  }

  applyOp(op: CrdtOp): boolean {
    if (this.appliedOpIds.has(op.opId)) {
      return false;
    }

    this.appliedOpIds.add(op.opId);
    this.opLog.push(op);

    // Keep local seq counter ahead of any persisted ops belonging to this replica.
    if (op.replicaId === this.replicaId && op.seq > this.seq) {
      this.seq = op.seq;
    }

    this.clock.receive(op.hlc);
    this.advanceVersionVector(op.replicaId, op.seq);

    switch (op.type) {
      case 'doc:add': {
        this.docSet.applyAdd(op.docId, op.tag);
        const doc = this.getOrCreateDoc(op.docId);
        if (op.hlc.wallTime > doc.updatedAt) doc.updatedAt = op.hlc.wallTime;
        break;
      }
      case 'doc:remove': {
        this.docSet.applyRemove(op.docId, op.observedTags);
        break;
      }
      case 'doc:set-title': {
        const doc = this.getOrCreateDoc(op.docId);
        if (doc.title.apply(op.title, op.hlc) && op.hlc.wallTime > doc.updatedAt) {
          doc.updatedAt = op.hlc.wallTime;
        }
        break;
      }
      case 'doc:set-accent': {
        const doc = this.getOrCreateDoc(op.docId);
        if (doc.accent.apply(op.accent, op.hlc) && op.hlc.wallTime > doc.updatedAt) {
          doc.updatedAt = op.hlc.wallTime;
        }
        break;
      }
      case 'doc:tag-add': {
        const doc = this.getOrCreateDoc(op.docId);
        doc.tags.applyAdd(op.tagName, op.tag);
        if (op.hlc.wallTime > doc.updatedAt) doc.updatedAt = op.hlc.wallTime;
        break;
      }
      case 'doc:tag-remove': {
        const doc = this.getOrCreateDoc(op.docId);
        doc.tags.applyRemove(op.tagName, op.observedTags);
        if (op.hlc.wallTime > doc.updatedAt) doc.updatedAt = op.hlc.wallTime;
        break;
      }
      case 'doc:text-insert': {
        const doc = this.getOrCreateDoc(op.docId);
        doc.text.applyInsert(op.id, op.originLeft, op.value);
        if (op.hlc.wallTime > doc.updatedAt) doc.updatedAt = op.hlc.wallTime;
        break;
      }
      case 'doc:text-delete': {
        const doc = this.getOrCreateDoc(op.docId);
        doc.text.applyDelete(op.targetId);
        if (op.hlc.wallTime > doc.updatedAt) doc.updatedAt = op.hlc.wallTime;
        break;
      }
      case 'task:add': {
        const doc = this.getOrCreateDoc(op.docId);
        doc.taskSet.applyAdd(op.taskId, op.tag);
        doc.taskOrder.applyInsert(op.orderId, op.originLeft, op.taskId);
        const task = this.getOrCreateTask(doc, op.taskId);
        if (task.createdAt === 0 || op.hlc.wallTime < task.createdAt) {
          task.createdAt = op.hlc.wallTime;
        }
        if (op.hlc.wallTime > doc.updatedAt) doc.updatedAt = op.hlc.wallTime;
        break;
      }
      case 'task:remove': {
        const doc = this.getOrCreateDoc(op.docId);
        doc.taskSet.applyRemove(op.taskId, op.observedTags);
        if (op.hlc.wallTime > doc.updatedAt) doc.updatedAt = op.hlc.wallTime;
        break;
      }
      case 'task:set-title': {
        const doc = this.getOrCreateDoc(op.docId);
        const task = this.getOrCreateTask(doc, op.taskId);
        if (task.title.apply(op.title, op.hlc) && op.hlc.wallTime > doc.updatedAt) {
          doc.updatedAt = op.hlc.wallTime;
        }
        break;
      }
      case 'task:set-done': {
        const doc = this.getOrCreateDoc(op.docId);
        const task = this.getOrCreateTask(doc, op.taskId);
        if (task.done.apply(op.done, op.hlc) && op.hlc.wallTime > doc.updatedAt) {
          doc.updatedAt = op.hlc.wallTime;
        }
        break;
      }
      case 'task:set-priority': {
        const doc = this.getOrCreateDoc(op.docId);
        const task = this.getOrCreateTask(doc, op.taskId);
        if (task.priority.apply(op.priority, op.hlc) && op.hlc.wallTime > doc.updatedAt) {
          doc.updatedAt = op.hlc.wallTime;
        }
        break;
      }
    }

    return true;
  }

  applyOps(ops: readonly CrdtOp[]): CrdtOp[] {
    const applied: CrdtOp[] = [];
    for (const op of ops) {
      if (this.applyOp(op)) {
        applied.push(op);
      }
    }
    return applied;
  }

  // --- High-level local mutations ---

  createDocument(title: string, accent: string = DOC_ACCENT_COLORS[0]): { docId: string; ops: CrdtOp[] } {
    const docId = makeShortId('doc', this.replicaId, this.seq + 1);
    const ops: CrdtOp[] = [];
    ops.push(
      this.createLocalOp({
        type: 'doc:add',
        docId,
        tag: makeShortId('dtag', this.replicaId, this.seq + 1)
      })
    );
    ops.push(
      this.createLocalOp({
        type: 'doc:set-title',
        docId,
        title
      })
    );
    ops.push(
      this.createLocalOp({
        type: 'doc:set-accent',
        docId,
        accent
      })
    );
    return { docId, ops };
  }

  deleteDocument(docId: string): CrdtOp[] {
    const observedTags = this.docSet.getTags(docId);
    if (observedTags.length === 0) return [];
    return [
      this.createLocalOp({
        type: 'doc:remove',
        docId,
        observedTags
      })
    ];
  }

  setDocumentTitle(docId: string, title: string): CrdtOp[] {
    return [
      this.createLocalOp({
        type: 'doc:set-title',
        docId,
        title
      })
    ];
  }

  setDocumentAccent(docId: string, accent: string): CrdtOp[] {
    return [
      this.createLocalOp({
        type: 'doc:set-accent',
        docId,
        accent
      })
    ];
  }

  addTag(docId: string, rawTagName: string): CrdtOp[] {
    const tagName = rawTagName.trim().toLowerCase();
    if (!tagName) return [];
    const doc = this.getOrCreateDoc(docId);
    if (doc.tags.has(tagName)) return [];
    return [
      this.createLocalOp({
        type: 'doc:tag-add',
        docId,
        tagName,
        tag: makeShortId('tag', this.replicaId, this.seq + 1)
      })
    ];
  }

  removeTag(docId: string, tagName: string): CrdtOp[] {
    const doc = this.docs.get(docId);
    if (!doc) return [];
    const observedTags = doc.tags.getTags(tagName);
    if (observedTags.length === 0) return [];
    return [
      this.createLocalOp({
        type: 'doc:tag-remove',
        docId,
        tagName,
        observedTags
      })
    ];
  }

  updateDocumentText(docId: string, nextText: string): CrdtOp[] {
    const doc = this.getOrCreateDoc(docId);
    const diffOps = doc.text.computeLocalDiffOps(nextText, this.replicaId);
    if (diffOps.length === 0) return [];

    const ops: CrdtOp[] = [];
    for (const diff of diffOps) {
      this.seq += 1;
      const hlc = this.clock.tick();
      const opId = `${this.replicaId}:${this.seq}`;
      const op: CrdtOp =
        diff.kind === 'insert'
          ? {
              opId,
              replicaId: this.replicaId,
              seq: this.seq,
              hlc,
              type: 'doc:text-insert',
              docId,
              id: diff.id,
              originLeft: diff.originLeft,
              value: diff.value
            }
          : {
              opId,
              replicaId: this.replicaId,
              seq: this.seq,
              hlc,
              type: 'doc:text-delete',
              docId,
              targetId: diff.targetId
            };

      // Text CRDT already applied this diff in computeLocalDiffOps; record op metadata.
      this.appliedOpIds.add(op.opId);
      this.opLog.push(op);
      this.advanceVersionVector(op.replicaId, op.seq);
      if (op.hlc.wallTime > doc.updatedAt) doc.updatedAt = op.hlc.wallTime;
      ops.push(op);
    }
    return ops;
  }

  addTask(docId: string, title: string, priority: TaskPriority = 'medium'): { taskId: string; ops: CrdtOp[] } {
    const doc = this.getOrCreateDoc(docId);
    const taskId = makeShortId('task', this.replicaId, this.seq + 1);
    const visibleOrder = doc.taskOrder.getVisibleNodes();
    const originLeft = visibleOrder.length > 0 ? { ...visibleOrder[visibleOrder.length - 1].id } : null;
    const orderId = doc.taskOrder.nextId(this.replicaId);

    const ops: CrdtOp[] = [];
    ops.push(
      this.createLocalOp({
        type: 'task:add',
        docId,
        taskId,
        tag: makeShortId('ttag', this.replicaId, this.seq + 1),
        orderId,
        originLeft
      })
    );
    ops.push(
      this.createLocalOp({
        type: 'task:set-title',
        docId,
        taskId,
        title: title.trim() || 'Untitled task'
      })
    );
    ops.push(
      this.createLocalOp({
        type: 'task:set-priority',
        docId,
        taskId,
        priority
      })
    );
    return { taskId, ops };
  }

  deleteTask(docId: string, taskId: string): CrdtOp[] {
    const doc = this.docs.get(docId);
    if (!doc) return [];
    const observedTags = doc.taskSet.getTags(taskId);
    if (observedTags.length === 0) return [];
    return [
      this.createLocalOp({
        type: 'task:remove',
        docId,
        taskId,
        observedTags
      })
    ];
  }

  setTaskTitle(docId: string, taskId: string, title: string): CrdtOp[] {
    return [
      this.createLocalOp({
        type: 'task:set-title',
        docId,
        taskId,
        title
      })
    ];
  }

  setTaskDone(docId: string, taskId: string, done: boolean): CrdtOp[] {
    return [
      this.createLocalOp({
        type: 'task:set-done',
        docId,
        taskId,
        done
      })
    ];
  }

  setTaskPriority(docId: string, taskId: string, priority: TaskPriority): CrdtOp[] {
    return [
      this.createLocalOp({
        type: 'task:set-priority',
        docId,
        taskId,
        priority
      })
    ];
  }

  // --- Cursor Anchor Helpers ---

  /** Offsets here are UTF-16 units, like `DocumentView.text` and DOM selections. */
  getTextAnchorAt(docId: string, offset: number): RgaId | null {
    const doc = this.docs.get(docId);
    if (!doc) return null;
    return doc.text.anchorAt(offset);
  }

  resolveTextAnchor(docId: string, anchor: RgaId | null): number {
    const doc = this.docs.get(docId);
    if (!doc) return 0;
    return doc.text.resolveAnchor(anchor);
  }

  // --- Read Projections ---

  private getOrderedTaskViews(doc: DocumentState): TaskView[] {
    const seen = new Set<string>();
    const orderedIds: string[] = [];

    for (const node of doc.taskOrder.getVisibleNodes()) {
      const taskId = node.value;
      if (doc.taskSet.has(taskId) && !seen.has(taskId)) {
        seen.add(taskId);
        orderedIds.push(taskId);
      }
    }

    // Fallback for any task whose task:add arrived out of order.
    for (const taskId of doc.taskSet.values()) {
      if (!seen.has(taskId)) {
        seen.add(taskId);
        orderedIds.push(taskId);
      }
    }

    return orderedIds.map((taskId) => {
      const task = doc.tasks.get(taskId);
      return {
        id: taskId,
        title: task ? task.title.get() : '',
        done: task ? task.done.get() : false,
        priority: task ? task.priority.get() : 'medium'
      };
    });
  }

  listDocuments(): DocumentSummaryView[] {
    const activeIds = this.docSet.values();
    const summaries: DocumentSummaryView[] = [];

    for (const docId of activeIds) {
      const doc = this.docs.get(docId);
      if (!doc) continue;
      const activeTasks = doc.taskSet.values();
      let taskDone = 0;
      for (const taskId of activeTasks) {
        if (doc.tasks.get(taskId)?.done.get()) {
          taskDone += 1;
        }
      }
      summaries.push({
        id: docId,
        title: doc.title.get(),
        accent: doc.accent.get(),
        tags: doc.tags.values(),
        taskTotal: activeTasks.length,
        taskDone,
        charCount: doc.text.stats().visibleCount,
        updatedAt: doc.updatedAt
      });
    }

    return summaries.sort((a, b) => {
      if (b.updatedAt !== a.updatedAt) return b.updatedAt - a.updatedAt;
      return a.id.localeCompare(b.id);
    });
  }

  getDocument(docId: string): DocumentView | null {
    if (!this.docSet.has(docId)) return null;
    const doc = this.docs.get(docId);
    if (!doc) return null;

    return {
      id: docId,
      title: doc.title.get(),
      accent: doc.accent.get(),
      tags: doc.tags.values(),
      text: doc.text.toString(),
      tasks: this.getOrderedTaskViews(doc),
      updatedAt: doc.updatedAt,
      rgaStats: doc.text.stats()
    };
  }

  getVersionVector(): VersionVector {
    return { ...this.versionVector };
  }

  getAllOps(): CrdtOp[] {
    return this.opLog.slice();
  }

  getOpsSince(targetVV: VersionVector, known?: SeqRangeSet): CrdtOp[] {
    return computeMissingOps(this.opLog, targetVV, known);
  }

  /** Seqs that are here or were counted as seen although the version vector does not cover them. */
  getSeqsBeyondVersionVector(): SeqRanges {
    const seqs = new SeqRangeSet();
    for (const [replicaId, seen] of this.seenSeqByReplica) {
      for (const seq of Array.from(seen).sort((a, b) => a - b)) seqs.add(replicaId, seq);
    }
    return seqs.since();
  }

  getHlc(): HlcTimestamp {
    return this.clock.current();
  }

  getStats(activeDocId: string | null = null): WorkspaceStats {
    const activeIds = this.docSet.values();
    let totalTasks = 0;
    for (const id of activeIds) {
      totalTasks += this.docs.get(id)?.taskSet.values().length ?? 0;
    }

    return {
      replicaId: this.replicaId,
      totalOps: this.opLog.length,
      documentCount: activeIds.length,
      totalTasks,
      hlc: this.clock.current(),
      versionVector: this.getVersionVector(),
      activeDocRgaStats: activeDocId && this.docs.has(activeDocId)
        ? this.docs.get(activeDocId)!.text.stats()
        : null
    };
  }

  exportDebugSnapshot(): WorkspaceDebugSnapshot {
    const documents: DocumentView[] = [];
    for (const summary of this.listDocuments()) {
      const doc = this.getDocument(summary.id);
      if (doc) documents.push(doc);
    }

    return {
      replicaId: this.replicaId,
      hlc: this.clock.current(),
      versionVector: this.getVersionVector(),
      documents,
      opCount: this.opLog.length
    };
  }

  static compareOpsByHlc(a: CrdtOp, b: CrdtOp): number {
    return compareHlc(a.hlc, b.hlc);
  }
}

/** Author of the starter document. */
export const SEED_REPLICA_ID = 'seed';

/**
 * Deterministic starter document generated with a fixed `seed` replica ID
 * and fixed HLC timestamps so offline clients start with useful content and
 * deduplicate identically when they later sync with each other or the server.
 */
export function createSeedOps(): CrdtOp[] {
  const replicaId = SEED_REPLICA_ID;
  const baseWall = 1735689600000; // Fixed deterministic epoch
  let seq = 0;
  const ops: CrdtOp[] = [];

  const push = (payload: CrdtOpPayload): void => {
    seq += 1;
    ops.push({
      opId: `${replicaId}:${seq}`,
      replicaId,
      seq,
      hlc: { wallTime: baseWall, counter: seq, nodeId: replicaId },
      ...payload
    });
  };

  const docId = 'doc-welcome';
  push({ type: 'doc:add', docId, tag: 'seed-doc-welcome-1' });
  push({ type: 'doc:set-title', docId, title: 'Welcome to Lattice' });
  push({ type: 'doc:set-accent', docId, accent: '#38bdf8' });
  push({ type: 'doc:tag-add', docId, tagName: 'local-first', tag: 'seed-tag-1' });
  push({ type: 'doc:tag-add', docId, tagName: 'crdt', tag: 'seed-tag-2' });
  push({ type: 'doc:tag-add', docId, tagName: 'offline-ready', tag: 'seed-tag-3' });

  const welcomeBody = [
    '# Local-First Real-Time Workspace',
    '',
    'Every edit writes locally first with **zero network latency**, persists to **IndexedDB**, and converges automatically over **WebSockets** using Conflict-Free Replicated Data Types (CRDTs).',
    '',
    '## Try It Live',
    '- Click **Split Demo (2 Peers)** in the top bar to open two independent replicas side by side.',
    '- Switch either peer to **Offline**, edit the same sentence, title, tags, or checklist concurrently.',
    '- Bring both peers back **Online** and watch the RGA, LWW-Register, and OR-Set CRDTs merge with zero conflicts.',
    '- Open the **Inspector** drawer to examine the live HLC clock, Version Vector, Outbox queue, and RGA tombstones.',
    '',
    '> Tip: Edits survive page reloads even while completely disconnected.'
  ].join('\n');

  let prevId: RgaId | null = null;
  let lamport = 0;
  for (const ch of Array.from(welcomeBody)) {
    lamport += 1;
    const id: RgaId = { lamport, replicaId };
    push({
      type: 'doc:text-insert',
      docId,
      id,
      originLeft: prevId,
      value: ch
    });
    prevId = id;
  }

  const seedTasks: Array<{ id: string; title: string; priority: TaskPriority; done: boolean }> = [
    { id: 'task-seed-1', title: 'Open Split Demo (2 Peers) to test live collaboration', priority: 'high', done: false },
    { id: 'task-seed-2', title: 'Toggle Offline mode and make concurrent edits', priority: 'medium', done: false },
    { id: 'task-seed-3', title: 'Reconnect and inspect Version Vector convergence', priority: 'low', done: false }
  ];

  let prevTaskOrder: RgaId | null = null;
  let taskLamport = 0;
  for (const task of seedTasks) {
    taskLamport += 1;
    const orderId: RgaId = { lamport: taskLamport, replicaId };
    push({
      type: 'task:add',
      docId,
      taskId: task.id,
      tag: `seed-ttag-${task.id}`,
      orderId,
      originLeft: prevTaskOrder
    });
    push({ type: 'task:set-title', docId, taskId: task.id, title: task.title });
    push({ type: 'task:set-priority', docId, taskId: task.id, priority: task.priority });
    push({ type: 'task:set-done', docId, taskId: task.id, done: task.done });
    prevTaskOrder = orderId;
  }

  return ops;
}
