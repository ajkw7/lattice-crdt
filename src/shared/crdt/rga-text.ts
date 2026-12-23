export interface RgaId {
  lamport: number;
  replicaId: string;
}

export interface RgaNode {
  id: RgaId;
  originLeft: RgaId | null;
  value: string;
  deleted: boolean;
}

export interface RgaInsertPayload {
  id: RgaId;
  originLeft: RgaId | null;
  value: string;
}

export type RgaDiffOp =
  | { kind: 'insert'; id: RgaId; originLeft: RgaId | null; value: string }
  | { kind: 'delete'; targetId: RgaId };

export interface RgaStats {
  totalNodes: number;
  visibleCount: number;
  tombstoneCount: number;
  pendingInserts: number;
  pendingDeletes: number;
}

const ROOT_KEY = 'ROOT';

export function rgaIdKey(id: RgaId): string {
  return `${id.lamport}@${id.replicaId}`;
}

/**
 * Total order over RGA node identifiers.
 */
export function compareRgaId(a: RgaId, b: RgaId): number {
  if (a.lamport !== b.lamport) {
    return a.lamport - b.lamport;
  }
  if (a.replicaId < b.replicaId) return -1;
  if (a.replicaId > b.replicaId) return 1;
  return 0;
}

/**
 * Replicated Growable Array (RGA) sequence CRDT.
 *
 * Represented as a causal tree keyed by `originLeft`. Siblings inserted after
 * the same parent are stored sorted in descending `compareRgaId` order so
 * pre-order DFS yields a canonical, non-interleaving sequence independent of
 * arrival order. Inserts whose parent has not arrived yet and deletes whose
 * target has not arrived yet are buffered and flushed automatically.
 */
export class RgaText {
  private readonly nodes = new Map<string, RgaNode>();
  private readonly children = new Map<string, RgaNode[]>();
  private readonly pendingInserts = new Map<string, RgaInsertPayload[]>();
  private readonly pendingDeletes = new Set<string>();

  private maxLamport = 0;
  private dirty = true;
  private cachedAllNodes: RgaNode[] = [];
  private cachedVisibleNodes: RgaNode[] = [];
  private cachedString = '';

  nextId(replicaId: string): RgaId {
    this.maxLamport += 1;
    return { lamport: this.maxLamport, replicaId };
  }

  applyInsert(id: RgaId, originLeft: RgaId | null, value: string): boolean {
    const key = rgaIdKey(id);
    if (this.nodes.has(key)) {
      return false;
    }

    if (id.lamport > this.maxLamport) {
      this.maxLamport = id.lamport;
    }

    const parentKey = originLeft ? rgaIdKey(originLeft) : ROOT_KEY;
    if (parentKey !== ROOT_KEY && !this.nodes.has(parentKey)) {
      let queue = this.pendingInserts.get(parentKey);
      if (!queue) {
        queue = [];
        this.pendingInserts.set(parentKey, queue);
      }
      if (!queue.some((item) => rgaIdKey(item.id) === key)) {
        queue.push({ id: { ...id }, originLeft: originLeft ? { ...originLeft } : null, value });
      }
      return false;
    }

    this.integrateNode(key, parentKey, {
      id: { ...id },
      originLeft: originLeft ? { ...originLeft } : null,
      value,
      deleted: this.pendingDeletes.delete(key)
    });

    this.flushPendingChildren(key);
    this.dirty = true;
    return true;
  }

  applyDelete(targetId: RgaId): boolean {
    const key = rgaIdKey(targetId);
    if (targetId.lamport > this.maxLamport) {
      this.maxLamport = targetId.lamport;
    }

    const node = this.nodes.get(key);
    if (!node) {
      this.pendingDeletes.add(key);
      return false;
    }
    if (node.deleted) {
      return false;
    }
    node.deleted = true;
    this.dirty = true;
    return true;
  }

  private integrateNode(key: string, parentKey: string, node: RgaNode): void {
    this.nodes.set(key, node);
    let siblings = this.children.get(parentKey);
    if (!siblings) {
      siblings = [];
      this.children.set(parentKey, siblings);
    }

    // Keep siblings sorted descending by RgaId so newer concurrent inserts sit left.
    let insertAt = siblings.length;
    for (let i = 0; i < siblings.length; i++) {
      if (compareRgaId(node.id, siblings[i].id) > 0) {
        insertAt = i;
        break;
      }
    }
    siblings.splice(insertAt, 0, node);
  }

  private flushPendingChildren(parentKey: string): void {
    const stack: string[] = [parentKey];
    while (stack.length > 0) {
      const currentParentKey = stack.pop()!;
      const waiting = this.pendingInserts.get(currentParentKey);
      if (!waiting || waiting.length === 0) continue;

      this.pendingInserts.delete(currentParentKey);
      for (const item of waiting) {
        const key = rgaIdKey(item.id);
        if (this.nodes.has(key)) continue;

        this.integrateNode(key, currentParentKey, {
          id: { ...item.id },
          originLeft: item.originLeft ? { ...item.originLeft } : null,
          value: item.value,
          deleted: this.pendingDeletes.delete(key)
        });
        stack.push(key);
      }
    }
  }

  private rebuildCache(): void {
    if (!this.dirty) return;

    const allNodes: RgaNode[] = [];
    const visibleNodes: RgaNode[] = [];
    const parts: string[] = [];

    // Iterative pre-order DFS to avoid call stack overflows on very large docs.
    const rootChildren = this.children.get(ROOT_KEY);
    if (rootChildren && rootChildren.length > 0) {
      const stack: RgaNode[] = [];
      for (let i = rootChildren.length - 1; i >= 0; i--) {
        stack.push(rootChildren[i]);
      }

      while (stack.length > 0) {
        const node = stack.pop()!;
        allNodes.push(node);
        if (!node.deleted) {
          visibleNodes.push(node);
          parts.push(node.value);
        }

        const kids = this.children.get(rgaIdKey(node.id));
        if (kids && kids.length > 0) {
          for (let i = kids.length - 1; i >= 0; i--) {
            stack.push(kids[i]);
          }
        }
      }
    }

    this.cachedAllNodes = allNodes;
    this.cachedVisibleNodes = visibleNodes;
    this.cachedString = parts.join('');
    this.dirty = false;
  }

  toString(): string {
    this.rebuildCache();
    return this.cachedString;
  }

  getVisibleNodes(): RgaNode[] {
    this.rebuildCache();
    return this.cachedVisibleNodes;
  }

  getAllNodes(): RgaNode[] {
    this.rebuildCache();
    return this.cachedAllNodes;
  }

  stats(): RgaStats {
    this.rebuildCache();
    let pendingInsertCount = 0;
    for (const queue of this.pendingInserts.values()) {
      pendingInsertCount += queue.length;
    }
    return {
      totalNodes: this.cachedAllNodes.length,
      visibleCount: this.cachedVisibleNodes.length,
      tombstoneCount: this.cachedAllNodes.length - this.cachedVisibleNodes.length,
      pendingInserts: pendingInsertCount,
      pendingDeletes: this.pendingDeletes.size
    };
  }

  /**
   * Returns the RgaId of the character that ends at or before `offset` (null at the start).
   *
   * Nodes hold one code point each, while `toString()`, the DOM and all offsets taken or
   * returned here count UTF-16 units. This method and `resolveAnchor` do that conversion.
   */
  anchorAt(offset: number): RgaId | null {
    this.rebuildCache();
    let end = 0;
    let before: RgaNode | null = null;
    for (const node of this.cachedVisibleNodes) {
      end += node.value.length;
      if (end > offset) break;
      before = node;
    }
    return before ? { ...before.id } : null;
  }

  /**
   * Maps an RgaId anchor back to its current cursor offset in `toString()`, in UTF-16 units.
   * If the anchor node itself was deleted, walks backward in full DFS order
   * to find the nearest surviving visible predecessor.
   */
  resolveAnchor(anchor: RgaId | null): number {
    if (!anchor) return 0;
    this.rebuildCache();

    const targetKey = rgaIdKey(anchor);
    let offset = 0;
    for (let i = 0; i < this.cachedAllNodes.length; i++) {
      const node = this.cachedAllNodes[i];
      if (!node.deleted) {
        offset += node.value.length;
      }
      if (rgaIdKey(node.id) === targetKey) {
        return offset;
      }
    }
    return 0;
  }

  /**
   * Computes minimal single-range prefix/suffix diff between current text and `nextText`,
   * applies the resulting delete/insert ops locally, and returns them for replication.
   */
  computeLocalDiffOps(nextText: string, replicaId: string): RgaDiffOp[] {
    this.rebuildCache();
    const prevNodes = this.cachedVisibleNodes;
    const prevLen = prevNodes.length;
    const nextChars = Array.from(nextText);
    const nextLen = nextChars.length;

    let prefix = 0;
    while (prefix < prevLen && prefix < nextLen && prevNodes[prefix].value === nextChars[prefix]) {
      prefix += 1;
    }

    let suffix = 0;
    while (
      suffix < prevLen - prefix &&
      suffix < nextLen - prefix &&
      prevNodes[prevLen - 1 - suffix].value === nextChars[nextLen - 1 - suffix]
    ) {
      suffix += 1;
    }

    const deleteEnd = prevLen - suffix;
    const insertEnd = nextLen - suffix;
    const ops: RgaDiffOp[] = [];

    // Capture originLeft before deletions mutate the visible slice.
    let originLeft: RgaId | null = prefix > 0 ? { ...prevNodes[prefix - 1].id } : null;

    for (let i = prefix; i < deleteEnd; i++) {
      const targetId = { ...prevNodes[i].id };
      this.applyDelete(targetId);
      ops.push({ kind: 'delete', targetId });
    }

    for (let i = prefix; i < insertEnd; i++) {
      const id = this.nextId(replicaId);
      const value = nextChars[i];
      this.applyInsert(id, originLeft, value);
      ops.push({ kind: 'insert', id, originLeft, value });
      originLeft = { ...id };
    }

    return ops;
  }
}
