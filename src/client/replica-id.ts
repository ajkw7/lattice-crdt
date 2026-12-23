/**
 * Creates a replica id. Ops are identified by replica id plus a counter, so two open tabs, or one
 * tab before and after "Reset Local", must never share one. A tab may continue with the id of a
 * closed tab once it has taken it from local storage (see `SyncEngine.load`).
 * Edits stored under earlier ids keep them and are synced from the outbox as they are.
 */
export function createReplicaId(label = 'peer'): string {
  const bytes = crypto.getRandomValues(new Uint8Array(10));
  const unique = Array.from(bytes, (b) => b.toString(16).padStart(2, '0')).join('');
  return `${label.slice(0, 24)}-${unique}`;
}

/** A new id with the same label. */
export function renewReplicaId(replicaId: string): string {
  return createReplicaId(replicaId.replace(/-[0-9a-f]{20}$/, ''));
}
