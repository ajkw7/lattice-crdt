import type { HlcTimestamp } from '../crdt/hlc.js';
import type { RgaId } from '../crdt/rga-text.js';
import type { OpRun } from './op-runs.js';

export type VersionVector = Record<string, number>;

/** Seqs per replica, as sorted inclusive [from, to] ranges. */
export type SeqRanges = Record<string, Array<[number, number]>>;

export type TaskPriority = 'low' | 'medium' | 'high';

export interface OpEnvelope {
  opId: string;
  replicaId: string;
  seq: number;
  hlc: HlcTimestamp;
}

export type CrdtOpPayload =
  | { type: 'doc:add'; docId: string; tag: string }
  | { type: 'doc:remove'; docId: string; observedTags: string[] }
  | { type: 'doc:set-title'; docId: string; title: string }
  | { type: 'doc:set-accent'; docId: string; accent: string }
  | { type: 'doc:tag-add'; docId: string; tagName: string; tag: string }
  | { type: 'doc:tag-remove'; docId: string; tagName: string; observedTags: string[] }
  | { type: 'doc:text-insert'; docId: string; id: RgaId; originLeft: RgaId | null; value: string }
  | { type: 'doc:text-delete'; docId: string; targetId: RgaId }
  | { type: 'task:add'; docId: string; taskId: string; tag: string; orderId: RgaId; originLeft: RgaId | null }
  | { type: 'task:remove'; docId: string; taskId: string; observedTags: string[] }
  | { type: 'task:set-title'; docId: string; taskId: string; title: string }
  | { type: 'task:set-done'; docId: string; taskId: string; done: boolean }
  | { type: 'task:set-priority'; docId: string; taskId: string; priority: TaskPriority };

export type CrdtOp = OpEnvelope & CrdtOpPayload;

export interface PeerProfile {
  replicaId: string;
  displayName: string;
  color: string;
}

export interface PresenceState extends PeerProfile {
  activeDocId: string | null;
  cursorAnchor: RgaId | null;
  selectionEndAnchor: RgaId | null;
  cursorIndex: number | null;
  isTyping: boolean;
  lastSeen: number;
}

/** Longest JSON text of one op that can be synced, as a string length. Longer ops are refused. */
export const MAX_OP_CHARS = 32 * 1024 * 1024;

export type ClientWsMessage =
  | {
      type: 'sync:hello';
      roomId: string;
      replicaId: string;
      versionVector: VersionVector;
      profile: PeerProfile;
      /** The client understands `packedOps` in the welcome. Older servers ignore this field. */
      acceptsRuns?: boolean;
      /** Seqs of ops the client has although its version vector does not cover them. */
      knownSeqs?: SeqRanges;
    }
  | {
      type: 'sync:ops';
      roomId: string;
      ops: CrdtOp[];
    }
  | {
      /** One piece of a single op whose JSON is too long for one message. Sent in index order. */
      type: 'sync:ops-part';
      roomId: string;
      opId: string;
      index: number;
      total: number;
      data: string;
    }
  | {
      type: 'presence:update';
      roomId: string;
      presence: PresenceState;
    }
  | {
      type: 'ping';
      ts?: number;
    };

export type ServerWsMessage =
  | {
      type: 'sync:welcome';
      roomId: string;
      serverVersionVector: VersionVector;
      /** Empty when the ops are in `packedOps`. */
      missingOps: CrdtOp[];
      /** Only for clients that sent `acceptsRuns`: characters typed or deleted in a row are joined. */
      packedOps?: Array<CrdtOp | OpRun>;
      /**
       * Ops the client does not have and will never get: the server dropped them because newer
       * ops made them ineffective. Clients count them as seen; older ones ignore this field.
       */
      droppedSeqs?: SeqRanges;
      /**
       * Seqs that the server has, or dropped, although its version vector does not cover them.
       * Clients need not send these ops; older ones ignore this field and send them again.
       */
      knownSeqs?: SeqRanges;
      /** Largest op the server stores, as UTF-8 bytes of its JSON. Servers without a limit of their own omit it. */
      maxOpBytes?: number;
      peers: PresenceState[];
    }
  | {
      type: 'sync:ops';
      roomId: string;
      ops: CrdtOp[];
      serverVersionVector: VersionVector;
    }
  | {
      type: 'sync:ack';
      roomId: string;
      opIds: string[];
      /** Ops the server did not store: invalid, or reusing the id of a different op. */
      rejectedOpIds?: string[];
      serverVersionVector: VersionVector;
    }
  | {
      type: 'presence:state';
      roomId: string;
      peers: PresenceState[];
    }
  | {
      type: 'pong';
      ts?: number;
    }
  | {
      type: 'error';
      code: string;
      message: string;
    };
