/**
 * Pure, zero-dependency oracle state machines and validators for the Consul
 * deterministic simulation driver.
 *
 * Follows `docs/driver-oracles.md`:
 * - Ambiguous mutating outcomes stay indeterminate until resolved by a subsequent
 *   consistent read.
 * - Missing/unavailable telemetry returns `inconclusive: true` rather than failing.
 * - Cross-key invariants are evaluated strictly on single atomic snapshots.
 */

export interface ConsulKvEntry {
  Key: string;
  CreateIndex: number;
  ModifyIndex: number;
  LockIndex: number;
  Flags: number;
  Value: string | null;
  Session?: string;
}

export interface RaftServerEntry {
  ID: string;
  Node: string;
  Address: string;
  Leader: boolean;
  Voter: boolean;
  ProtocolVersion?: string;
}

export interface RaftConfiguration {
  Servers: RaftServerEntry[];
  Index?: number;
}

export interface OracleViolation {
  id: string;
  signature?: string;
  detail: Record<string, unknown>;
}

export interface OracleResult {
  ok: boolean;
  inconclusive?: boolean;
  violations: OracleViolation[];
}

export function decodeBase64Utf8(raw: string | null | undefined): string {
  if (!raw) return "";
  return Buffer.from(raw, "base64").toString("utf8");
}

export function isTransientConsulStatus(status: number, body: string): boolean {
  if (status === 429 || status === 500 || status === 502 || status === 503 || status === 504) {
    return true;
  }
  return /No cluster leader|no leader|leader|timeout|timed out|EOF|connection refused|connection reset|rpc|shutting down|raft|node is not the leader|leadership lost|context canceled|context deadline|cannot find session|session.*not found|read-only|i\/o error|no space left/i.test(
    body
  );
}

/* -------------------------------------------------------------------------- */
/* 1. Per-Scope Monotonic X-Consul-Index Tracker                              */
/* -------------------------------------------------------------------------- */

export class ScopedIndexTracker {
  private readonly maxByScope = new Map<string, number>();

  floor(scope: string): number {
    return this.maxByScope.get(scope) ?? 0;
  }

  observe(scope: string, observed: number, minAtStart: number): OracleResult {
    if (!Number.isFinite(observed) || observed <= 0) {
      return { ok: true, violations: [] };
    }
    const violations: OracleViolation[] = [];
    if (observed < minAtStart) {
      violations.push({
        id: "consul_monotonic_index",
        signature: "consul_index_regression",
        detail: { scope, observed, minAtStart },
      });
    }
    const cur = this.maxByScope.get(scope) ?? 0;
    if (observed > cur) {
      this.maxByScope.set(scope, observed);
    }
    return { ok: violations.length === 0, violations };
  }
}

/* -------------------------------------------------------------------------- */
/* 2. Atomic Ledger Conservation Oracle                                       */
/* -------------------------------------------------------------------------- */

export interface LedgerSnapshot {
  byKey: Map<string, { balance: number; modifyIndex: number }>;
  sum: number;
  minBalance: number;
  count: number;
}

export function checkLedgerSnapshot(
  entries: readonly ConsulKvEntry[],
  expectedAccounts: number,
  expectedTotal: number
): { result: OracleResult; snapshot: LedgerSnapshot } {
  const byKey = new Map<string, { balance: number; modifyIndex: number }>();
  const violations: OracleViolation[] = [];
  let sum = 0;
  let minBalance = Infinity;
  let invalidBalance = false;

  for (const e of entries) {
    const raw = decodeBase64Utf8(e.Value);
    const bal = Number(raw);
    if (!Number.isInteger(bal)) {
      invalidBalance = true;
      violations.push({
        id: "consul_ledger_valid_integer",
        signature: "ledger_corrupt_value",
        detail: { key: e.Key, raw },
      });
      continue;
    }
    byKey.set(e.Key, { balance: bal, modifyIndex: e.ModifyIndex });
    sum += bal;
    if (bal < minBalance) minBalance = bal;
  }

  if (!invalidBalance) {
    if (entries.length !== expectedAccounts || sum !== expectedTotal) {
      violations.push({
        id: "consul_ledger_conservation",
        signature: "ledger_conservation_violated",
        detail: {
          count: entries.length,
          expectedAccounts,
          sum,
          expectedTotal,
        },
      });
    }
    if (minBalance < 0) {
      violations.push({
        id: "consul_ledger_non_negative",
        signature: "ledger_negative_balance",
        detail: { minBalance },
      });
    }
  }

  return {
    result: { ok: violations.length === 0, violations },
    snapshot: { byKey, sum, minBalance, count: entries.length },
  };
}

/* -------------------------------------------------------------------------- */
/* 3. KV Lifecycle & Resurrection Oracle (Ambiguity-Safe)                     */
/* -------------------------------------------------------------------------- */

export type KvLifecyclePhase =
  | "absent"
  | "pendingCreate"
  | "present"
  | "pendingUpdate"
  | "pendingDelete"
  | "deleted";

export interface KvLifecycleState {
  phase: KvLifecyclePhase;
  /** Minimum confirmed sequence number when present/pendingUpdate. */
  minSeq: number;
  /** Maximum possibly-committed sequence number (including ambiguous writes). */
  maxSeq: number;
  /** Minimum confirmed ModifyIndex for the current key incarnation. */
  minModifyIndex: number;
  /** Sequences that were confirmed written before a confirmed delete (must never resurrect). */
  deletedMaxSeq: number;
}

export class KvLifecycleOracle {
  private readonly keys = new Map<string, KvLifecycleState>();

  getState(key: string): KvLifecycleState {
    let st = this.keys.get(key);
    if (!st) {
      st = {
        phase: "absent",
        minSeq: 0,
        maxSeq: 0,
        minModifyIndex: 0,
        deletedMaxSeq: 0,
      };
      this.keys.set(key, st);
    }
    return st;
  }

  beginCreate(key: string, seq: number): void {
    const st = this.getState(key);
    st.phase = "pendingCreate";
    if (seq > st.maxSeq) st.maxSeq = seq;
  }

  finishCreate(key: string, seq: number, outcome: "ok" | "cas_failed" | "ambiguous", modifyIndex?: number): void {
    const st = this.getState(key);
    if (outcome === "ok") {
      st.phase = "present";
      st.minSeq = seq;
      if (seq > st.maxSeq) st.maxSeq = seq;
      if (modifyIndex !== undefined && modifyIndex > st.minModifyIndex) {
        st.minModifyIndex = modifyIndex;
      }
    } else if (outcome === "cas_failed") {
      // Create with cas=0 failed because key already exists (or prior ambiguous create succeeded).
      // Leave phase pendingCreate so next consistent read reconciles safely.
      st.phase = "pendingCreate";
    } else {
      st.phase = "pendingCreate";
      if (seq > st.maxSeq) st.maxSeq = seq;
    }
  }

  beginUpdate(key: string, seq: number): void {
    const st = this.getState(key);
    st.phase = "pendingUpdate";
    if (seq > st.maxSeq) st.maxSeq = seq;
  }

  finishUpdate(key: string, seq: number, outcome: "ok" | "cas_failed" | "ambiguous", minModifyIndex?: number): void {
    const st = this.getState(key);
    if (outcome === "ok") {
      st.phase = "present";
      st.minSeq = seq;
      if (seq > st.maxSeq) st.maxSeq = seq;
      if (minModifyIndex !== undefined && minModifyIndex > st.minModifyIndex) {
        st.minModifyIndex = minModifyIndex;
      }
    } else if (outcome === "cas_failed") {
      // CAS rejected; key still exists at >= minSeq.
      if (st.minSeq > 0) {
        st.phase = "present";
      }
    } else {
      st.phase = "pendingUpdate";
      if (seq > st.maxSeq) st.maxSeq = seq;
    }
  }

  beginDelete(key: string): void {
    const st = this.getState(key);
    st.phase = "pendingDelete";
  }

  finishDelete(key: string, outcome: "ok" | "ambiguous"): void {
    const st = this.getState(key);
    if (outcome === "ok") {
      st.phase = "deleted";
      st.deletedMaxSeq = Math.max(st.deletedMaxSeq, st.maxSeq);
      st.minSeq = 0;
      st.minModifyIndex = 0;
    } else {
      st.phase = "pendingDelete";
    }
  }

  /**
   * Reconciles a consistent read (`?consistent`) against the lifecycle model.
   * `observed === null` means HTTP 404 (key absent).
   */
  observeConsistentRead(
    key: string,
    observed: { seq: number; modifyIndex: number } | null
  ): OracleResult {
    const st = this.getState(key);
    const violations: OracleViolation[] = [];

    if (observed === null) {
      if (st.phase === "present" || st.phase === "pendingUpdate") {
        violations.push({
          id: "consul_lifecycle_no_lost_key",
          signature: "lifecycle_key_lost",
          detail: { key, phase: st.phase, minSeq: st.minSeq, maxSeq: st.maxSeq },
        });
      } else if (st.phase === "pendingCreate") {
        // Ambiguous create did not commit.
        st.phase = "absent";
        st.minSeq = 0;
        st.minModifyIndex = 0;
      } else if (st.phase === "pendingDelete") {
        // Ambiguous delete committed.
        st.phase = "deleted";
        st.deletedMaxSeq = Math.max(st.deletedMaxSeq, st.maxSeq);
        st.minSeq = 0;
        st.minModifyIndex = 0;
      }
      return { ok: violations.length === 0, violations };
    }

    // Key is present on server.
    if (st.phase === "absent" || st.phase === "deleted") {
      violations.push({
        id: "consul_lifecycle_no_resurrection",
        signature: "lifecycle_key_resurrected",
        detail: {
          key,
          phase: st.phase,
          observedSeq: observed.seq,
          deletedMaxSeq: st.deletedMaxSeq,
        },
      });
      return { ok: false, violations };
    }

    if (observed.seq < st.minSeq || observed.seq > st.maxSeq) {
      violations.push({
        id: "consul_lifecycle_seq_bounds",
        signature: "lifecycle_seq_out_of_bounds",
        detail: {
          key,
          phase: st.phase,
          observedSeq: observed.seq,
          minSeq: st.minSeq,
          maxSeq: st.maxSeq,
        },
      });
    }
    if (observed.seq <= st.deletedMaxSeq && st.deletedMaxSeq > 0) {
      violations.push({
        id: "consul_lifecycle_no_resurrection",
        signature: "lifecycle_stale_seq_resurrected",
        detail: {
          key,
          observedSeq: observed.seq,
          deletedMaxSeq: st.deletedMaxSeq,
        },
      });
    }
    if (observed.modifyIndex < st.minModifyIndex) {
      violations.push({
        id: "consul_lifecycle_modify_index_monotonic",
        signature: "lifecycle_modify_index_regressed",
        detail: {
          key,
          observedModifyIndex: observed.modifyIndex,
          minModifyIndex: st.minModifyIndex,
        },
      });
    }

    if (violations.length === 0) {
      // Reconcile pendingCreate / pendingUpdate / pendingDelete to confirmed present state.
      st.phase = "present";
      if (observed.seq > st.minSeq) st.minSeq = observed.seq;
      if (observed.modifyIndex > st.minModifyIndex) st.minModifyIndex = observed.modifyIndex;
    }

    return { ok: violations.length === 0, violations };
  }
}

/* -------------------------------------------------------------------------- */
/* 4. Raft Configuration & Multi-Node Leader Consistency Oracle               */
/* -------------------------------------------------------------------------- */

export function checkRaftConfiguration(
  config: RaftConfiguration | null | undefined,
  expectedNodes: readonly string[]
): OracleResult {
  if (!config || !Array.isArray(config.Servers)) {
    return { ok: true, inconclusive: true, violations: [] };
  }
  const violations: OracleViolation[] = [];
  const leaders = config.Servers.filter((s) => s.Leader);
  if (leaders.length > 1) {
    violations.push({
      id: "consul_raft_single_leader_in_config",
      signature: "raft_dual_leader_config",
      detail: { leaders: leaders.map((l) => ({ id: l.ID, node: l.Node, addr: l.Address })) },
    });
  }

  const seenIds = new Set<string>();
  const expectedSet = new Set(expectedNodes);
  for (const s of config.Servers) {
    if (seenIds.has(s.ID)) {
      violations.push({
        id: "consul_raft_unique_server_ids",
        signature: "raft_duplicate_server_id",
        detail: { duplicateId: s.ID, servers: config.Servers.map((x) => x.ID) },
      });
    }
    seenIds.add(s.ID);
    // Consul returns "(unknown)" when a Raft peer's Serf node-name mapping is
    // temporarily absent (e.g. mid-partition or right after a restart).
    if (expectedSet.size > 0 && s.Node && s.Node !== "(unknown)" && !expectedSet.has(s.Node)) {
      violations.push({
        id: "consul_raft_expected_members",
        signature: "raft_unexpected_member",
        detail: { unexpectedNode: s.Node, expectedNodes },
      });
    }
  }

  return { ok: violations.length === 0, violations };
}

/* -------------------------------------------------------------------------- */
/* 5. Raft Snapshot Header Validator                                          */
/* -------------------------------------------------------------------------- */

export function validateGzipSnapshotBytes(bytes: Uint8Array): OracleResult {
  const violations: OracleViolation[] = [];
  // Minimal valid gzip stream is 18 bytes (10-byte header + 8-byte CRC32/ISIZE trailer)
  // and starts with magic 0x1f 0x8b and compression method 0x08 (DEFLATE).
  if (bytes.length < 18 || bytes[0] !== 0x1f || bytes[1] !== 0x8b || bytes[2] !== 0x08) {
    violations.push({
      id: "consul_snapshot_valid_gzip",
      signature: "snapshot_corrupt_gzip_header",
      detail: {
        length: bytes.length,
        headHex: Array.from(bytes.slice(0, 8))
          .map((b) => b.toString(16).padStart(2, "0"))
          .join(""),
      },
    });
  }
  return { ok: violations.length === 0, violations };
}

/* -------------------------------------------------------------------------- */
/* 6. Canonical Local-FSM Snapshot Builder (for Quiescent checkConvergence)   */
/* -------------------------------------------------------------------------- */

export interface CanonicalFsmEntry {
  value: string | null;
  flags: number;
  modifyIndex: number;
}

export function canonicalizeFsmEntries(
  entries: readonly ConsulKvEntry[],
  prefixes: readonly string[]
): Record<string, CanonicalFsmEntry> {
  const out: Record<string, CanonicalFsmEntry> = {};
  const filtered = entries
    .filter((e) => prefixes.some((p) => e.Key.startsWith(p)))
    .sort((a, b) => (a.Key < b.Key ? -1 : a.Key > b.Key ? 1 : 0));
  for (const e of filtered) {
    out[e.Key] = {
      value: e.Value,
      flags: e.Flags,
      modifyIndex: e.ModifyIndex,
    };
  }
  return out;
}

export function canonicalizeCatalogServices(
  services: Readonly<Record<string, readonly string[]>>,
  servicePrefix = "sim-svc-"
): Record<string, string[]> {
  const out: Record<string, string[]> = {};
  for (const name of Object.keys(services).sort()) {
    if (!name.startsWith(servicePrefix)) continue;
    out[name] = [...(services[name] ?? [])].sort();
  }
  return out;
}

/* -------------------------------------------------------------------------- */
/* 7. Concurrent Lock Mutual Exclusion Verdict (Post-Query Confirmation)      */
/* -------------------------------------------------------------------------- */

export interface TrackedLockHolder {
  sessionId: string;
  epoch: number;
  owner: string;
  fencingToken: number;
  /** Set to `true` BEFORE sending `?release` or `/v1/session/destroy`. */
  releasing: boolean;
}

/**
 * Evaluates whether a newly acquired lock overlaps illegally with a previously
 * tracked holder.
 *
 * Follows `docs/driver-oracles.md`:
 * - If `prevSessionAlive` is `null` (telemetry unreachable), postpones (`inconclusive: true`).
 * - If the previous holder had already initiated release or session destruction
 *   (`previous.releasing === true`) before or during the check, the handoff is legal.
 * - If the previous holder's session expired (`prevSessionAlive === false`), the handoff is legal.
 * - Only when `!previous.releasing && prevSessionAlive === true` is dual-holder
 *   mutual exclusion violated.
 */
export function evaluateLockMutualExclusion(
  lockKey: string,
  previous: TrackedLockHolder | null | undefined,
  newHolder: { sessionId: string; epoch: number; owner: string },
  prevSessionAlive: boolean | null
): OracleResult {
  if (!previous || previous.sessionId === newHolder.sessionId || previous.releasing) {
    return { ok: true, violations: [] };
  }
  if (prevSessionAlive === null) {
    return { ok: true, inconclusive: true, violations: [] };
  }
  if (prevSessionAlive) {
    return {
      ok: false,
      violations: [
        {
          id: "consul_lock_mutual_exclusion",
          signature: "dual_active_lock_holders",
          detail: {
            lockKey,
            previousHolder: {
              sessionId: previous.sessionId,
              epoch: previous.epoch,
              owner: previous.owner,
              fencingToken: previous.fencingToken,
            },
            newHolder,
          },
        },
      ],
    };
  }
  return { ok: true, violations: [] };
}
