import * as dns from "node:dns/promises";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import * as zlib from "node:zlib";
import * as sdk from "@jakubsokolowski/savescum";
import type { ElleOp, TxOpEntry } from "@jakubsokolowski/savescum";
import {
  KvLifecycleOracle,
  ScopedIndexTracker,
  canonicalizeCatalogServices,
  canonicalizeFsmEntries,
  checkLedgerSnapshot,
  checkRaftConfiguration,
  decodeBase64Utf8,
  evaluateLockMutualExclusion,
  isTransientConsulStatus,
  validateGzipSnapshotBytes,
  type ConsulKvEntry,
  type OracleResult,
  type RaftConfiguration,
  type TrackedLockHolder,
} from "./oracle.ts";

const CONSUL_SRV_NAME = process.env.CONSUL_SRV_NAME ?? "_consul._tcp.consul.default";
const CONSUL_PORT_SRV_NAME = process.env.CONSUL_PORT_SRV_NAME ?? "_8500._tcp.consul.default";
const FALLBACK_NODES = (
  process.env.CONSUL_FALLBACK_NODES ?? "http://consul1:8500,http://consul2:8500,http://consul3:8500"
)
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean);

const EXPECTED_SERVER_NODES = ["consul1", "consul2", "consul3"] as const;
const NUM_ACCOUNTS = 6;
const INITIAL_BALANCE = 100;
const TOTAL_BALANCE = NUM_ACCOUNTS * INITIAL_BALANCE;
const KV_KEYS = ["kv/alpha", "kv/beta", "kv/gamma", "kv/delta", "kv/epsilon"] as const;
const LIN_KEYS = ["lin/r0", "lin/r1", "lin/r2"] as const;
const ELLE_KEYS = ["elle/0", "elle/1", "elle/2", "elle/3"] as const;
const LIFE_KEYS = ["life/0", "life/1", "life/2", "life/3", "life/4", "life/5"] as const;
const LOCK_KEYS = ["lock/a", "lock/b"] as const;
const EPHEMERAL_LOCK_KEY = "lock_ephemeral/singleton";
const FSM_CONVERGENCE_PREFIXES = ["ledger/", "elle/", "lin/", "life/", "fenced/"] as const;
const WORKER_COUNT = 3;

const FEATURES = [
  "kv_linearizable",
  "elle_txn",
  "ledger_txn",
  "kv_lifecycle",
  "session_locks",
  "catalog_serf",
  "blocking_queries",
  "raft_ops",
  "active_chaos",
  "agent_reload",
  "after_heal_audit",
] as const;

type FeatureName = (typeof FEATURES)[number];

type OpName =
  | "consul_lin_kv"
  | "consul_elle_txn"
  | "consul_txn_transfer"
  | "consul_kv_lifecycle"
  | "consul_session_lock"
  | "consul_catalog_serf"
  | "consul_blocking_query"
  | "consul_raft_ops"
  | "consul_active_chaos"
  | "consul_agent_reload"
  | "consul_after_heal_audit";

interface HttpResult {
  ok: true;
  status: number;
  text: string;
  bytes?: Uint8Array;
  consulIndex: number;
  knownLeader: boolean;
}

interface HttpError {
  ok: false;
  transient: boolean;
  error: string;
}

let endpoints: string[] = [...FALLBACK_NODES];
let nextSeq = 1;
let nextLockEpoch = 1;
let nextLinOpId = 1;
let lastLeader = "";
let leaderSwitches = 0;
let snapshotsVerified = 0;
let elleCommitted = 0;
let totalOpsCompleted = 0;
let lastHealAuditOp = 0;

// Quiesce barrier so afterHealInvariant pauses all workers and drains in-flight ops.
let quiescing = false;
let activeWorkerOps = 0;
const quiesceWaiters: Array<() => void> = [];
const drainWaiters: Array<() => void> = [];

const oracleSdk: sdk.OracleSdkLike = {
  always(id, ok, detail, options) {
    sdk.always(id, ok, detail, options);
    return ok;
  },
};

// Pure oracles & SDK domain checkers.
const indexTracker = new ScopedIndexTracker();
const lifecycleOracle = new KvLifecycleOracle();
const elleHistory = sdk.createElleListAppendHistory();
const lockOracle = new sdk.LockOracle();

// Per-key serialization for lifecycle keys (linearizable, elle, ledger, locks are concurrent!).
const inFlightLife = new Set<string>();
const activeLockByKey = new Map<string, TrackedLockHolder>();
const lastDestroyedSessionByKey = new Map<string, { sessionId: string; fencingToken: number }>();
const maxLockIndexByKey = new Map<string, number>();
let blackholeInFlight = false;
let healAuditInFlight = false;

function b64(s: string): string {
  return Buffer.from(s, "utf8").toString("base64");
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

let nextLogicalTs = 1;

function nextTs(): number {
  return nextLogicalTs++;
}

function pickEndpoint(): string {
  return sdk.drawChoice(endpoints);
}

function endpointForServer(index: number): string {
  return endpoints[index % endpoints.length] ?? FALLBACK_NODES[index % FALLBACK_NODES.length]!;
}

function reportOracleResult(res: OracleResult, passAssertionId?: string): boolean {
  if (res.inconclusive) {
    return true;
  }
  if (res.ok) {
    if (passAssertionId) {
      sdk.always(passAssertionId, true);
    }
    return true;
  }
  for (const v of res.violations) {
    sdk.always(
      v.id,
      false,
      v.detail,
      v.signature ? { signature: v.signature } : undefined
    );
  }
  return false;
}

async function consulFetch(
  endpoint: string,
  reqPath: string,
  init: {
    method?: string;
    body?: string;
    rawBytes?: boolean;
    noKeepAlive?: boolean;
  } = {},
  timeoutMs = 2000
): Promise<HttpResult | HttpError> {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const baseHeaders: Record<string, string> = {};
    if (init.body !== undefined) {
      baseHeaders["content-type"] = "application/json";
    }
    const headers = init.noKeepAlive
      ? sdk.noKeepAliveRetryHeaders(baseHeaders)
      : Object.keys(baseHeaders).length > 0
        ? baseHeaders
        : undefined;
    const res = await fetch(`${endpoint}${reqPath}`, {
      method: init.method ?? "GET",
      headers,
      body: init.body,
      signal: ctrl.signal,
    });
    const idxRaw = res.headers.get("x-consul-index");
    const consulIndex = idxRaw ? Number(idxRaw) : 0;
    const knownLeader = res.headers.get("x-consul-knownleader") === "true";
    if (init.rawBytes) {
      const bytes = new Uint8Array(await res.arrayBuffer());
      return {
        ok: true,
        status: res.status,
        text: res.status === 200 ? "" : Buffer.from(bytes).toString("utf8"),
        bytes,
        consulIndex: Number.isFinite(consulIndex) ? consulIndex : 0,
        knownLeader,
      };
    }
    const text = await res.text();
    return {
      ok: true,
      status: res.status,
      text,
      consulIndex: Number.isFinite(consulIndex) ? consulIndex : 0,
      knownLeader,
    };
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    return { ok: false, transient: true, error: msg };
  } finally {
    clearTimeout(timer);
  }
}

function observeScopedIndex(scope: string, observed: number, minAtStart: number): void {
  const res = indexTracker.observe(scope, observed, minAtStart);
  reportOracleResult(res, "consul_monotonic_index");
}

function safeJsonParse<T>(raw: string): T | null {
  try {
    return JSON.parse(raw) as T;
  } catch {
    return null;
  }
}

async function waitForQuiesceResume(): Promise<void> {
  if (!quiescing) return;
  await new Promise<void>((resolve) => {
    quiesceWaiters.push(resolve);
  });
}

function enterWorkerOp(): void {
  activeWorkerOps += 1;
}

function leaveWorkerOp(): void {
  activeWorkerOps = Math.max(0, activeWorkerOps - 1);
  if (activeWorkerOps === 0 && drainWaiters.length > 0) {
    while (drainWaiters.length > 0) {
      drainWaiters.shift()?.();
    }
  }
}

async function waitForActiveOpsDrain(maxWaitMs = 4000): Promise<boolean> {
  if (activeWorkerOps === 0) return true;
  return await new Promise<boolean>((resolve) => {
    let settled = false;
    const finish = (ok: boolean) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(ok);
    };
    const timer = setTimeout(() => finish(false), maxWaitMs);
    drainWaiters.push(() => finish(true));
  });
}

function releaseQuiesce(): void {
  quiescing = false;
  while (quiesceWaiters.length > 0) {
    quiesceWaiters.shift()?.();
  }
}

/* -------------------------------------------------------------------------- */
/* Startup verification & seeding                                             */
/* -------------------------------------------------------------------------- */

async function verifyDnsSrv(): Promise<void> {
  const [svcSrvs, portSrvs] = await Promise.all([
    dns.resolveSrv(CONSUL_SRV_NAME),
    dns.resolveSrv(CONSUL_PORT_SRV_NAME),
  ]);
  const svcTargets = svcSrvs.map((r) => `http://${r.name.replace(/\.$/, "")}:${r.port}`).sort();
  const portTargets = portSrvs.map((r) => `http://${r.name.replace(/\.$/, "")}:${r.port}`).sort();

  sdk.always("consul_dns_srv_discovered_all_servers", svcTargets.length === 3, {
    query: CONSUL_SRV_NAME,
    targets: svcTargets,
  });
  sdk.always(
    "consul_dns_srv_port_consistent",
    JSON.stringify(svcTargets) === JSON.stringify(portTargets),
    { svcTargets, portTargets }
  );
  if (svcTargets.length > 0) {
    endpoints = svcTargets;
    sdk.reachable("consul_dns_srv_ok");
  }
}

async function verifyRuntimeCapabilities(): Promise<void> {
  const readTrim = (p: string): string => {
    try {
      return fs.readFileSync(p, "utf8").trim();
    } catch {
      return "";
    }
  };
  const memMax = readTrim("/sys/fs/cgroup/memory.max");
  const cpuMax = readTrim("/sys/fs/cgroup/cpu.max");
  const cpuOnline = readTrim("/sys/devices/system/cpu/online");
  const maxMapCount = readTrim("/proc/sys/vm/max_map_count");

  sdk.always("consul_cgroup_v2_memory_limit_visible", /^\d+$/.test(memMax) && Number(memMax) > 0, {
    memMax,
  });
  sdk.always("consul_cgroup_v2_cpu_limit_visible", /^\d+\s+\d+$/.test(cpuMax), { cpuMax });
  sdk.always("consul_sysfs_cpu_visible", cpuOnline.length > 0, { cpuOnline });
  sdk.always("consul_vm_max_map_count_raised", Number(maxMapCount) >= 262144, { maxMapCount });

  const tmpFile = path.join(os.tmpdir(), "consul-inotify-probe.json");
  fs.writeFileSync(tmpFile, '{"v":1}\n');
  const inotifyFired = await new Promise<boolean>((resolve) => {
    let done = false;
    const finish = (ok: boolean) => {
      if (done) return;
      done = true;
      try {
        watcher.close();
      } catch {
        // ignore
      }
      resolve(ok);
    };
    const watcher = fs.watch(tmpFile, () => finish(true));
    watcher.on("error", () => finish(false));
    setTimeout(() => {
      try {
        fs.writeFileSync(tmpFile, '{"v":2}\n');
      } catch {
        finish(false);
      }
    }, 20);
    setTimeout(() => finish(false), 1000);
  });
  sdk.always("consul_inotify_watch_works", inotifyFired, { tmpFile });
}

async function waitForClusterAndInit(): Promise<void> {
  await verifyDnsSrv();
  await verifyRuntimeCapabilities();

  for (let attempt = 0; attempt < 200; attempt++) {
    let readyCount = 0;
    let leaderAddr = "";
    for (const ep of endpoints) {
      const [leaderRes, peersRes, membersRes] = await Promise.all([
        consulFetch(ep, "/v1/status/leader", {}, 1000),
        consulFetch(ep, "/v1/status/peers", {}, 1000),
        consulFetch(ep, "/v1/agent/members", {}, 1000),
      ]);
      if (
        leaderRes.ok &&
        leaderRes.status === 200 &&
        peersRes.ok &&
        peersRes.status === 200 &&
        membersRes.ok &&
        membersRes.status === 200
      ) {
        const leader = safeJsonParse<string>(leaderRes.text);
        const peers = safeJsonParse<string[]>(peersRes.text);
        const members = safeJsonParse<Array<{ Status: number }>>(membersRes.text);
        if (leader && peers && members) {
          const alive = members.filter((m) => m.Status === 1).length;
          if (leader.includes(":") && peers.length === 3 && alive === 3) {
            readyCount += 1;
            leaderAddr = leader;
          }
        }
      }
    }
    if (readyCount === 3) {
      lastLeader = leaderAddr;
      sdk.always("consul_3node_raft_and_serf_formed", true, { leader: leaderAddr });
      sdk.reachable("consul_cluster_ready");
      break;
    }
    await sleep(250);
  }
  if (!lastLeader) {
    throw new Error("Consul 3-node Raft + Serf cluster did not converge");
  }

  // Seed ledger accounts, Elle list-append keys, and baseline KV keys atomically.
  // NOTE: `lin/*` register keys are intentionally NOT seeded so the linearizability
  // checker starts from exact `None` (absent) initial state.
  const ops: Array<{ KV: { Verb: string; Key: string; Value: string } }> = [];
  for (let i = 0; i < NUM_ACCOUNTS; i++) {
    ops.push({
      KV: {
        Verb: "set",
        Key: `ledger/acct-${i}`,
        Value: b64(String(INITIAL_BALANCE)),
      },
    });
  }
  for (const k of ELLE_KEYS) {
    ops.push({
      KV: {
        Verb: "set",
        Key: k,
        Value: b64("[]"),
      },
    });
  }
  for (const k of KV_KEYS) {
    ops.push({
      KV: {
        Verb: "set",
        Key: k,
        Value: b64(JSON.stringify({ seq: 0, tag: "init" })),
      },
    });
  }

  const initRes = await consulFetch(
    endpoints[0]!,
    "/v1/txn",
    { method: "PUT", body: JSON.stringify(ops), noKeepAlive: true },
    4000
  );
  if (!initRes.ok || initRes.status !== 200) {
    throw new Error(
      `Consul initial txn failed: ${initRes.ok ? `${initRes.status} ${initRes.text}` : initRes.error}`
    );
  }
  sdk.reachable("consul_initial_state_seeded");
}

/* -------------------------------------------------------------------------- */
/* 1. Linearizable KV Register (`kvInvoke` / `kvComplete`)                    */
/* -------------------------------------------------------------------------- */

async function opLinearizableKv(workerId: number): Promise<void> {
  const ep = pickEndpoint();
  const key = sdk.drawChoice(LIN_KEYS);
  const client = `w${workerId}`;
  const opId = `lin-${nextLinOpId++}`;
  const kind = sdk.drawWeighted<"get" | "put" | "delete">([
    [45, "get"],
    [40, "put"],
    [15, "delete"],
  ]);

  sdk.op("consul_lin_kv", { ep, key, kind });

  if (kind === "get") {
    sdk.kvInvoke(client, opId, "get", key);
    const res = await consulFetch(ep, `/v1/kv/${key}?consistent`, { noKeepAlive: true });
    if (!res.ok) {
      sdk.kvComplete(client, opId, "info");
      return;
    }
    if (res.status === 404) {
      sdk.kvComplete(client, opId, "ok", { found: false });
      sdk.reachable("consul_lin_get_absent");
      return;
    }
    if (res.status === 200) {
      const arr = safeJsonParse<ConsulKvEntry[]>(res.text);
      const entry = arr?.[0];
      if (!entry) {
        sdk.kvComplete(client, opId, "info");
        return;
      }
      const val = decodeBase64Utf8(entry.Value);
      sdk.kvComplete(client, opId, "ok", { found: true, value: val });
      sdk.reachable("consul_lin_get_hit");
      return;
    }
    sdk.kvComplete(client, opId, "info");
    sdk.always("consul_lin_get_no_unexpected_status", isTransientConsulStatus(res.status, res.text), {
      ep,
      key,
      status: res.status,
      body: res.text.slice(0, 200),
    });
    return;
  }

  if (kind === "put") {
    const val = `v${nextSeq++}`;
    sdk.kvInvoke(client, opId, "put", key, val);
    const res = await consulFetch(ep, `/v1/kv/${key}`, {
      method: "PUT",
      body: val,
      noKeepAlive: true,
    });
    if (!res.ok) {
      sdk.kvComplete(client, opId, "info");
      return;
    }
    if (res.status === 200) {
      const ok = res.text.trim() === "true";
      sdk.kvComplete(client, opId, ok ? "ok" : "fail");
      if (ok) {
        sdk.reachable("consul_lin_put_ok");
        sdk.sometimes("consul_lin_put_committed", true);
      }
      return;
    }
    sdk.kvComplete(client, opId, "info");
    sdk.always("consul_lin_put_no_unexpected_status", isTransientConsulStatus(res.status, res.text), {
      ep,
      key,
      status: res.status,
      body: res.text.slice(0, 200),
    });
    return;
  }

  // delete
  sdk.kvInvoke(client, opId, "delete", key);
  const res = await consulFetch(ep, `/v1/kv/${key}`, {
    method: "DELETE",
    noKeepAlive: true,
  });
  if (!res.ok) {
    sdk.kvComplete(client, opId, "info");
    return;
  }
  if (res.status === 200) {
    const ok = res.text.trim() === "true";
    // Consul DELETE returns `true` whether the key existed or not, so omit `existed`.
    sdk.kvComplete(client, opId, ok ? "ok" : "fail");
    if (ok) {
      sdk.reachable("consul_lin_delete_ok");
      sdk.sometimes("consul_lin_delete_committed", true);
    }
    return;
  }
  sdk.kvComplete(client, opId, "info");
  sdk.always("consul_lin_del_no_unexpected_status", isTransientConsulStatus(res.status, res.text), {
    ep,
    key,
    status: res.status,
    body: res.text.slice(0, 200),
  });
}

/* -------------------------------------------------------------------------- */
/* 2. Elle `list-append` Transactional Isolation on `/v1/txn`                 */
/* -------------------------------------------------------------------------- */

interface ConsulTxnResponse {
  Results?: Array<{ KV?: ConsulKvEntry }> | null;
  Errors?: Array<{ OpIndex: number; What: string }> | null;
}

async function opElleTxn(workerId: number): Promise<void> {
  const ep = pickEndpoint();
  sdk.op("consul_elle_txn", { ep, workerId });

  // Pre-read current ModifyIndex + lists for candidate CAS append keys.
  const preRes = await consulFetch(ep, "/v1/kv/elle/?recurse&consistent", { noKeepAlive: true });
  if (!preRes.ok || preRes.status !== 200) {
    if (preRes.ok) {
      sdk.always(
        "consul_elle_preread_no_unexpected_status",
        isTransientConsulStatus(preRes.status, preRes.text),
        { ep, status: preRes.status, body: preRes.text.slice(0, 200) }
      );
    }
    return;
  }

  const preEntries = safeJsonParse<ConsulKvEntry[]>(preRes.text);
  if (!preEntries || preEntries.length === 0) return;

  const byKey = new Map<string, { list: number[]; modifyIndex: number }>();
  for (const e of preEntries) {
    const parsed = safeJsonParse<number[]>(decodeBase64Utf8(e.Value));
    if (!Array.isArray(parsed)) {
      sdk.always("consul_elle_valid_list_json", false, {
        key: e.Key,
        raw: decodeBase64Utf8(e.Value).slice(0, 120),
      });
      return;
    }
    byKey.set(e.Key, { list: parsed, modifyIndex: e.ModifyIndex });
  }

  // Pick 2 or 3 distinct keys: mix of atomic `get` reads and atomic `cas` appends
  // executed inside ONE single `/v1/txn` Raft entry.
  const pool = [...ELLE_KEYS];
  const chosen: string[] = [];
  const count = sdk.drawInt(2, Math.min(3, pool.length));
  for (let i = 0; i < count; i++) {
    const idx = sdk.drawInt(0, pool.length - 1);
    chosen.push(pool.splice(idx, 1)[0]!);
  }

  const readCount = sdk.drawInt(1, chosen.length - 1);
  const readKeys = chosen.slice(0, readCount);
  const appendKeys = chosen.slice(readCount);

  const txnBody: Array<{ KV: { Verb: string; Key: string; Value?: string; Index?: number } }> = [];
  const appendSpecs: Array<{ key: string; val: number }> = [];

  for (const rk of readKeys) {
    txnBody.push({ KV: { Verb: "get", Key: rk } });
  }
  for (const ak of appendKeys) {
    const info = byKey.get(ak);
    if (!info) return;
    // Keep lists bounded so single-key JSON stays compact across long runs.
    if (info.list.length >= 64) {
      txnBody.push({ KV: { Verb: "get", Key: ak } });
      continue;
    }
    const val = elleHistory.nextValue(ak);
    appendSpecs.push({ key: ak, val });
    txnBody.push({
      KV: {
        Verb: "cas",
        Key: ak,
        Value: b64(JSON.stringify([...info.list, val])),
        Index: info.modifyIndex,
      },
    });
  }

  if (appendSpecs.length === 0 && readKeys.length === 0) return;

  const txnId = elleHistory.nextTxnId();
  const invokeTs = nextTs();
  const txnRes = await consulFetch(ep, "/v1/txn", {
    method: "PUT",
    body: JSON.stringify(txnBody),
    noKeepAlive: true,
  });
  const completeTs = nextTs();

  const appendOnlyElleOps: ElleOp[] = appendSpecs.map((a) => ({
    type: "append",
    key: a.key,
    value: a.val,
  }));
  const appendOnlyTxEntries: TxOpEntry[] = appendSpecs.map((a) => ["append", a.key, a.val]);

  if (!txnRes.ok) {
    if (appendOnlyElleOps.length > 0) {
      elleHistory.recordIndeterminate(appendOnlyElleOps, {
        id: txnId,
        client: `w${workerId}`,
        node: ep,
      });
      sdk.txRecord(`t${txnId}`, "info", appendOnlyTxEntries, { invoke: invokeTs });
    }
    return;
  }

  if (txnRes.status === 200) {
    const body = safeJsonParse<ConsulTxnResponse>(txnRes.text);
    const results = body?.Results ?? [];
    const ops: ElleOp[] = [];
    const txEntries: TxOpEntry[] = [];

    for (let i = 0; i < txnBody.length; i++) {
      const spec = txnBody[i]!.KV;
      if (spec.Verb === "get") {
        const kvRes = results[i]?.KV;
        const observed = kvRes ? safeJsonParse<number[]>(decodeBase64Utf8(kvRes.Value)) : null;
        ops.push({ type: "r", key: spec.Key, value: Array.isArray(observed) ? observed : null });
        txEntries.push(["r", spec.Key, Array.isArray(observed) ? observed : []]);
      }
    }
    for (const a of appendSpecs) {
      ops.push({ type: "append", key: a.key, value: a.val });
      txEntries.push(["append", a.key, a.val]);
    }

    elleHistory.recordOk(ops, { id: txnId, client: `w${workerId}`, node: ep });
    sdk.txRecord(`t${txnId}`, "ok", txEntries, { invoke: invokeTs, complete: completeTs });
    elleCommitted += 1;
    sdk.reachable("consul_elle_txn_ok");
    sdk.sometimes("consul_elle_txn_committed", true);
    sdk.maximize("consul_elle_committed", elleCommitted);

    // Run fast in-process cycle check periodically during execution as well as on heal.
    if (elleCommitted % 8 === 0) {
      elleHistory.assertWithSdk(sdk, undefined, {
        isolation: "serializable",
        prefix: "consul_elle",
      });
    }
    return;
  }

  if (txnRes.status === 409) {
    if (appendOnlyElleOps.length > 0) {
      elleHistory.recordAborted(appendOnlyElleOps, {
        id: txnId,
        client: `w${workerId}`,
        node: ep,
      });
      sdk.txRecord(`t${txnId}`, "fail", appendOnlyTxEntries, {
        invoke: invokeTs,
        complete: completeTs,
      });
    }
    sdk.sometimes("consul_elle_txn_conflict", true);
    return;
  }

  if (appendOnlyElleOps.length > 0) {
    elleHistory.recordIndeterminate(appendOnlyElleOps, {
      id: txnId,
      client: `w${workerId}`,
      node: ep,
    });
    sdk.txRecord(`t${txnId}`, "info", appendOnlyTxEntries, { invoke: invokeTs });
  }
  sdk.always("consul_elle_txn_no_unexpected_status", isTransientConsulStatus(txnRes.status, txnRes.text), {
    ep,
    status: txnRes.status,
    body: txnRes.text.slice(0, 200),
  });
}

/* -------------------------------------------------------------------------- */
/* 3. Atomic Bank Ledger Transfer via `/v1/txn` CAS                           */
/* -------------------------------------------------------------------------- */

async function opTxnTransfer(): Promise<void> {
  const ep = pickEndpoint();
  const scope = "ledger";
  const minIdx = indexTracker.floor(scope);
  sdk.op("consul_txn_transfer", { ep });

  const readRes = await consulFetch(ep, "/v1/kv/ledger/?recurse&consistent", { noKeepAlive: true });
  if (!readRes.ok) return;
  if (readRes.status !== 200) {
    sdk.always(
      "consul_ledger_read_no_unexpected_status",
      isTransientConsulStatus(readRes.status, readRes.text),
      { ep, status: readRes.status, body: readRes.text.slice(0, 200) }
    );
    return;
  }

  observeScopedIndex(scope, readRes.consulIndex, minIdx);
  const entries = safeJsonParse<ConsulKvEntry[]>(readRes.text);
  if (!entries) return;

  const { result, snapshot } = checkLedgerSnapshot(entries, NUM_ACCOUNTS, TOTAL_BALANCE);
  reportOracleResult(result, "consul_ledger_conservation");
  if (!result.ok) return;

  const fromIdx = sdk.drawInt(0, NUM_ACCOUNTS - 1);
  let toIdx = sdk.drawInt(0, NUM_ACCOUNTS - 1);
  if (toIdx === fromIdx) toIdx = (fromIdx + 1) % NUM_ACCOUNTS;
  const fromKey = `ledger/acct-${fromIdx}`;
  const toKey = `ledger/acct-${toIdx}`;
  const fromInfo = snapshot.byKey.get(fromKey);
  const toInfo = snapshot.byKey.get(toKey);
  if (!fromInfo || !toInfo || fromInfo.balance <= 0) return;

  const amount = sdk.drawInt(1, Math.min(25, fromInfo.balance));
  const txnBody = [
    {
      KV: {
        Verb: "cas",
        Key: fromKey,
        Value: b64(String(fromInfo.balance - amount)),
        Index: fromInfo.modifyIndex,
      },
    },
    {
      KV: {
        Verb: "cas",
        Key: toKey,
        Value: b64(String(toInfo.balance + amount)),
        Index: toInfo.modifyIndex,
      },
    },
  ];

  const writeRes = await consulFetch(ep, "/v1/txn", {
    method: "PUT",
    body: JSON.stringify(txnBody),
    noKeepAlive: true,
  });
  if (!writeRes.ok) return;

  if (writeRes.status === 200) {
    sdk.reachable("consul_txn_transfer_ok");
    sdk.sometimes("consul_txn_transfer_committed", true);
  } else if (writeRes.status === 409) {
    sdk.sometimes("consul_txn_cas_conflict", true);
  } else {
    sdk.always(
      "consul_txn_write_no_unexpected_status",
      isTransientConsulStatus(writeRes.status, writeRes.text),
      { ep, status: writeRes.status, body: writeRes.text.slice(0, 200) }
    );
  }
}

/* -------------------------------------------------------------------------- */
/* 4. KV Lifecycle & Resurrection Oracle (Create / Update / Delete / Flags)   */
/* -------------------------------------------------------------------------- */

async function opKvLifecycle(): Promise<void> {
  const key = sdk.drawChoice(LIFE_KEYS);
  if (inFlightLife.has(key)) return;
  inFlightLife.add(key);
  try {
    const ep = pickEndpoint();
    const minIdx = indexTracker.floor(key);
    sdk.op("consul_kv_lifecycle", { ep, key });

    // First reconcile current state via consistent read.
    const getRes = await consulFetch(ep, `/v1/kv/${key}?consistent`, { noKeepAlive: true });
    if (!getRes.ok) return;

    let currentEntry: ConsulKvEntry | null = null;
    if (getRes.status === 404) {
      reportOracleResult(
        lifecycleOracle.observeConsistentRead(key, null),
        "consul_lifecycle_consistent"
      );
    } else if (getRes.status === 200) {
      observeScopedIndex(key, getRes.consulIndex, minIdx);
      const arr = safeJsonParse<ConsulKvEntry[]>(getRes.text);
      currentEntry = arr?.[0] ?? null;
      if (currentEntry) {
        const parsed = safeJsonParse<{ seq: number }>(decodeBase64Utf8(currentEntry.Value));
        if (parsed && typeof parsed.seq === "number") {
          reportOracleResult(
            lifecycleOracle.observeConsistentRead(key, {
              seq: parsed.seq,
              modifyIndex: currentEntry.ModifyIndex,
            }),
            "consul_lifecycle_consistent"
          );
        }
      }
    } else {
      sdk.always(
        "consul_lifecycle_read_no_unexpected_status",
        isTransientConsulStatus(getRes.status, getRes.text),
        { ep, key, status: getRes.status, body: getRes.text.slice(0, 200) }
      );
      return;
    }

    // Decide next lifecycle transition based on observed state.
    if (!currentEntry) {
      const seq = nextSeq++;
      const flags = sdk.drawInt(1, 1000);
      lifecycleOracle.beginCreate(key, seq);
      const putRes = await consulFetch(ep, `/v1/kv/${key}?cas=0&flags=${flags}`, {
        method: "PUT",
        body: JSON.stringify({ seq, tag: `c-${seq}` }),
        noKeepAlive: true,
      });
      if (!putRes.ok) {
        lifecycleOracle.finishCreate(key, seq, "ambiguous");
        return;
      }
      if (putRes.status === 200) {
        const ok = putRes.text.trim() === "true";
        lifecycleOracle.finishCreate(key, seq, ok ? "ok" : "cas_failed");
        if (ok) {
          sdk.reachable("consul_lifecycle_create_ok");
          sdk.sometimes("consul_lifecycle_created", true);
        }
      } else {
        lifecycleOracle.finishCreate(key, seq, "ambiguous");
        sdk.always(
          "consul_lifecycle_create_no_unexpected_status",
          isTransientConsulStatus(putRes.status, putRes.text),
          { ep, key, status: putRes.status, body: putRes.text.slice(0, 200) }
        );
      }
      return;
    }

    // Key exists: either CAS-update or delete.
    const shouldDelete = sdk.drawBool(0.35);
    if (shouldDelete) {
      lifecycleOracle.beginDelete(key);
      const delRes = await consulFetch(ep, `/v1/kv/${key}?cas=${currentEntry.ModifyIndex}`, {
        method: "DELETE",
        noKeepAlive: true,
      });
      if (!delRes.ok) {
        lifecycleOracle.finishDelete(key, "ambiguous");
        return;
      }
      if (delRes.status === 200) {
        const ok = delRes.text.trim() === "true";
        lifecycleOracle.finishDelete(key, ok ? "ok" : "ambiguous");
        if (ok) {
          sdk.reachable("consul_lifecycle_delete_ok");
          sdk.sometimes("consul_lifecycle_deleted", true);
        }
      } else {
        lifecycleOracle.finishDelete(key, "ambiguous");
        sdk.always(
          "consul_lifecycle_delete_no_unexpected_status",
          isTransientConsulStatus(delRes.status, delRes.text),
          { ep, key, status: delRes.status, body: delRes.text.slice(0, 200) }
        );
      }
      return;
    }

    const seq = nextSeq++;
    const flags = sdk.drawInt(1, 1000);
    lifecycleOracle.beginUpdate(key, seq);
    const updRes = await consulFetch(
      ep,
      `/v1/kv/${key}?cas=${currentEntry.ModifyIndex}&flags=${flags}`,
      {
        method: "PUT",
        body: JSON.stringify({ seq, tag: `u-${seq}` }),
        noKeepAlive: true,
      }
    );
    if (!updRes.ok) {
      lifecycleOracle.finishUpdate(key, seq, "ambiguous");
      return;
    }
    if (updRes.status === 200) {
      const ok = updRes.text.trim() === "true";
      lifecycleOracle.finishUpdate(
        key,
        seq,
        ok ? "ok" : "cas_failed",
        ok ? currentEntry.ModifyIndex + 1 : undefined
      );
      if (ok) {
        sdk.reachable("consul_lifecycle_update_ok");
        sdk.sometimes("consul_lifecycle_updated", true);
        sdk.explore("consul_kv_writes", String(Math.min(seq, 30)));
      }
    } else {
      lifecycleOracle.finishUpdate(key, seq, "ambiguous");
      sdk.always(
        "consul_lifecycle_update_no_unexpected_status",
        isTransientConsulStatus(updRes.status, updRes.text),
        { ep, key, status: updRes.status, body: updRes.text.slice(0, 200) }
      );
    }
  } finally {
    inFlightLife.delete(key);
  }
}

/* -------------------------------------------------------------------------- */
/* 5. Concurrent Distributed Locks + Fencing (`LockOracle` + `check-session`) */
/* -------------------------------------------------------------------------- */

async function opSessionLock(workerId: number): Promise<void> {
  const ep = pickEndpoint();
  const ephemeral = sdk.drawBool(0.2);
  const lockKey = ephemeral ? EPHEMERAL_LOCK_KEY : sdk.drawChoice(LOCK_KEYS);
  const fencedKey = lockKey.replace(/^lock\//, "fenced/");
  sdk.op("consul_session_lock", { workerId, ep, lockKey, ephemeral });

  const ttl = sdk.drawChoice(["15s", "30s", "60s"]);
  const lockDelay = sdk.drawChoice(["0s", "500ms"]);
  const sessRes = await consulFetch(ep, "/v1/session/create", {
    method: "PUT",
    body: JSON.stringify({
      Name: `w${workerId}-${nextLockEpoch}`,
      TTL: ttl,
      LockDelay: lockDelay,
      Behavior: ephemeral ? "delete" : "release",
    }),
    noKeepAlive: true,
  });
  if (!sessRes.ok) return;
  if (sessRes.status !== 200) {
    sdk.always(
      "consul_session_create_no_unexpected_status",
      isTransientConsulStatus(sessRes.status, sessRes.text),
      { ep, status: sessRes.status, body: sessRes.text.slice(0, 200) }
    );
    return;
  }

  const sessObj = safeJsonParse<{ ID: string }>(sessRes.text);
  if (!sessObj?.ID) return;
  const sessionId = sessObj.ID;
  const epoch = nextLockEpoch++;
  const owner = `w${workerId}-e${epoch}`;

  try {
    const acqStart = nextTs();
    const acqRes = await consulFetch(ep, `/v1/kv/${lockKey}?acquire=${sessionId}`, {
      method: "PUT",
      body: JSON.stringify({ owner, epoch }),
      noKeepAlive: true,
    });
    const acqEnd = nextTs();

    if (!acqRes.ok) return;
    if (acqRes.status !== 200) {
      sdk.always(
        "consul_lock_acquire_no_unexpected_status",
        isTransientConsulStatus(acqRes.status, acqRes.text),
        { ep, lockKey, status: acqRes.status, body: acqRes.text.slice(0, 200) }
      );
      return;
    }

    const acquired = acqRes.text.trim() === "true";
    if (!acquired) {
      sdk.sometimes("consul_lock_contention_rejected", true);
      sdk.reachable("consul_lock_contended");
      return;
    }

    sdk.reachable("consul_lock_acquired_ok");
    sdk.sometimes("consul_lock_acquired", true);

    // Register our active hold synchronously BEFORE awaiting anything else,
    // and capture any prior non-releasing holder for post-query confirmation.
    const prevHolder = activeLockByKey.get(lockKey);
    const myHold: TrackedLockHolder = {
      sessionId,
      epoch,
      owner,
      fencingToken: 0,
      releasing: false,
    };
    activeLockByKey.set(lockKey, myHold);

    if (prevHolder && prevHolder.sessionId !== sessionId && !prevHolder.releasing) {
      const prevInfo = await consulFetch(
        ep,
        `/v1/session/info/${prevHolder.sessionId}?consistent`,
        { noKeepAlive: true }
      );
      let prevAlive: boolean | null = null;
      if (prevInfo.ok && prevInfo.status === 200) {
        const parsedInfo = safeJsonParse<unknown[]>(prevInfo.text);
        if (parsedInfo !== null) {
          prevAlive = parsedInfo.length > 0;
        }
      }
      reportOracleResult(
        evaluateLockMutualExclusion(lockKey, prevHolder, { sessionId, epoch, owner }, prevAlive),
        "consul_lock_mutual_exclusion"
      );
    }

    // Read back lock via consistent read on another node to observe ModifyIndex & LockIndex.
    const verifyEp = pickEndpoint();
    const minLockIdx = indexTracker.floor(lockKey);
    const readLock = await consulFetch(verifyEp, `/v1/kv/${lockKey}?consistent`, {
      noKeepAlive: true,
    });
    let fencingToken = 0;
    if (readLock.ok && readLock.status === 200) {
      observeScopedIndex(lockKey, readLock.consulIndex, minLockIdx);
      const entries = safeJsonParse<ConsulKvEntry[]>(readLock.text);
      const entry = entries?.[0];
      if (entry && entry.Session === sessionId) {
        fencingToken = entry.ModifyIndex;
        myHold.fencingToken = fencingToken;
        if (!ephemeral) {
          const prevMax = maxLockIndexByKey.get(lockKey) ?? 0;
          sdk.always("consul_lock_monotonic_index", entry.LockIndex >= prevMax, {
            lockKey,
            observed: entry.LockIndex,
            prevMax,
          });
          if (entry.LockIndex > prevMax) {
            maxLockIndexByKey.set(lockKey, entry.LockIndex);
          }
        }
      }
    }

    // Optional session renew under active faults.
    if (sdk.drawBool(0.5)) {
      const renewRes = await consulFetch(verifyEp, `/v1/session/renew/${sessionId}`, {
        method: "PUT",
        noKeepAlive: true,
      });
      if (renewRes.ok && renewRes.status === 200) {
        sdk.sometimes("consul_session_renewed", true);
      }
    }

    // Fenced write via `/v1/txn` `check-session` (for persistent release-behavior locks).
    if (!ephemeral && fencingToken > 0) {
      const writeStart = nextTs();
      const fenceTxn = [
        { KV: { Verb: "check-session", Key: lockKey, Session: sessionId } },
        {
          KV: {
            Verb: "set",
            Key: fencedKey,
            Value: b64(JSON.stringify({ owner, epoch, token: fencingToken })),
          },
        },
      ];
      const fwRes = await consulFetch(verifyEp, "/v1/txn", {
        method: "PUT",
        body: JSON.stringify(fenceTxn),
        noKeepAlive: true,
      });
      const writeEnd = nextTs();
      if (fwRes.ok && (fwRes.status === 200 || fwRes.status === 409)) {
        const accepted = fwRes.status === 200;
        lockOracle.recordFencedWrite({
          resource: lockKey,
          holder: sessionId,
          fencingToken,
          accepted,
          invokeMs: writeStart,
          completeMs: writeEnd,
        });
        if (accepted) {
          sdk.reachable("consul_fenced_write_ok");
          sdk.sometimes("consul_fenced_write_committed", true);
        }
      }

      // Negative fencing probe: attempt a write with a previously destroyed session.
      // Consul MUST reject it with 409, never 200!
      const stale = lastDestroyedSessionByKey.get(lockKey);
      if (stale && stale.sessionId !== sessionId && sdk.drawBool(0.6)) {
        const staleStart = nextTs();
        const staleTxn = [
          { KV: { Verb: "check-session", Key: lockKey, Session: stale.sessionId } },
          {
            KV: {
              Verb: "set",
              Key: fencedKey,
              Value: b64(JSON.stringify({ owner: "stale", token: stale.fencingToken })),
            },
          },
        ];
        const staleRes = await consulFetch(verifyEp, "/v1/txn", {
          method: "PUT",
          body: JSON.stringify(staleTxn),
          noKeepAlive: true,
        });
        const staleEnd = nextTs();
        if (staleRes.ok && (staleRes.status === 200 || staleRes.status === 409)) {
          const staleAccepted = staleRes.status === 200;
          sdk.always("consul_stale_session_fence_rejected", !staleAccepted, {
            lockKey,
            staleSession: stale.sessionId,
            activeSession: sessionId,
            fencingToken,
            staleToken: stale.fencingToken,
          });
          lockOracle.recordFencedWrite({
            resource: lockKey,
            holder: stale.sessionId,
            fencingToken: stale.fencingToken,
            accepted: staleAccepted,
            invokeMs: staleStart,
            completeMs: staleEnd,
          });
          if (!staleAccepted) {
            sdk.reachable("consul_stale_fence_rejected_ok");
          }
        }
      }
    }

    // Hold briefly so sibling workers can genuinely contend on the same lock key.
    await sleep(sdk.drawInt(10, 45));

    // Mark releasing BEFORE sending `?release` or `/session/destroy` so a concurrent
    // sibling acquiring the newly freed lock does not false-positive mutual exclusion.
    myHold.releasing = true;
    if (activeLockByKey.get(lockKey)?.sessionId === sessionId) {
      activeLockByKey.delete(lockKey);
    }

    // Release or destroy session.
    const releaseViaKv = !ephemeral && sdk.drawBool(0.4);
    if (releaseViaKv) {
      await consulFetch(ep, `/v1/kv/${lockKey}?release=${sessionId}`, {
        method: "PUT",
        body: JSON.stringify({ owner, epoch, released: true }),
        noKeepAlive: true,
      });
    }
    const destroyRes = await consulFetch(ep, `/v1/session/destroy/${sessionId}`, {
      method: "PUT",
      noKeepAlive: true,
    });
    const relEnd = nextTs();

    if (!ephemeral && fencingToken > 0) {
      lockOracle.recordHold({
        resource: lockKey,
        holder: sessionId,
        acquireStartMs: acqStart,
        acquireEndMs: acqEnd,
        releaseMs: relEnd,
        fencingToken,
      });
    }
    if (destroyRes.ok && destroyRes.status === 200) {
      if (!ephemeral && fencingToken > 0) {
        lastDestroyedSessionByKey.set(lockKey, { sessionId, fencingToken });
      }
      if (ephemeral) {
        sdk.reachable("consul_ephemeral_lock_destroyed");
      }
    }
  } finally {
    const cur = activeLockByKey.get(lockKey);
    if (cur && cur.sessionId === sessionId) {
      cur.releasing = true;
      activeLockByKey.delete(lockKey);
    }
    // Best-effort cleanup so sessions do not leak on transient abort paths.
    await consulFetch(ep, `/v1/session/destroy/${sessionId}`, {
      method: "PUT",
      noKeepAlive: true,
    });
  }
}

/* -------------------------------------------------------------------------- */
/* 6. Serf Gossip + Agent Service & TTL Health Check Anti-Entropy             */
/* -------------------------------------------------------------------------- */

async function opCatalogSerf(): Promise<void> {
  const slot = sdk.drawInt(0, 2);
  const ownerEp = endpointForServer(slot);
  const queryEp = endpointForServer((slot + sdk.drawInt(1, 2)) % 3);
  const svcName = `sim-svc-${slot}`;
  const svcId = `${svcName}-inst`;
  const checkId = `service:${svcId}`;
  const action = sdk.drawWeighted<"register" | "pass" | "fail" | "deregister" | "query">([
    [30, "register"],
    [20, "pass"],
    [15, "fail"],
    [15, "deregister"],
    [20, "query"],
  ]);

  sdk.op("consul_catalog_serf", { slot, action, ownerEp, queryEp });

  if (action === "register") {
    const tag = `v${nextSeq++ % 10}`;
    const regRes = await consulFetch(ownerEp, "/v1/agent/service/register", {
      method: "PUT",
      body: JSON.stringify({
        ID: svcId,
        Name: svcName,
        Port: 9000 + slot,
        Tags: [tag],
        Check: {
          CheckID: checkId,
          Name: `ttl-${svcName}`,
          TTL: "30s",
          Status: "passing",
        },
      }),
      noKeepAlive: true,
    });
    if (regRes.ok && regRes.status === 200) {
      sdk.reachable("consul_catalog_service_registered");
      sdk.sometimes("consul_catalog_registered", true);
    } else if (regRes.ok) {
      sdk.always(
        "consul_catalog_register_no_unexpected_status",
        isTransientConsulStatus(regRes.status, regRes.text),
        { ownerEp, status: regRes.status, body: regRes.text.slice(0, 200) }
      );
    }
    return;
  }

  if (action === "pass" || action === "fail") {
    const res = await consulFetch(ownerEp, `/v1/agent/check/${action}/${encodeURIComponent(checkId)}`, {
      method: "PUT",
      noKeepAlive: true,
    });
    if (res.ok && res.status === 200) {
      sdk.reachable("consul_catalog_check_toggled");
      sdk.sometimes(`consul_check_${action}`, true);
    }
    return;
  }

  if (action === "deregister") {
    const res = await consulFetch(ownerEp, `/v1/agent/service/deregister/${encodeURIComponent(svcId)}`, {
      method: "PUT",
      noKeepAlive: true,
    });
    if (res.ok && res.status === 200) {
      sdk.reachable("consul_catalog_service_deregistered");
      sdk.sometimes("consul_catalog_deregistered", true);
    }
    return;
  }

  // Cross-node consistent health query exercising RPC forwarding + catalog FSM.
  const scope = `health:${svcName}`;
  const minIdx = indexTracker.floor(scope);
  const qRes = await consulFetch(queryEp, `/v1/health/service/${svcName}?consistent`, {
    noKeepAlive: true,
  });
  if (qRes.ok && qRes.status === 200) {
    observeScopedIndex(scope, qRes.consulIndex, minIdx);
    const parsed = safeJsonParse<unknown[]>(qRes.text);
    if (Array.isArray(parsed) && parsed.length > 0) {
      sdk.reachable("consul_catalog_service_observed_cross_node");
    }
  }
}

/* -------------------------------------------------------------------------- */
/* 7. Blocking Queries (`?index=N&wait=350ms`) Monotonicity & Wakeups         */
/* -------------------------------------------------------------------------- */

async function opBlockingQuery(): Promise<void> {
  const ep = pickEndpoint();
  const scope = "blocking_ledger";
  const startIdx = Math.max(1, indexTracker.floor(scope));
  sdk.op("consul_blocking_query", { ep, startIdx });

  const res = await consulFetch(
    ep,
    `/v1/kv/ledger/?recurse&consistent&index=${startIdx}&wait=350ms`,
    { noKeepAlive: true },
    2500
  );
  if (!res.ok) return;
  if (res.status !== 200) {
    sdk.always(
      "consul_blocking_query_no_unexpected_status",
      isTransientConsulStatus(res.status, res.text),
      { ep, status: res.status, body: res.text.slice(0, 200) }
    );
    return;
  }

  sdk.always("consul_blocking_query_positive_index", res.consulIndex >= 1, {
    ep,
    observed: res.consulIndex,
    startIdx,
  });
  observeScopedIndex(scope, res.consulIndex, startIdx);
  if (res.consulIndex > startIdx) {
    sdk.reachable("consul_blocking_query_woke_up");
    sdk.sometimes("consul_blocking_query_advanced", true);
  }
}

/* -------------------------------------------------------------------------- */
/* 8. Raft Operator Controls, Leadership Transfer, Autopilot & Snapshot       */
/* -------------------------------------------------------------------------- */

async function opRaftOps(): Promise<void> {
  const ep = pickEndpoint();
  const action = sdk.drawWeighted<"config" | "transfer" | "snapshot" | "autopilot">([
    [35, "config"],
    [25, "transfer"],
    [25, "snapshot"],
    [15, "autopilot"],
  ]);
  sdk.op("consul_raft_ops", { ep, action });

  if (action === "config") {
    const res = await consulFetch(ep, "/v1/operator/raft/configuration?consistent", {
      noKeepAlive: true,
    });
    if (res.ok && res.status === 200) {
      const cfg = safeJsonParse<RaftConfiguration>(res.text);
      reportOracleResult(
        checkRaftConfiguration(cfg, EXPECTED_SERVER_NODES),
        "consul_raft_configuration_valid"
      );
      const leader = cfg?.Servers?.find((s) => s.Leader)?.Address ?? "";
      if (leader) {
        if (lastLeader && leader !== lastLeader) {
          leaderSwitches += 1;
          sdk.sometimes("consul_leader_switched", true);
          sdk.explore("consul_leader_switches", String(Math.min(leaderSwitches, 10)));
          sdk.maximize("consul_leader_switches", leaderSwitches);
        }
        lastLeader = leader;
      }
      sdk.reachable("consul_raft_config_checked");
    }
    return;
  }

  if (action === "transfer") {
    const res = await consulFetch(ep, "/v1/operator/raft/transfer-leader", {
      method: "POST",
      noKeepAlive: true,
    });
    if (res.ok && res.status === 200) {
      sdk.reachable("consul_leader_transfer_ok");
      sdk.sometimes("consul_leader_transferred", true);
    }
    return;
  }

  if (action === "snapshot") {
    const res = await consulFetch(
      ep,
      "/v1/snapshot",
      { rawBytes: true, noKeepAlive: true },
      4000
    );
    if (!res.ok) return;
    if (res.status === 200 && res.bytes) {
      const headerRes = validateGzipSnapshotBytes(res.bytes);
      reportOracleResult(headerRes, "consul_snapshot_valid_gzip");
      if (headerRes.ok) {
        try {
          const unzipped = zlib.gunzipSync(res.bytes);
          sdk.always("consul_snapshot_gunzip_non_empty", unzipped.length > 0, {
            ep,
            compressedBytes: res.bytes.length,
            uncompressedBytes: unzipped.length,
          });
          snapshotsVerified += 1;
          sdk.reachable("consul_snapshot_verified");
          sdk.sometimes("consul_snapshot_taken", true);
          sdk.maximize("consul_snapshots_verified", snapshotsVerified);
        } catch (err) {
          sdk.always("consul_snapshot_gunzip_valid", false, {
            ep,
            compressedBytes: res.bytes.length,
            error: err instanceof Error ? err.message : String(err),
          });
        }
      }
    } else if (!isTransientConsulStatus(res.status, res.text)) {
      sdk.always("consul_snapshot_no_unexpected_status", false, {
        ep,
        status: res.status,
        body: res.text.slice(0, 200),
      });
    }
    return;
  }

  // autopilot health
  const apRes = await consulFetch(ep, "/v1/operator/autopilot/health", { noKeepAlive: true });
  if (apRes.ok && (apRes.status === 200 || apRes.status === 429)) {
    const body = safeJsonParse<{ Healthy?: boolean; Servers?: unknown[] }>(apRes.text);
    if (body && Array.isArray(body.Servers)) {
      sdk.reachable("consul_autopilot_polled");
      if (body.Healthy) {
        sdk.sometimes("consul_autopilot_healthy", true);
      }
    }
  }
}

/* -------------------------------------------------------------------------- */
/* 9. Targeted Driver Chaos (TCP Blackhole + FaultState Visibility)           */
/* -------------------------------------------------------------------------- */

async function opActiveChaos(): Promise<void> {
  if (blackholeInFlight) return;
  blackholeInFlight = true;
  const target = sdk.drawChoice(EXPECTED_SERVER_NODES);
  const holdMs = sdk.drawInt(300, 700);
  sdk.op("consul_active_chaos", { target, holdMs });
  try {
    const fsBefore = await sdk.faultState();
    if (fsBefore.available) {
      sdk.reachable("consul_fault_state_visible");
    }
    const applied = await sdk.fault(`blackhole ${target} 100`);
    if (applied) {
      sdk.reachable("consul_blackhole_injected");
      await sleep(holdMs);
    }
  } finally {
    await sdk.fault(`blackhole ${target} 0`);
    blackholeInFlight = false;
  }
}

/* -------------------------------------------------------------------------- */
/* 10. Agent Config Hot-Reload                                                */
/* -------------------------------------------------------------------------- */

async function opAgentReload(): Promise<void> {
  const ep = pickEndpoint();
  sdk.op("consul_agent_reload", { ep });
  const res = await consulFetch(ep, "/v1/agent/reload", { method: "PUT", noKeepAlive: true }, 2000);
  if (!res.ok) return;
  if (res.status === 200) {
    sdk.reachable("consul_config_reload_ok");
    sdk.sometimes("consul_config_reloaded", true);
  } else {
    sdk.always(
      "consul_reload_no_unexpected_status",
      isTransientConsulStatus(res.status, res.text),
      { ep, status: res.status, body: res.text.slice(0, 200) }
    );
  }
}

/* -------------------------------------------------------------------------- */
/* 11. Quiescent Post-Heal Convergence, Elle Durability & LockOracle Audit    */
/* -------------------------------------------------------------------------- */

async function opAfterHealAudit(): Promise<void> {
  if (healAuditInFlight || totalOpsCompleted - lastHealAuditOp < 18) {
    return;
  }
  healAuditInFlight = true;
  quiescing = true;
  sdk.op("consul_after_heal_audit", { totalOpsCompleted });

  try {
    // Wait for sibling worker ops to finish before pausing faults and checking convergence.
    const drained = await waitForActiveOpsDrain(3500);
    if (!drained) {
      return;
    }

    lastHealAuditOp = totalOpsCompleted;

    await sdk.afterHealInvariant(
      "consul_cluster_converges_after_heal",
      async () => {
        // 1. Wait until all 3 servers agree on a single non-empty leader.
        const leaders: string[] = [];
        for (const ep of endpoints) {
          const r = await consulFetch(ep, "/v1/status/leader", { noKeepAlive: true }, 1200);
          if (!r.ok || r.status !== 200) return false;
          const l = safeJsonParse<string>(r.text);
          if (!l || !l.includes(":")) return false;
          leaders.push(l);
        }
        if (new Set(leaders).size !== 1) return false;

        // 2. Verify 3-node local FSM convergence via `?stale` reads (bypasses leader forwarding!).
        const fsmConv = await sdk.checkConvergence(
          endpoints.map((ep, i) => ({
            replica: EXPECTED_SERVER_NODES[i] ?? ep,
            probe: async () => {
              const kvRes = await consulFetch(ep, "/v1/kv/?recurse&stale", { noKeepAlive: true }, 1500);
              if (!kvRes.ok || kvRes.status !== 200) return null;
              const entries = safeJsonParse<ConsulKvEntry[]>(kvRes.text);
              if (!entries) return null;
              return canonicalizeFsmEntries(entries, FSM_CONVERGENCE_PREFIXES);
            },
          })),
          { minAvailable: 3, timeoutMs: 4000, pollMs: 150 },
          oracleSdk,
          "consul_fsm_replicas_converged"
        );
        if (!fsmConv.converged && !fsmConv.inconclusive) {
          return false;
        }
        if (fsmConv.converged) {
          sdk.reachable("consul_3node_fsm_converged");
        }

        // 3. Verify 3-node local catalog anti-entropy convergence via `?stale`.
        const catConv = await sdk.checkConvergence(
          endpoints.map((ep, i) => ({
            replica: EXPECTED_SERVER_NODES[i] ?? ep,
            probe: async () => {
              const cRes = await consulFetch(ep, "/v1/catalog/services?stale", { noKeepAlive: true }, 1500);
              if (!cRes.ok || cRes.status !== 200) return null;
              const obj = safeJsonParse<Record<string, string[]>>(cRes.text);
              if (!obj) return null;
              return canonicalizeCatalogServices(obj);
            },
          })),
          { minAvailable: 3, timeoutMs: 3000, pollMs: 150 },
          oracleSdk,
          "consul_catalog_replicas_converged"
        );
        if (catConv.converged) {
          sdk.reachable("consul_3node_catalog_converged");
        }

        // 4. Verify Elle strict serializability + durability against final consistent Elle state.
        if (elleHistory.size > 0) {
          const elleRes = await consulFetch(
            endpoints[0]!,
            "/v1/kv/elle/?recurse&consistent",
            { noKeepAlive: true },
            1500
          );
          if (elleRes.ok && elleRes.status === 200) {
            const entries = safeJsonParse<ConsulKvEntry[]>(elleRes.text);
            if (entries) {
              const finalState: Record<string, number[]> = {};
              for (const e of entries) {
                const list = safeJsonParse<number[]>(decodeBase64Utf8(e.Value));
                if (Array.isArray(list)) {
                  finalState[e.Key] = list;
                }
              }
              elleHistory.assertWithSdk(sdk, finalState, {
                isolation: "serializable",
                prefix: "consul_elle",
              });
              sdk.reachable("consul_elle_durability_checked");
            }
          }
        }

        // 5. Verify LockOracle fencing token monotonicity & stale-write rejection.
        lockOracle.check({ checkMutualExclusion: false }, oracleSdk);

        return true;
      },
      {
        heal: true,
        settleMs: 600,
        timeoutMs: 8000,
        pollIntervalMs: 250,
      }
    );
  } finally {
    releaseQuiesce();
    healAuditInFlight = false;
  }
}

/* -------------------------------------------------------------------------- */
/* Worker Loop with Swarm Features & Symbolic Workload Op Guidance            */
/* -------------------------------------------------------------------------- */

function buildWeightedOps(
  features: Record<FeatureName, boolean>
): Array<readonly [number, OpName]> {
  const ops: Array<readonly [number, OpName]> = [];
  if (features.kv_linearizable) ops.push([22, "consul_lin_kv"]);
  if (features.elle_txn) ops.push([18, "consul_elle_txn"]);
  if (features.ledger_txn) ops.push([14, "consul_txn_transfer"]);
  if (features.kv_lifecycle) ops.push([14, "consul_kv_lifecycle"]);
  if (features.session_locks) ops.push([14, "consul_session_lock"]);
  if (features.catalog_serf) ops.push([10, "consul_catalog_serf"]);
  if (features.blocking_queries) ops.push([8, "consul_blocking_query"]);
  if (features.raft_ops) ops.push([10, "consul_raft_ops"]);
  if (features.active_chaos) ops.push([4, "consul_active_chaos"]);
  if (features.agent_reload) ops.push([4, "consul_agent_reload"]);
  if (features.after_heal_audit) ops.push([4, "consul_after_heal_audit"]);
  if (ops.length === 0) {
    ops.push([50, "consul_lin_kv"], [50, "consul_txn_transfer"]);
  }
  return sdk.applyOpWeights(ops);
}

async function runSingleOp(workerId: number, choice: OpName): Promise<void> {
  switch (choice) {
    case "consul_lin_kv":
      await opLinearizableKv(workerId);
      break;
    case "consul_elle_txn":
      await opElleTxn(workerId);
      break;
    case "consul_txn_transfer":
      await opTxnTransfer();
      break;
    case "consul_kv_lifecycle":
      await opKvLifecycle();
      break;
    case "consul_session_lock":
      await opSessionLock(workerId);
      break;
    case "consul_catalog_serf":
      await opCatalogSerf();
      break;
    case "consul_blocking_query":
      await opBlockingQuery();
      break;
    case "consul_raft_ops":
      await opRaftOps();
      break;
    case "consul_active_chaos":
      await opActiveChaos();
      break;
    case "consul_agent_reload":
      await opAgentReload();
      break;
    case "consul_after_heal_audit":
      await opAfterHealAudit();
      break;
  }
}

async function workerLoop(
  workerId: number,
  weightedOps: ReadonlyArray<readonly [number, OpName]>,
  availableOps: readonly OpName[],
  opGuide: ReturnType<typeof sdk.createOpGuide>
): Promise<void> {
  while (true) {
    await waitForQuiesceResume();
    const choice = (opGuide.nextOp(availableOps) as OpName | null) ?? sdk.drawWeighted(weightedOps);

    if (choice === "consul_after_heal_audit") {
      try {
        await opAfterHealAudit();
      } catch (err) {
        sdk.always("consul_worker_no_uncaught_error", false, {
          workerId,
          choice,
          error: err instanceof Error ? err.message : String(err),
        });
      }
      await sleep(sdk.drawInt(15, 45));
      continue;
    }

    enterWorkerOp();
    try {
      await runSingleOp(workerId, choice);
      totalOpsCompleted += 1;
    } catch (err) {
      sdk.always("consul_worker_no_uncaught_error", false, {
        workerId,
        choice,
        error: err instanceof Error ? err.message : String(err),
      });
    } finally {
      leaveWorkerOp();
    }
    await sleep(sdk.drawInt(10, 45));
  }
}

async function main(): Promise<void> {
  await waitForClusterAndInit();
  sdk.setupComplete();
  await sdk.flush();

  // Draw per-branch swarm features and read host op guidance AFTER setupComplete()
  // so every explored branch draws fresh features and minimizer/fix-verification
  // `/dev/savescum-config` overrides take effect on restored snapshots.
  const features = sdk.swarmFeatures(FEATURES, { minActive: 3 });
  const weightedOps = buildWeightedOps(features);
  const availableOps = weightedOps.map(([, op]) => op);
  const opGuide = sdk.createOpGuide();

  await Promise.all(
    Array.from({ length: WORKER_COUNT }, (_, i) =>
      workerLoop(i, weightedOps, availableOps, opGuide)
    )
  );
}

main().catch((err) => {
  console.error("[consul-driver] fatal:", err);
  process.exit(1);
});
