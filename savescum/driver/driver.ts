import * as dns from "node:dns/promises";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import * as sdk from "@jakubsokolowski/savescum";

const CONSUL_SRV_NAME = process.env.CONSUL_SRV_NAME ?? "_consul._tcp.consul.default";
const CONSUL_PORT_SRV_NAME = process.env.CONSUL_PORT_SRV_NAME ?? "_8500._tcp.consul.default";
const FALLBACK_NODES = (
  process.env.CONSUL_FALLBACK_NODES ?? "http://consul1:8500,http://consul2:8500,http://consul3:8500"
)
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean);

const NUM_ACCOUNTS = 6;
const INITIAL_BALANCE = 100;
const TOTAL_BALANCE = NUM_ACCOUNTS * INITIAL_BALANCE;
const KV_KEYS = ["kv/alpha", "kv/beta", "kv/gamma", "kv/delta", "kv/epsilon"];
const LOCK_KEY = "lock/singleton";
const WORKER_COUNT = 3;

interface ConsulKvEntry {
  Key: string;
  CreateIndex: number;
  ModifyIndex: number;
  LockIndex: number;
  Flags: number;
  Value: string | null;
  Session?: string;
}

interface HttpResult {
  ok: true;
  status: number;
  text: string;
  consulIndex: number;
  knownLeader: boolean;
}

interface HttpError {
  ok: false;
  transient: boolean;
  error: string;
}

let endpoints: string[] = [...FALLBACK_NODES];
let nextKvSeq = 1;
let nextLockEpoch = 1;
let lastLeader = "";
let leaderSwitches = 0;

// Per-scope monotonic X-Consul-Index tracking for ?consistent reads.
const maxIndexByScope = new Map<string, number>();

// KV model serialized per key by inFlightKv.
const kvModel = new Map<string, { minSeq: number; maxSeq: number; minModifyIndex: number }>();
const inFlightKv = new Set<string>();

// Lock tracking.
let maxSeenLockIndex = 0;
let maxSeenLockEpoch = 0;
let activeLock: { sessionId: string; epoch: number; owner: string } | null = null;
const inFlightLock = { busy: false };

function b64(s: string): string {
  return Buffer.from(s, "utf8").toString("base64");
}

function unb64(s: string | null | undefined): string {
  if (!s) return "";
  return Buffer.from(s, "base64").toString("utf8");
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function pickEndpoint(): string {
  return sdk.drawChoice(endpoints);
}

async function consulFetch(
  endpoint: string,
  reqPath: string,
  init: { method?: string; body?: string } = {},
  timeoutMs = 2000
): Promise<HttpResult | HttpError> {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const res = await fetch(`${endpoint}${reqPath}`, {
      method: init.method ?? "GET",
      headers: init.body ? { "content-type": "application/json" } : undefined,
      body: init.body,
      signal: ctrl.signal,
    });
    const text = await res.text();
    const idxRaw = res.headers.get("x-consul-index");
    const consulIndex = idxRaw ? Number(idxRaw) : 0;
    const knownLeader = res.headers.get("x-consul-knownleader") === "true";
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

function isTransientConsulStatus(status: number, body: string): boolean {
  if (status === 500 || status === 502 || status === 503 || status === 504 || status === 429) {
    return true;
  }
  return /No cluster leader|leader|timeout|EOF|connection refused|rpc|shutting down|raft|node is not the leader/i.test(
    body
  );
}

function observeScopedIndex(scope: string, observed: number, minAtStart: number): void {
  if (observed <= 0) return;
  sdk.always("consul_monotonic_index", observed >= minAtStart, {
    scope,
    observed,
    minAtStart,
  });
  const cur = maxIndexByScope.get(scope) ?? 0;
  if (observed > cur) {
    maxIndexByScope.set(scope, observed);
  }
}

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

  // Verify inotify (AEZ-1053) delivers a live filesystem watch event.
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

  for (let attempt = 0; attempt < 180; attempt++) {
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
        const leader = JSON.parse(leaderRes.text) as string;
        const peers = JSON.parse(peersRes.text) as string[];
        const members = JSON.parse(membersRes.text) as Array<{ Status: number }>;
        const alive = members.filter((m) => m.Status === 1).length;
        if (leader.includes(":") && peers.length === 3 && alive === 3) {
          readyCount += 1;
          leaderAddr = leader;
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

  // Initialize accounts and KV keys atomically via /v1/txn.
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
  for (const k of KV_KEYS) {
    ops.push({
      KV: {
        Verb: "set",
        Key: k,
        Value: b64(JSON.stringify({ seq: 0, tag: "init" })),
      },
    });
    kvModel.set(k, { minSeq: 0, maxSeq: 0, minModifyIndex: 0 });
  }

  const initRes = await consulFetch(
    endpoints[0],
    "/v1/txn",
    { method: "PUT", body: JSON.stringify(ops) },
    3000
  );
  if (!initRes.ok || initRes.status !== 200) {
    throw new Error(
      `Consul initial txn failed: ${initRes.ok ? `${initRes.status} ${initRes.text}` : initRes.error}`
    );
  }
  sdk.reachable("consul_initial_state_seeded");
}

async function opTxnTransfer(): Promise<void> {
  const ep = pickEndpoint();
  const scope = "ledger";
  const minIdx = maxIndexByScope.get(scope) ?? 0;
  sdk.op("consul_txn_transfer", { ep });

  const readRes = await consulFetch(ep, "/v1/kv/ledger/?recurse&consistent");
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
  const entries = JSON.parse(readRes.text) as ConsulKvEntry[];
  const byKey = new Map<string, { balance: number; modifyIndex: number }>();
  let sum = 0;
  let minBal = Infinity;
  for (const e of entries) {
    const bal = Number(unb64(e.Value));
    byKey.set(e.Key, { balance: bal, modifyIndex: e.ModifyIndex });
    sum += bal;
    if (bal < minBal) minBal = bal;
  }

  sdk.always("consul_ledger_conservation", entries.length === NUM_ACCOUNTS && sum === TOTAL_BALANCE, {
    sum,
    expected: TOTAL_BALANCE,
    count: entries.length,
  });
  sdk.always("consul_ledger_non_negative", minBal >= 0, { minBal });

  const fromIdx = sdk.drawInt(0, NUM_ACCOUNTS - 1);
  let toIdx = sdk.drawInt(0, NUM_ACCOUNTS - 1);
  if (toIdx === fromIdx) toIdx = (fromIdx + 1) % NUM_ACCOUNTS;
  const fromKey = `ledger/acct-${fromIdx}`;
  const toKey = `ledger/acct-${toIdx}`;
  const fromInfo = byKey.get(fromKey);
  const toInfo = byKey.get(toKey);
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
  });
  if (!writeRes.ok) return;

  if (writeRes.status === 200) {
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

async function opKvCasWrite(): Promise<void> {
  const key = sdk.drawChoice(KV_KEYS);
  if (inFlightKv.has(key)) return;
  inFlightKv.add(key);
  try {
    const ep = pickEndpoint();
    const model = kvModel.get(key) ?? { minSeq: 0, maxSeq: 0, minModifyIndex: 0 };
    const minIdx = maxIndexByScope.get(key) ?? 0;
    sdk.op("consul_kv_cas", { key, ep });

    const getRes = await consulFetch(ep, `/v1/kv/${key}?consistent`);
    if (!getRes.ok) return;
    if (getRes.status !== 200) {
      sdk.always(
        "consul_kv_read_no_unexpected_status",
        isTransientConsulStatus(getRes.status, getRes.text),
        { key, ep, status: getRes.status, body: getRes.text.slice(0, 200) }
      );
      return;
    }

    observeScopedIndex(key, getRes.consulIndex, minIdx);
    const arr = JSON.parse(getRes.text) as ConsulKvEntry[];
    const entry = arr[0];
    if (!entry) {
      sdk.always("consul_kv_key_not_lost", false, { key, minSeq: model.minSeq });
      return;
    }
    const parsed = JSON.parse(unb64(entry.Value)) as { seq: number; tag: string };
    sdk.always(
      "consul_kv_no_lost_writes",
      parsed.seq >= model.minSeq && parsed.seq <= model.maxSeq,
      { key, observed: parsed.seq, minSeq: model.minSeq, maxSeq: model.maxSeq }
    );
    sdk.always("consul_kv_modify_index_monotonic", entry.ModifyIndex >= model.minModifyIndex, {
      key,
      observedModifyIndex: entry.ModifyIndex,
      minModifyIndex: model.minModifyIndex,
    });

    const nextSeq = nextKvSeq++;
    model.maxSeq = nextSeq;
    kvModel.set(key, model);

    const payload = JSON.stringify({ seq: nextSeq, tag: `w-${nextSeq}` });
    const putRes = await consulFetch(ep, `/v1/kv/${key}?cas=${entry.ModifyIndex}`, {
      method: "PUT",
      body: payload,
    });
    if (!putRes.ok) return;
    if (putRes.status === 200) {
      const ok = putRes.text.trim() === "true";
      if (ok) {
        model.minSeq = nextSeq;
        if (entry.ModifyIndex + 1 > model.minModifyIndex) {
          model.minModifyIndex = entry.ModifyIndex + 1;
        }
        kvModel.set(key, model);
        sdk.sometimes("consul_kv_cas_succeeded", true);
        sdk.explore("consul_kv_writes", String(Math.min(nextSeq, 25)));
      }
    } else {
      sdk.always(
        "consul_kv_write_no_unexpected_status",
        isTransientConsulStatus(putRes.status, putRes.text),
        { key, ep, status: putRes.status, body: putRes.text.slice(0, 200) }
      );
    }
  } finally {
    inFlightKv.delete(key);
  }
}

async function opSessionLock(workerId: number): Promise<void> {
  if (inFlightLock.busy) return;
  inFlightLock.busy = true;
  try {
    const ep = pickEndpoint();
    sdk.op("consul_session_lock", { workerId, ep });

    // Create a session with long TTL so normal work doesn't expire unexpectedly.
    const sessRes = await consulFetch(ep, "/v1/session/create", {
      method: "PUT",
      body: JSON.stringify({
        Name: `worker-${workerId}`,
        TTL: "120s",
        LockDelay: "0s",
        Behavior: "release",
      }),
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
    const { ID: sessionId } = JSON.parse(sessRes.text) as { ID: string };
    const epoch = nextLockEpoch++;
    const owner = `w${workerId}-e${epoch}`;

    const acqRes = await consulFetch(ep, `/v1/kv/${LOCK_KEY}?acquire=${sessionId}`, {
      method: "PUT",
      body: JSON.stringify({ owner, epoch }),
    });
    if (!acqRes.ok) {
      await consulFetch(ep, `/v1/session/destroy/${sessionId}`, { method: "PUT" });
      return;
    }
    if (acqRes.status !== 200) {
      sdk.always(
        "consul_lock_acquire_no_unexpected_status",
        isTransientConsulStatus(acqRes.status, acqRes.text),
        { ep, status: acqRes.status, body: acqRes.text.slice(0, 200) }
      );
      await consulFetch(ep, `/v1/session/destroy/${sessionId}`, { method: "PUT" });
      return;
    }

    const acquired = acqRes.text.trim() === "true";
    if (acquired) {
      if (activeLock && activeLock.sessionId !== sessionId) {
        // Verify whether previous holder's session genuinely expired before faulting.
        const prevInfo = await consulFetch(
          ep,
          `/v1/session/info/${activeLock.sessionId}?consistent`
        );
        if (prevInfo.ok && prevInfo.status === 200) {
          const parsedInfo = JSON.parse(prevInfo.text) as unknown[];
          sdk.always("consul_lock_mutual_exclusion", parsedInfo.length === 0, {
            previousHolder: activeLock,
            newHolder: { sessionId, epoch, owner },
          });
        }
      }
      activeLock = { sessionId, epoch, owner };
      sdk.sometimes("consul_lock_acquired", true);

      // Read lock back via consistent read on another node to verify LockIndex & epoch monotonicity.
      const verifyEp = pickEndpoint();
      const lockScope = LOCK_KEY;
      const minLockIdx = maxIndexByScope.get(lockScope) ?? 0;
      const readLock = await consulFetch(verifyEp, `/v1/kv/${LOCK_KEY}?consistent`);
      if (readLock.ok && readLock.status === 200) {
        observeScopedIndex(lockScope, readLock.consulIndex, minLockIdx);
        const entries = JSON.parse(readLock.text) as ConsulKvEntry[];
        const entry = entries[0];
        if (entry) {
          sdk.always("consul_lock_monotonic_index", entry.LockIndex >= maxSeenLockIndex, {
            observed: entry.LockIndex,
            maxSeenLockIndex,
          });
          if (entry.LockIndex > maxSeenLockIndex) maxSeenLockIndex = entry.LockIndex;
          const payload = JSON.parse(unb64(entry.Value)) as { epoch: number };
          sdk.always("consul_lock_monotonic_epoch", payload.epoch >= maxSeenLockEpoch, {
            observed: payload.epoch,
            maxSeenLockEpoch,
          });
          if (payload.epoch > maxSeenLockEpoch) maxSeenLockEpoch = payload.epoch;
        }
      }

      // Contention probe: create a second session and verify it CANNOT acquire while sessionId is alive.
      const rivalSessRes = await consulFetch(verifyEp, "/v1/session/create", {
        method: "PUT",
        body: JSON.stringify({ Name: `rival-${workerId}`, TTL: "60s", LockDelay: "0s" }),
      });
      if (rivalSessRes.ok && rivalSessRes.status === 200) {
        const { ID: rivalId } = JSON.parse(rivalSessRes.text) as { ID: string };
        const rivalEpoch = nextLockEpoch++;
        const rivalAcq = await consulFetch(verifyEp, `/v1/kv/${LOCK_KEY}?acquire=${rivalId}`, {
          method: "PUT",
          body: JSON.stringify({ owner: `rival-${rivalEpoch}`, epoch: rivalEpoch }),
        });
        if (rivalAcq.ok && rivalAcq.status === 200) {
          const rivalWon = rivalAcq.text.trim() === "true";
          if (rivalWon) {
            const origInfo = await consulFetch(verifyEp, `/v1/session/info/${sessionId}?consistent`);
            if (origInfo.ok && origInfo.status === 200) {
              const origAlive = (JSON.parse(origInfo.text) as unknown[]).length > 0;
              sdk.always("consul_lock_rival_rejected_while_held", !origAlive, {
                sessionId,
                rivalId,
              });
            }
          } else {
            sdk.sometimes("consul_lock_contention_rejected", true);
          }
        }
        await consulFetch(verifyEp, `/v1/session/destroy/${rivalId}`, { method: "PUT" });
      }

      // Release or destroy our session cleanly.
      const destroyRes = await consulFetch(ep, `/v1/session/destroy/${sessionId}`, {
        method: "PUT",
      });
      if (destroyRes.ok && destroyRes.status === 200) {
        activeLock = null;
      }
    } else {
      await consulFetch(ep, `/v1/session/destroy/${sessionId}`, { method: "PUT" });
    }
  } finally {
    inFlightLock.busy = false;
  }
}

async function opAuditCluster(): Promise<void> {
  const ep = pickEndpoint();
  sdk.op("consul_audit", { ep });

  // Snapshot KV minSeq BEFORE querying so concurrent writes don't race.
  const kvSnap = new Map<string, number>();
  for (const [k, m] of kvModel.entries()) {
    kvSnap.set(k, m.minSeq);
  }
  const minKvScopeIdx = maxIndexByScope.get("kv_all") ?? 0;

  const kvRes = await consulFetch(ep, "/v1/kv/kv/?recurse&consistent");
  if (kvRes.ok && kvRes.status === 200) {
    observeScopedIndex("kv_all", kvRes.consulIndex, minKvScopeIdx);
    const entries = JSON.parse(kvRes.text) as ConsulKvEntry[];
    const seen = new Map<string, number>();
    for (const e of entries) {
      const parsed = JSON.parse(unb64(e.Value)) as { seq: number };
      seen.set(e.Key, parsed.seq);
    }
    for (const [k, minSeq] of kvSnap.entries()) {
      const obs = seen.get(k);
      sdk.always("consul_kv_audit_no_regression", obs !== undefined && obs >= minSeq, {
        key: k,
        observed: obs ?? null,
        minSeq,
      });
    }
    sdk.sometimes("consul_kv_audit_succeeded", true);
  }

  // Check leader tracking for coverage exploration.
  const leaderRes = await consulFetch(ep, "/v1/status/leader", {}, 1200);
  if (leaderRes.ok && leaderRes.status === 200) {
    const leader = JSON.parse(leaderRes.text) as string;
    if (leader && leader.includes(":")) {
      if (lastLeader && leader !== lastLeader) {
        leaderSwitches += 1;
        sdk.sometimes("consul_leader_switched", true);
        sdk.explore("consul_leader_switches", String(Math.min(leaderSwitches, 8)));
      }
      lastLeader = leader;
    }
  }
}

async function opAgentReload(): Promise<void> {
  const ep = pickEndpoint();
  sdk.op("consul_agent_reload", { ep });
  const res = await consulFetch(ep, "/v1/agent/reload", { method: "PUT" }, 2000);
  if (!res.ok) return;
  if (res.status === 200) {
    sdk.sometimes("consul_config_reloaded", true);
  } else {
    sdk.always(
      "consul_reload_no_unexpected_status",
      isTransientConsulStatus(res.status, res.text),
      { ep, status: res.status, body: res.text.slice(0, 200) }
    );
  }
}

async function workerLoop(workerId: number): Promise<void> {
  while (true) {
    const choice = sdk.drawWeighted<string>([
      [30, "txn_transfer"],
      [25, "kv_cas"],
      [20, "session_lock"],
      [15, "audit"],
      [10, "agent_reload"],
    ]);
    try {
      switch (choice) {
        case "txn_transfer":
          await opTxnTransfer();
          break;
        case "kv_cas":
          await opKvCasWrite();
          break;
        case "session_lock":
          await opSessionLock(workerId);
          break;
        case "audit":
          await opAuditCluster();
          break;
        case "agent_reload":
          await opAgentReload();
          break;
      }
    } catch (err) {
      sdk.always("consul_worker_no_uncaught_error", false, {
        workerId,
        choice,
        error: err instanceof Error ? err.message : String(err),
      });
    }
    await sleep(sdk.drawInt(15, 60));
  }
}

async function main(): Promise<void> {
  await waitForClusterAndInit();
  sdk.setupComplete();
  await sdk.flush();
  await Promise.all(Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i)));
}

main().catch((err) => {
  console.error("[consul-driver] fatal:", err);
  process.exit(1);
});
