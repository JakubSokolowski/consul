import assert from "node:assert/strict";
import { test } from "node:test";
import {
  KvLifecycleOracle,
  ScopedIndexTracker,
  canonicalizeCatalogServices,
  canonicalizeFsmEntries,
  checkLedgerSnapshot,
  checkRaftConfiguration,
  evaluateLockMutualExclusion,
  isTransientConsulStatus,
  validateGzipSnapshotBytes,
  type ConsulKvEntry,
} from "./oracle.ts";

function b64(s: string): string {
  return Buffer.from(s, "utf8").toString("base64");
}

function kv(key: string, value: string, modifyIndex = 1, flags = 0): ConsulKvEntry {
  return {
    Key: key,
    CreateIndex: 1,
    ModifyIndex: modifyIndex,
    LockIndex: 0,
    Flags: flags,
    Value: b64(value),
  };
}

test("ScopedIndexTracker allows monotonic progress and catches regression", () => {
  const tracker = new ScopedIndexTracker();
  assert.equal(tracker.floor("kv"), 0);

  const r1 = tracker.observe("kv", 10, 0);
  assert.equal(r1.ok, true);
  assert.equal(tracker.floor("kv"), 10);

  const r2 = tracker.observe("kv", 10, 10);
  assert.equal(r2.ok, true);

  const r3 = tracker.observe("kv", 9, 10);
  assert.equal(r3.ok, false);
  assert.equal(r3.violations[0]?.id, "consul_monotonic_index");
  assert.equal(tracker.floor("kv"), 10);
});

test("checkLedgerSnapshot verifies conservation, non-negativity, and integer encoding", () => {
  const okEntries = [kv("ledger/acct-0", "75", 3), kv("ledger/acct-1", "125", 4)];
  const ok = checkLedgerSnapshot(okEntries, 2, 200);
  assert.equal(ok.result.ok, true);
  assert.equal(ok.snapshot.sum, 200);
  assert.equal(ok.snapshot.minBalance, 75);

  const drift = checkLedgerSnapshot([kv("ledger/acct-0", "75"), kv("ledger/acct-1", "124")], 2, 200);
  assert.equal(drift.result.ok, false);
  assert.equal(drift.result.violations[0]?.id, "consul_ledger_conservation");

  const neg = checkLedgerSnapshot([kv("ledger/acct-0", "-10"), kv("ledger/acct-1", "210")], 2, 200);
  assert.equal(neg.result.ok, false);
  assert.equal(neg.result.violations[0]?.id, "consul_ledger_non_negative");

  const corrupt = checkLedgerSnapshot([kv("ledger/acct-0", "NaN"), kv("ledger/acct-1", "200")], 2, 200);
  assert.equal(corrupt.result.ok, false);
  assert.equal(corrupt.result.violations[0]?.id, "consul_ledger_valid_integer");
});

test("KvLifecycleOracle handles ambiguous create, update, and delete without false positives", () => {
  const oracle = new KvLifecycleOracle();

  // Ambiguous create that actually did NOT commit -> reconciles to absent.
  oracle.beginCreate("life/k0", 1);
  oracle.finishCreate("life/k0", 1, "ambiguous");
  assert.equal(oracle.observeConsistentRead("life/k0", null).ok, true);
  assert.equal(oracle.getState("life/k0").phase, "absent");

  // Ambiguous create that DID commit -> reconciles to present.
  oracle.beginCreate("life/k0", 2);
  oracle.finishCreate("life/k0", 2, "ambiguous");
  assert.equal(oracle.observeConsistentRead("life/k0", { seq: 2, modifyIndex: 15 }).ok, true);
  assert.equal(oracle.getState("life/k0").phase, "present");

  // Ambiguous update accepts either old seq=2 or new seq=3.
  oracle.beginUpdate("life/k0", 3);
  oracle.finishUpdate("life/k0", 3, "ambiguous");
  assert.equal(oracle.observeConsistentRead("life/k0", { seq: 2, modifyIndex: 15 }).ok, true);

  // Ambiguous delete accepts either present (old seq) or absent (reconciles to deleted).
  oracle.beginDelete("life/k0");
  oracle.finishDelete("life/k0", "ambiguous");
  assert.equal(oracle.observeConsistentRead("life/k0", null).ok, true);
  assert.equal(oracle.getState("life/k0").phase, "deleted");
});

test("KvLifecycleOracle detects lost committed keys and resurrected deleted keys", () => {
  const oracle = new KvLifecycleOracle();

  // Confirmed create then disappears -> lost key violation.
  oracle.beginCreate("life/k1", 5);
  oracle.finishCreate("life/k1", 5, "ok", 20);
  const lost = oracle.observeConsistentRead("life/k1", null);
  assert.equal(lost.ok, false);
  assert.equal(lost.violations[0]?.id, "consul_lifecycle_no_lost_key");

  // Confirmed delete then reappears -> resurrection violation.
  oracle.beginDelete("life/k1");
  oracle.finishDelete("life/k1", "ok");
  const resurrected = oracle.observeConsistentRead("life/k1", { seq: 5, modifyIndex: 20 });
  assert.equal(resurrected.ok, false);
  assert.equal(resurrected.violations[0]?.id, "consul_lifecycle_no_resurrection");

  // Re-created with a fresh seq=6, then a stale seq=5 shows up -> violation.
  oracle.beginCreate("life/k1", 6);
  oracle.finishCreate("life/k1", 6, "ok", 30);
  const regressed = oracle.observeConsistentRead("life/k1", { seq: 5, modifyIndex: 31 });
  assert.equal(regressed.ok, false);
  assert.ok(regressed.violations.some((v) => v.id === "consul_lifecycle_no_resurrection"));
});

test("checkRaftConfiguration postpones on null telemetry and catches dual leaders", () => {
  const missing = checkRaftConfiguration(null, ["consul1", "consul2", "consul3"]);
  assert.equal(missing.ok, true);
  assert.equal(missing.inconclusive, true);

  const healthy = checkRaftConfiguration(
    {
      Servers: [
        { ID: "a", Node: "consul1", Address: "10.0.0.1:8300", Leader: true, Voter: true },
        { ID: "b", Node: "consul2", Address: "10.0.0.2:8300", Leader: false, Voter: true },
        { ID: "c", Node: "consul3", Address: "10.0.0.3:8300", Leader: false, Voter: true },
      ],
    },
    ["consul1", "consul2", "consul3"]
  );
  assert.equal(healthy.ok, true);

  const split = checkRaftConfiguration(
    {
      Servers: [
        { ID: "a", Node: "consul1", Address: "10.0.0.1:8300", Leader: true, Voter: true },
        { ID: "b", Node: "consul2", Address: "10.0.0.2:8300", Leader: true, Voter: true },
      ],
    },
    ["consul1", "consul2", "consul3"]
  );
  assert.equal(split.ok, false);
  assert.equal(split.violations[0]?.id, "consul_raft_single_leader_in_config");

  const transientUnknown = checkRaftConfiguration(
    {
      Servers: [
        { ID: "a", Node: "consul1", Address: "10.0.0.1:8300", Leader: true, Voter: true },
        { ID: "b", Node: "(unknown)", Address: "10.0.0.2:8300", Leader: false, Voter: true },
        { ID: "c", Node: "consul3", Address: "10.0.0.3:8300", Leader: false, Voter: true },
      ],
    },
    ["consul1", "consul2", "consul3"]
  );
  assert.equal(transientUnknown.ok, true);

  const rogue = checkRaftConfiguration(
    {
      Servers: [
        { ID: "a", Node: "consul1", Address: "10.0.0.1:8300", Leader: true, Voter: true },
        { ID: "x", Node: "rogue-node", Address: "10.0.0.9:8300", Leader: false, Voter: true },
      ],
    },
    ["consul1", "consul2", "consul3"]
  );
  assert.equal(rogue.ok, false);
  assert.equal(rogue.violations[0]?.id, "consul_raft_expected_members");
});

test("validateGzipSnapshotBytes distinguishes valid gzip from truncated or corrupt data", () => {
  const valid = new Uint8Array(24);
  valid[0] = 0x1f;
  valid[1] = 0x8b;
  valid[2] = 0x08;
  assert.equal(validateGzipSnapshotBytes(valid).ok, true);

  assert.equal(validateGzipSnapshotBytes(new Uint8Array([0x1f, 0x8b, 0x08])).ok, false);
  assert.equal(validateGzipSnapshotBytes(new Uint8Array(32)).ok, false);
});

test("canonicalizeFsmEntries and canonicalizeCatalogServices normalize ordering", () => {
  const a = canonicalizeFsmEntries(
    [kv("lin/r1", "v2", 8), kv("unrelated/x", "ignore", 9), kv("elle/0", "[1]", 4)],
    ["elle/", "lin/"]
  );
  const b = canonicalizeFsmEntries(
    [kv("elle/0", "[1]", 4), kv("lin/r1", "v2", 8)],
    ["elle/", "lin/"]
  );
  assert.deepEqual(a, b);
  assert.deepEqual(Object.keys(a), ["elle/0", "lin/r1"]);

  const svcA = canonicalizeCatalogServices({ consul: [], "sim-svc-1": ["b", "a"], "sim-svc-0": ["x"] });
  const svcB = canonicalizeCatalogServices({ "sim-svc-0": ["x"], "sim-svc-1": ["a", "b"] });
  assert.deepEqual(svcA, svcB);
});

test("isTransientConsulStatus classifies leader/storage/5xx transients accurately", () => {
  assert.equal(isTransientConsulStatus(500, "No cluster leader"), true);
  assert.equal(isTransientConsulStatus(503, "Service Unavailable"), true);
  assert.equal(isTransientConsulStatus(400, "rpc error: EOF"), true);
  assert.equal(isTransientConsulStatus(400, "invalid JSON syntax"), false);
});

test("evaluateLockMutualExclusion handles releasing handoffs, TTL expiry, null telemetry, and true dual holders", () => {
  const newHolder = { sessionId: "s2", epoch: 2, owner: "w0-e2" };

  // Releasing holder whose session is still alive during `?release` -> valid handoff, no violation.
  const releasingPrev = {
    sessionId: "s1",
    epoch: 1,
    owner: "w2-e1",
    fencingToken: 49,
    releasing: true,
  };
  assert.equal(evaluateLockMutualExclusion("lock/a", releasingPrev, newHolder, true).ok, true);

  // Holding prev whose session expired via TTL -> valid handoff.
  const expiredPrev = { ...releasingPrev, releasing: false };
  assert.equal(evaluateLockMutualExclusion("lock/a", expiredPrev, newHolder, false).ok, true);

  // Missing telemetry -> postponed (inconclusive).
  const missing = evaluateLockMutualExclusion("lock/a", expiredPrev, newHolder, null);
  assert.equal(missing.ok, true);
  assert.equal(missing.inconclusive, true);

  // Genuine dual holders: previous never started releasing AND session is still alive -> violation.
  const dual = evaluateLockMutualExclusion("lock/a", expiredPrev, newHolder, true);
  assert.equal(dual.ok, false);
  assert.equal(dual.violations[0]?.id, "consul_lock_mutual_exclusion");
});
