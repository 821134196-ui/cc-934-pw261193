import test from 'node:test';
import assert from 'node:assert/strict';

import { computeMetrics } from '../src/metrics.js';
import { meetsRequirements } from '../src/model.js';
import { reconcile } from '../src/scheduler.js';
import { planRebalanced } from '../src/plans.js';
import { allPassed, verifyTransition } from '../src/verify.js';
import { zone } from '../src/scenarios.js';

/**
 * Deterministic PRNG (mulberry32) so failures are reproducible by seed.
 */
function prng(seed) {
  let a = seed >>> 0;
  return () => {
    a += 0x6d2b79f5;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const ZONE_IDS = ['a', 'b', 'c', 'd', 'e'];
const VERSIONS = {
  stable: { desired: 10, requiredLabels: {} },
  canary: { desired: 3, requiredLabels: { deps: 'ok' } },
};

/**
 * Each random step flips one of three things: a zone's deps label, a zone's
 * availability, or a version's desired size. The state machine is carried
 * forward exactly as in production (previous state -> reconcile).
 */
function randomStep(rand, state, prevZones) {
  const zones = prevZones.map((z) => ({ ...z, labels: { ...z.labels } }));
  const target = zones[Math.floor(rand() * zones.length)];
  const roll = rand();

  if (roll < 0.45) {
    target.labels.deps = target.labels.deps === 'ok' ? 'bad' : 'ok';
  } else if (roll < 0.8) {
    target.labels.available = target.labels.available === 'false' ? 'true' : 'false';
  } else {
    // scale a version; keep ids stable
    const versions = structuredClone(state.versions);
    const name = rand() < 0.5 ? 'stable' : 'canary';
    const delta = rand() < 0.5 ? -2 : 2;
    versions[name].desired = Math.max(0, versions[name].desired + delta);
    return { zones, versions: versions };
  }
  return { zones, versions: structuredClone(state.versions) };
}

for (const seed of [1, 7, 42, 99, 2024, 31337]) {
  test(`random timeline seed=${seed} keeps every invariant`, () => {
    const rand = prng(seed);
    let zones = ZONE_IDS.map((id) => zone(id));
    let versions = structuredClone(VERSIONS);
    let state = { replicas: [], placement: {} };

    for (let step = 0; step < 25; step += 1) {
      const next = randomStep(rand, { versions }, zones);
      zones = next.zones;
      versions = next.versions;

      // Incremental plan must satisfy all transition invariants.
      const inc = reconcile({ previous: state, zones, versions, now: step });
      const incMetrics = computeMetrics(inc, zones, versions);
      const incChecks = verifyTransition({
        previous: step === 0 ? null : state,
        next: inc,
        zones,
        versions,
        plan: 'incremental',
        unrepairedMetrics: incMetrics,
        postMetrics: incMetrics,
        repairMoves: 0,
      });
      assert.ok(allPassed(incChecks), `seed=${seed} step=${step} ${describeFailures(incChecks)}`);

      // Caps and dependency gates hold for every version. The incremental plan
      // never moves healthy survivors, so a zone may legitimately remain over
      // cap if it already was; what must never happen is that a placement
      // pushes a zone beyond max(cap, survivors already there).
      const prevReplicasById = new Map(state.replicas.map((r) => [r.id, r]));
      for (const [name, policy] of Object.entries(versions)) {
        const stats = incMetrics.perVersion[name];
        const survivorsPerZone = new Map();
        for (const replica of inc.replicas) {
          if (replica.version !== name) continue;
          const zoneId = inc.placement[replica.id];
          if (zoneId == null) continue;
          const zoneObj = zones.find((z) => z.id === zoneId);
          const wasPlaced = prevReplicasById.has(replica.id) && state.placement[replica.id] === zoneId;
          const isSurvivor =
            wasPlaced &&
            zoneObj &&
            zoneObj.labels.available !== 'false' &&
            meetsRequirements(zoneObj, policy);
          if (isSurvivor) survivorsPerZone.set(zoneId, (survivorsPerZone.get(zoneId) ?? 0) + 1);
        }
        for (const [zoneId, count] of Object.entries(stats.zoneCounts)) {
          if (!stats.eligibleZones.includes(zoneId)) continue;
          const floor = stats.cap == null ? count : Math.max(stats.cap, survivorsPerZone.get(zoneId) ?? 0);
          assert.ok(
            count <= floor,
            `seed=${seed} step=${step} ${name}@${zoneId} ${count} > max(cap ${stats.cap}, survivors ${survivorsPerZone.get(zoneId) ?? 0})`,
          );
        }
      }

      // Rebalanced plan brings every version fully back under cap.
      const reb = planRebalanced({ previous: state, zones, versions, now: step });
      const rebChecks = verifyTransition({
        previous: step === 0 ? null : state,
        next: reb.state,
        zones,
        versions,
        plan: 'rebalanced',
        unrepairedMetrics: incMetrics,
        postMetrics: reb.metrics,
        repairMoves: reb.state.repairMoves ?? 0,
      });
      assert.ok(allPassed(rebChecks), `seed=${seed} step=${step} ${describeFailures(rebChecks)}`);
      assert.equal(reb.metrics.minimumMovesToRestoreSpread, 0, `seed=${seed} step=${step} rebalanced left excess`);

      // New (previously absent) replicas must never target a zone that is
      // unusable for that replica's own version.
      for (const replica of inc.replicas) {
        if (replica.createdAt !== step) continue;
        const target = zones.find((z) => z.id === inc.placement[replica.id]);
        if (!target) continue;
        const policy = versions[replica.version];
        assert.notEqual(target.labels.available, 'false', `seed=${seed} step=${step} new replica in unavailable zone`);
        assert.ok(meetsRequirements(target, policy), `seed=${seed} step=${step} new ${replica.version} in zone failing its policy`);
      }

      // Replicas stranded in an unavailable zone are never relocated.
      for (const [id, zoneId] of Object.entries(state.placement)) {
        const z = zones.find((candidate) => candidate.id === zoneId);
        if (!z || z.labels.available !== 'false') continue;
        if (!(id in inc.placement)) continue; // removed is allowed
        assert.equal(inc.placement[id], zoneId, `seed=${seed} step=${step} stranded replica ${id} moved`);
        assert.equal(reb.state.placement[id], zoneId, `seed=${seed} step=${step} stranded replica ${id} moved by repair`);
      }

      state = inc;
    }
  });
}

function describeFailures(checks) {
  return checks.filter((c) => !c.ok).map((c) => `${c.name} ${JSON.stringify(c.detail)}`).join('; ');
}
