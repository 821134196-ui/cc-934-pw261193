import test from 'node:test';
import assert from 'node:assert/strict';

import { reconcile } from '../src/scheduler.js';
import { computeMetrics } from '../src/metrics.js';
import { zone } from '../src/scenarios.js';

const ZONES = [zone('a'), zone('b'), zone('c'), zone('d')];

function spread(versions, zones = ZONES, previous = null, now = 0) {
  return reconcile({ previous, zones, versions, now });
}

test('bootstrap spreads each version and respects the per-zone cap', () => {
  const versions = {
    stable: { desired: 8, requiredLabels: {} },
    canary: { desired: 4, requiredLabels: { deps: 'ok' } },
  };
  const state = spread(versions);
  const metrics = computeMetrics(state, ZONES, versions);

  assert.equal(metrics.perVersion.stable.zoneCounts.a, 2);
  assert.equal(metrics.perVersion.stable.zoneCounts.b, 2);
  assert.equal(metrics.perVersion.canary.zoneCounts.a, 1);
  assert.equal(metrics.perVersion.canary.zoneCounts.d, 1);
  assert.equal(metrics.perVersion.stable.excess, 0);
  assert.equal(metrics.perVersion.canary.excess, 0);
  assert.deepEqual(metrics.maxSingleZoneLoss, { version: 'stable', zone: 'a', count: 2, fraction: 0.25 });
});

test('canary is only placed into zones that pass the dependency check', () => {
  const zones = [zone('a', { deps: 'bad' }), zone('b'), zone('c'), zone('d', { deps: 'bad' })];
  const versions = { canary: { desired: 2, requiredLabels: { deps: 'ok' } } };
  const state = spread(versions, zones);

  for (const [replicaId, zoneId] of Object.entries(state.placement)) {
    assert.ok(['b', 'c'].includes(zoneId), `${replicaId} landed in ineligible zone ${zoneId}`);
  }
  assert.equal(state.counters.placed, 2);
});

test('canary is not placed at all when no zone passes the dependency check', () => {
  const zones = [zone('a', { deps: 'bad' }), zone('b', { deps: 'bad' })];
  const versions = { canary: { desired: 2, requiredLabels: { deps: 'ok' } } };
  const state = spread(versions, zones);
  assert.equal(Object.keys(state.placement).length, 0);
  assert.equal(state.counters.unsafe, 2);
  assert.equal(computeMetrics(state, zones, versions).perVersion.canary.missing, 2);
});

test('dependency label flip forces canary relocation but leaves stable replicas', () => {
  const versions = {
    stable: { desired: 8, requiredLabels: {} },
    canary: { desired: 4, requiredLabels: { deps: 'ok' } },
  };
  const first = spread(versions);
  const canaryOnD = Object.entries(first.placement).find(([id, z]) => id.startsWith('canary') && z === 'd');
  assert.ok(canaryOnD, 'expected a canary on d in the baseline');

  const zones = [zone('a'), zone('b'), zone('c'), zone('d', { deps: 'bad' })];
  const next = spread(versions, zones, first, 1);

  const stableMoves = next.events.filter((e) => e.kind === 'moved' && e.version === 'stable');
  const canaryMoves = next.events.filter((e) => e.kind === 'moved' && e.version === 'canary');
  assert.equal(stableMoves.length, 0);
  assert.equal(canaryMoves.length, 1);
  assert.notEqual(next.placement[canaryOnD[0]], 'd', 'canary must leave the failing zone');
  assert.equal(next.moves, 1);

  // stable replicas are still exactly where they were
  for (const [id, z] of Object.entries(first.placement)) {
    if (id.startsWith('stable')) assert.equal(next.placement[id], z);
  }
});

test('temporarily unavailable zone strands replicas and never moves them', () => {
  const versions = {
    stable: { desired: 8, requiredLabels: {} },
    canary: { desired: 4, requiredLabels: { deps: 'ok' } },
  };
  const first = spread(versions);
  const zones = [zone('a'), zone('b'), zone('c', { available: false }), zone('d')];
  const next = spread(versions, zones, first, 1);

  const before = Object.entries(first.placement).filter(([, z]) => z === 'c').map(([id]) => id);
  assert.equal(before.length, 3); // two stable + one canary
  for (const id of before) assert.equal(next.placement[id], 'c');
  assert.equal(next.counters.stranded, 3);
  assert.equal(next.moves, 0);
  assert.equal(next.creations, 0);
  assert.equal(next.counters.removed, 0);
});

test('scaling during a partition only adds replicas to available eligible zones', () => {
  const base = { stable: { desired: 8, requiredLabels: {} }, canary: { desired: 4, requiredLabels: { deps: 'ok' } } };
  const first = spread(base);
  const zones = [zone('a'), zone('b'), zone('c', { available: false }), zone('d')];
  const partitioned = spread(base, zones, first, 1);

  const grown = { ...base, stable: { desired: 12, requiredLabels: {} } };
  const next = spread(grown, zones, partitioned, 2);

  assert.equal(next.creations, 4);
  for (const replica of next.replicas) {
    if (replica.createdAt !== 2) continue;
    assert.notEqual(next.placement[replica.id], 'c', 'a new replica landed in the unavailable zone');
  }
  // per-zone cap is computed from desired minus stranded: (12-2)/3 => 4
  assert.equal(computeMetrics(next, zones, grown).perVersion.stable.cap, 4);
});

test('shrinking releases stranded replicas before healthy ones', () => {
  const base = { stable: { desired: 8, requiredLabels: {} } };
  const first = spread(base);
  const zones = [zone('a'), zone('b'), zone('c', { available: false }), zone('d')];
  const partitioned = spread(base, zones, first, 1);
  const cReplicas = Object.entries(partitioned.placement).filter(([, z]) => z === 'c').map(([id]) => id);
  assert.equal(cReplicas.length, 2);

  const next = spread({ stable: { desired: 6, requiredLabels: {} } }, zones, partitioned, 2);
  const removed = next.events.filter((e) => e.kind === 'removed');
  assert.equal(removed.length, 2);
  assert.deepEqual(
    removed.map((e) => e.replicaId).sort(),
    [...cReplicas].sort(),
    'the removed replicas should be exactly the stranded ones',
  );
  assert.equal(next.counters.stranded, 0);
});

test('reconciling an unchanged input is a no-op', () => {
  const versions = {
    stable: { desired: 8, requiredLabels: {} },
    canary: { desired: 4, requiredLabels: { deps: 'ok' } },
  };
  const first = spread(versions);
  const second = spread(versions, ZONES, first, 1);
  assert.equal(second.moves, 0);
  assert.equal(second.creations, 0);
  assert.equal(second.counters.removed, 0);
  assert.deepEqual(second.placement, first.placement);
});

test('replica ids stay unique and monotonic across generations', () => {
  const versions = { stable: { desired: 4, requiredLabels: {} } };
  const first = spread(versions);
  const grown = spread({ stable: { desired: 8, requiredLabels: {} } }, ZONES, first, 1);
  const ids = grown.replicas.map((r) => r.id);
  assert.equal(new Set(ids).size, ids.length);
  assert.equal(ids.length, 8);
  const created = grown.replicas.filter((r) => r.createdAt === 1).map((r) => r.id);
  const oldIds = new Set(first.replicas.map((r) => r.id));
  for (const id of created) assert.ok(!oldIds.has(id));
});
