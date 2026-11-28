import test from 'node:test';
import assert from 'node:assert/strict';

import { planIncremental, planRebalanced, compareRecoveryPlans } from '../src/plans.js';
import { computeMetrics } from '../src/metrics.js';
import { reconcile } from '../src/scheduler.js';
import { zone } from '../src/scenarios.js';

const ZONES = [zone('a'), zone('b'), zone('c'), zone('d')];

function baseline(versions) {
  return reconcile({ previous: null, zones: ZONES, versions, now: 0 });
}

test('the two plans agree when the layout is already spread', () => {
  const versions = {
    stable: { desired: 8, requiredLabels: {} },
    canary: { desired: 4, requiredLabels: { deps: 'ok' } },
  };
  const previous = baseline(versions);
  const cmp = compareRecoveryPlans({ previous, zones: ZONES, versions, now: 1 });

  assert.equal(cmp.incremental.moves, 0);
  assert.equal(cmp.rebalanced.moves, 0);
  assert.equal(cmp.delta.repairMoves, 0);
});

test('incremental keeps new replicas off a recovering zone; rebalanced repairs with the least relocations', () => {
  const base = { stable: { desired: 8, requiredLabels: {} }, canary: { desired: 4, requiredLabels: { deps: 'ok' } } };
  const first = baseline(base);

  // c is unavailable while stable grows: new stable replicas cannot go to c.
  const withoutC = [zone('a'), zone('b'), zone('c', { available: false }), zone('d')];
  const grownVersions = { ...base, stable: { desired: 12, requiredLabels: {} } };
  const partitioned = reconcile({ previous: first, zones: withoutC, versions: grownVersions, now: 1 });

  // c comes back. Incremental leaves a,b,d crowded relative to c; rebalanced fixes it.
  const cmp = compareRecoveryPlans({ previous: partitioned, zones: ZONES, versions: grownVersions, now: 2 });

  assert.equal(cmp.incremental.moves, 0, 'incremental must not relocate existing replicas');
  assert.equal(cmp.incremental.metrics.minimumMovesToRestoreSpread, 1);
  assert.equal(cmp.rebalanced.moves, 1, 'rebalanced does exactly the required relocations');
  assert.equal(cmp.rebalanced.metrics.minimumMovesToRestoreSpread, 0);
  assert.equal(cmp.delta.repairMoves, 1);
  assert.equal(cmp.rebalanced.metrics.perVersion.stable.zoneCounts.c, 3);
});

test('repair moves equal the over-cap excess and each one removes exactly one unit', () => {
  const versions = { stable: { desired: 12, requiredLabels: {} } };
  const previous = baseline({ stable: { desired: 8, requiredLabels: {} } });
  const withoutC = [zone('a'), zone('b'), zone('c', { available: false }), zone('d')];
  const partitioned = reconcile({ previous, zones: withoutC, versions: { stable: { desired: 8, requiredLabels: {} } }, now: 1 });

  // Bring c back with a deliberately skewed layout by scaling while it was away.
  const scaled = reconcile({
    previous: partitioned,
    zones: withoutC,
    versions: { stable: { desired: 12, requiredLabels: {} } },
    now: 2,
  });
  const pre = computeMetrics(scaled, ZONES, versions);

  const inc = planIncremental({ previous: scaled, zones: ZONES, versions, now: 3 });
  const reb = planRebalanced({ previous: scaled, zones: ZONES, versions, now: 3 });

  assert.equal(inc.moves, 0);
  assert.equal(reb.state.repairMoves, pre.minimumMovesToRestoreSpread);
  assert.equal(reb.metrics.minimumMovesToRestoreSpread, 0);
});

test('neither plan touches replicas stranded in an unavailable zone', () => {
  const versions = { stable: { desired: 8, requiredLabels: {} } };
  const first = baseline(versions);
  const withoutC = [zone('a'), zone('b'), zone('c', { available: false }), zone('d')];
  const partitioned = reconcile({ previous: first, zones: withoutC, versions, now: 1 });

  const cmp = compareRecoveryPlans({ previous: partitioned, zones: withoutC, versions, now: 2 });
  for (const [id, z] of Object.entries(partitioned.placement)) {
    if (z !== 'c') continue;
    assert.equal(cmp.incremental.state.placement[id], 'c');
    assert.equal(cmp.rebalanced.state.placement[id], 'c');
  }
  assert.equal(cmp.rebalanced.state.repairMoves, 0);
});

test('rebalanced never moves a canary into a zone that fails the dependency check', () => {
  const versions = { canary: { desired: 4, requiredLabels: { deps: 'ok' } } };
  const previous = baseline(versions);
  // Force an over-cap layout on eligible zones a,b,d by marking c unavailable.
  const withoutC = [zone('a'), zone('b'), zone('c', { available: false }), zone('d')];
  const partitioned = reconcile({ previous, zones: withoutC, versions, now: 1 });

  const zones = [zone('a'), zone('b'), zone('c', { deps: 'bad' }), zone('d')];
  const reb = planRebalanced({ previous: partitioned, zones, versions, now: 2 });
  for (const replica of reb.state.replicas) {
    const target = reb.state.placement[replica.id];
    if (target == null) continue;
    if (target === 'c') {
      // only the pre-existing canary on c may remain, never a new move target
      assert.equal(partitioned.placement[replica.id], 'c');
    }
    assert.notEqual(zones.find((z) => z.id === target)?.labels.deps, 'bad');
  }
});

test('compareRecoveryPlans reports the move budget as the difference between plans', () => {
  const versions = { stable: { desired: 12, requiredLabels: {} } };
  const previous = baseline({ stable: { desired: 8, requiredLabels: {} } });
  const withoutC = [zone('a'), zone('b'), zone('c', { available: false }), zone('d')];
  const scaled = reconcile({ previous, zones: withoutC, versions, now: 1 });
  const cmp = compareRecoveryPlans({ previous: scaled, zones: ZONES, versions, now: 2 });

  assert.equal(cmp.rebalanced.moves - cmp.incremental.moves, cmp.delta.repairMoves);
  assert.equal(cmp.delta.moveBudget, cmp.delta.repairMoves);
  assert.ok(cmp.delta.spreadExcessIncremental >= cmp.delta.spreadExcessRebalanced);
});
