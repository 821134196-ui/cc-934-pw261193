import test from 'node:test';
import assert from 'node:assert/strict';

import { runScenario } from '../src/scenario.js';
import { verifyTransition } from '../src/verify.js';
import { computeMetrics } from '../src/metrics.js';
import { reconcile } from '../src/scheduler.js';
import { partitionRollbackScenario, dependencyChurnScenario, zone } from '../src/scenarios.js';

test('partition-recovery interleaved with one rollback passes every step', () => {
  const result = runScenario(partitionRollbackScenario());
  assert.equal(result.passed, true, failingChecks(result));
  assert.equal(result.failedSteps, 0);
});

test('dependency-label churn passes every step', () => {
  const result = runScenario(dependencyChurnScenario());
  assert.equal(result.passed, true, failingChecks(result));
});

test('partition-rollback: stranded replicas never move during the partition', () => {
  const result = runScenario(partitionRollbackScenario());
  const partitionSteps = result.steps.filter((s) => s.id !== 'c-recovers');
  for (const step of partitionSteps) {
    const moved = step.nextState.events.filter((e) => e.kind === 'moved');
    assert.equal(moved.length, 0, `step ${step.id} moved a healthy/stranded replica`);
  }
});

test('partition-rollback: incremental spends zero moves; rebalanced spends the minimum at recovery', () => {
  const result = runScenario(partitionRollbackScenario());
  assert.equal(result.audit.incrementalMovesSpent, 0);
  const recovery = result.steps.find((s) => s.id === 'c-recovers');
  assert.equal(recovery.plans.incremental.moves, 0);
  assert.equal(recovery.plans.rebalanced.state.repairMoves, 1);
  assert.equal(result.audit.minimumSpreadRepairMoves, 1);
});

test('partition-rollback: worst one-zone loss and the step where it occurs', () => {
  const result = runScenario(partitionRollbackScenario());
  const worst = result.audit.worstSingleZoneLoss;
  assert.ok(worst);
  // stable grows to 12 during the c partition, so three zones each absorb 4.
  assert.equal(worst.count, 4);
  assert.equal(worst.version, 'stable');
  // across versions the same zone also carries the surviving canary
  assert.equal(result.audit.worstZoneLossAllVersions.count, 5);
});

test('partition-rollback: one repair move lowers single-zone loss from 4 to 3', () => {
  const result = runScenario(partitionRollbackScenario());
  const recovery = result.steps.find((s) => s.id === 'c-recovers');
  const inc = recovery.plans.incremental.metrics;
  const reb = recovery.plans.rebalanced.metrics;

  assert.deepEqual(inc.zoneTotals, { a: 4, b: 3, c: 2, d: 3 });
  assert.deepEqual(reb.zoneTotals, { a: 3, b: 3, c: 3, d: 3 });
  assert.equal(inc.maxZoneLossAllVersions.count, 4);
  assert.equal(reb.maxZoneLossAllVersions.count, 3);
  assert.equal(recovery.plans.rebalanced.moves - recovery.plans.incremental.moves, 1);
});

test('rollback removes the canary rather than relocating it, even while c is down', () => {
  const result = runScenario(partitionRollbackScenario());
  const rollback = result.steps.find((s) => s.id === 'rollback-in-partition');
  const removedCanaries = rollback.nextState.events.filter((e) => e.kind === 'removed' && e.version === 'canary');
  assert.equal(removedCanaries.length, 4);
  assert.ok(removedCanaries.some((e) => e.from === 'c'), 'the stranded canary should be removed in place');
  assert.equal(rollback.nextState.events.filter((e) => e.kind === 'moved' && e.version === 'canary').length, 0);
  // after rollback only stable replicas remain
  assert.ok(rollback.nextState.replicas.every((r) => r.version === 'stable'));
});

test('the verifier rejects a manual move of a healthy replica under the incremental plan', () => {
  const versions = { stable: { desired: 8, requiredLabels: {} } };
  const zones = [zone('a'), zone('b'), zone('c'), zone('d')];
  const previous = reconcile({ previous: null, zones, versions, now: 0 });

  // Tamper: move one replica from a to b even though a is perfectly usable.
  const tampered = {
    ...previous,
    placement: { ...previous.placement, 'stable-000': 'b' },
    events: [],
  };
  const metrics = computeMetrics(tampered, zones, versions);
  const checks = verifyTransition({
    previous,
    next: tampered,
    zones,
    versions,
    plan: 'incremental',
    unrepairedMetrics: metrics,
    postMetrics: metrics,
    repairMoves: 0,
  });
  const violations = checks.filter((c) => !c.ok).map((c) => c.name);
  assert.ok(
    violations.includes('no-forced-moves-of-healthy-replicas:incremental'),
    `expected a forced-move violation, got ${violations.join(', ')}`,
  );
});

test('the verifier rejects placing a canary into a zone failing the dependency check', () => {
  const versions = { canary: { desired: 2, requiredLabels: { deps: 'ok' } } };
  const zones = [zone('a'), zone('b'), zone('c', { deps: 'bad' }), zone('d')];
  const previous = reconcile({ previous: null, zones, versions, now: 0 });

  const tampered = {
    ...previous,
    placement: { ...previous.placement },
    events: [],
  };
  // Force a canary onto the failing zone while keeping the record count.
  const [firstCanary] = Object.keys(tampered.placement);
  tampered.placement[firstCanary] = 'c';

  const metrics = computeMetrics(tampered, zones, versions);
  const checks = verifyTransition({
    previous,
    next: tampered,
    zones,
    versions,
    plan: 'incremental',
    unrepairedMetrics: metrics,
    postMetrics: metrics,
    repairMoves: 0,
  });
  const violations = checks.filter((c) => !c.ok).map((c) => c.name);
  assert.ok(violations.includes('canary-only-in-passing-zones'), violations.join(', '));
  assert.ok(violations.includes('no-placement-into-unusable-zone'), violations.join(', '));
});

test('the verifier rejects moving a replica out of an unavailable zone', () => {
  const versions = { stable: { desired: 4, requiredLabels: {} } };
  const allUp = [zone('a'), zone('b'), zone('c'), zone('d')];
  const zones = [zone('a'), zone('b'), zone('c', { available: false }), zone('d')];
  const bootstrap = reconcile({ previous: null, zones: allUp, versions, now: 0 });
  const previous = reconcile({ previous: bootstrap, zones, versions, now: 1 });
  const strandedId = Object.entries(previous.placement).find(([, z]) => z === 'c')?.[0];
  assert.ok(strandedId);

  const tampered = {
    ...previous,
    placement: { ...previous.placement, [strandedId]: 'a' },
    events: [],
  };
  const metrics = computeMetrics(tampered, zones, versions);
  const checks = verifyTransition({
    previous,
    next: tampered,
    zones,
    versions,
    plan: 'incremental',
    unrepairedMetrics: metrics,
    postMetrics: metrics,
    repairMoves: 0,
  });
  const violations = checks.filter((c) => !c.ok).map((c) => c.name);
  assert.ok(violations.includes('stranded-replicas-never-moved'), violations.join(', '));
});

function failingChecks(result) {
  return result.steps
    .flatMap((s) => s.checks.filter((c) => !c.ok).map((c) => `${s.id}:${c.name} ${JSON.stringify(c.detail)}`))
    .join('\n');
}
