/**
 * Scenario runner: turns a timeline of label/zone events into a series of
 * scheduler decisions, verifies every step, and audits the invariants the task
 * asks about:
 *
 *   - the worst single-zone loss at every step of the timeline;
 *   - how many relocations each recovery plan needs;
 *   - whether replicas in unavailable zones were left alone.
 */

import { computeMetrics } from './metrics.js';
import { compareRecoveryPlans } from './plans.js';
import { allPassed, verifyPlanPair, verifyTransition } from './verify.js';

/**
 * @typedef {{
 *   id: string,
 *   note?: string,
 *   zones: Zone[],            // full zone state for this step
 *   versions: Record<string, VersionPolicy>,
 *   policies?: { rebalance?: boolean },  // force a rebalanced plan for this step
 * }} Step
 */

/**
 * @param {{
 *   initial?: { replicas: Replica[], placement: Placement },
 *   steps: Step[],
 *   idFactory?: Function,
 * }} scenario
 */
export function runScenario(scenario) {
  let state = scenario.initial ?? { replicas: [], placement: {} };
  const steps = [];
  let failures = 0;

  for (let i = 0; i < scenario.steps.length; i += 1) {
    const step = scenario.steps[i];
    const preMetrics = computeMetrics(state, step.zones, step.versions);
    const plans = compareRecoveryPlans({
      previous: state,
      zones: step.zones,
      versions: step.versions,
      now: i,
      idFactory: scenario.idFactory,
    });

    const chosen =
      step.policies?.rebalance === true || step.policies?.rebalance === false
        ? step.policies.rebalance
          ? plans.rebalanced
          : plans.incremental
        : plans.incremental;

    const planName = step.policies?.rebalance ? 'rebalanced' : 'incremental';
    const checks = [];
    checks.push(...verifyTransition({
      previous: i === 0 ? null : state,
      next: chosen.state,
      zones: step.zones,
      versions: step.versions,
      plan: planName,
      unrepairedMetrics: plans.incremental.metrics,
      postMetrics: chosen.metrics,
      repairMoves: chosen.state.repairMoves ?? 0,
    }));
    checks.push(...verifyPlanPair(plans.incremental, plans.rebalanced));

    const passed = allPassed(checks);
    if (!passed) failures += 1;

    steps.push({
      index: i,
      id: step.id,
      note: step.note ?? null,
      zones: step.zones,
      versions: step.versions,
      plan: planName,
      state,
      nextState: chosen.state,
      preMetrics,
      metrics: chosen.metrics,
      plans: { incremental: plans.incremental, rebalanced: plans.rebalanced },
      delta: plans.delta,
      checks,
      passed,
    });
    state = chosen.state;
  }

  return {
    steps,
    finalState: state,
    finalMetrics: computeMetrics(state, scenario.steps.at(-1)?.zones ?? [], scenario.steps.at(-1)?.versions ?? {}),
    audit: auditTimeline(steps),
    failedSteps: failures,
    passed: failures === 0,
  };
}

/**
 * Scenario-level answers to the two questions the task asks:
 *
 *  - `worstSingleZoneLoss`: the single largest one-zone loss across all steps,
 *    with the step where it happened. Both the all-zones and available-zones
 *    variants are reported, and each is reported two ways: `worstByCount` (raw
 *    replicas lost) and `worstByFraction` (share of a version lost).
 *  - `minimumSpreadRepairMoves`: the least number of relocations that restores
 *    the spread cap, summed over the steps; plus what each plan actually spent.
 */
function auditTimeline(steps) {
  let worst = null; // all zones, most replicas
  let worstFraction = null; // all zones, largest share of a version
  let worstAvailable = null; // available zones, most replicas
  let worstAvailableFraction = null;
  let worstZoneTotal = null; // all versions combined in one zone
  const perStep = [];
  let reportedMinimumMoves = 0; // sum of over-cap excess that a repair would need
  let incrementalMovesSpent = 0;
  let rebalancedMovesSpent = 0;
  let strandedEver = 0;

  for (const step of steps) {
    const m = step.metrics;
    const cand = m.maxSingleZoneLoss ? { ...m.maxSingleZoneLoss, step: step.id } : null;
    if (cand) {
      if (worstBy(cand, worst, byCountThenShare) > 0) worst = cand;
      if (worstBy(cand, worstFraction, byShareThenCount) > 0) worstFraction = cand;
    }
    const candAvail = m.maxAvailableSingleZoneLoss
      ? { ...m.maxAvailableSingleZoneLoss, step: step.id }
      : null;
    if (candAvail) {
      if (worstBy(candAvail, worstAvailable, byCountThenShare) > 0) worstAvailable = candAvail;
      if (worstBy(candAvail, worstAvailableFraction, byShareThenCount) > 0) {
        worstAvailableFraction = candAvail;
      }
    }

    const inc = step.plans.incremental;
    const reb = step.plans.rebalanced;
    const zoneTotalCand = m.maxZoneLossAllVersions?.count
      ? { ...m.maxZoneLossAllVersions, step: step.id }
      : null;
    if (zoneTotalCand && (worstZoneTotal == null || byCountThenShare(zoneTotalCand, worstZoneTotal) > 0 || (zoneTotalCand.count === worstZoneTotal.count && zoneTotalCand.step < worstZoneTotal.step))) {
      worstZoneTotal = zoneTotalCand;
    }
    perStep.push({
      step: step.id,
      maxSingleZoneLoss: m.maxSingleZoneLoss,
      maxAvailableSingleZoneLoss: m.maxAvailableSingleZoneLoss,
      maxZoneLossAllVersions: m.maxZoneLossAllVersions,
      incrementalPlan: {
        moves: inc.moves,
        zoneTotals: inc.metrics.zoneTotals,
        maxZoneLossAllVersions: inc.metrics.maxZoneLossAllVersions,
        maxSingleZoneLoss: inc.metrics.maxSingleZoneLoss,
      },
      rebalancedPlan: {
        moves: reb.moves,
        zoneTotals: reb.metrics.zoneTotals,
        maxZoneLossAllVersions: reb.metrics.maxZoneLossAllVersions,
        maxSingleZoneLoss: reb.metrics.maxSingleZoneLoss,
      },
      stranded: m.strandedReplicas,
      incrementalMoves: inc.moves,
      rebalancedMoves: reb.moves,
      repairMoves: reb.state.repairMoves ?? 0,
      excess: m.minimumMovesToRestoreSpread,
    });
    reportedMinimumMoves += reb.state.repairMoves ?? 0;
    incrementalMovesSpent += inc.moves;
    rebalancedMovesSpent += reb.moves;
    strandedEver = Math.max(strandedEver, m.strandedReplicas);
  }

  return {
    worstSingleZoneLoss: worst,
    worstSingleZoneLossShare: worstFraction,
    worstAvailableSingleZoneLoss: worstAvailable,
    worstAvailableSingleZoneLossShare: worstAvailableFraction,
    worstZoneLossAllVersions: worstZoneTotal,
    maxStrandedReplicas: strandedEver,
    // Relocations actually performed by each plan, summed over the timeline.
    // "Incremental" is the no-move baseline; "rebalanced" adds spread repairs.
    incrementalMovesSpent,
    rebalancedMovesSpent,
    // The least relocations that would restore every step's spread cap.
    minimumSpreadRepairMoves: reportedMinimumMoves,
    totalMovesToKeepSpreadAtEveryStep: incrementalMovesSpent + reportedMinimumMoves,
    perStep,
  };
}

/** Positive when `a` is strictly worse than `b` under `compare`. */
function worstBy(a, b, compare) {
  if (b == null) return 1;
  const d = compare(a, b);
  if (d !== 0) return d;
  return a.step < b.step ? 1 : -1; // earliest occurrence wins ties
}

function byCountThenShare(a, b) {
  return a.count - b.count || a.fraction - b.fraction;
}

function byShareThenCount(a, b) {
  return a.fraction - b.fraction || a.count - b.count;
}

/**
 * Run a single scheduler step (incremental plan).
 */
export function applyStep(previous, step, now) {
  return compareRecoveryPlans({ previous, zones: step.zones, versions: step.versions, now }).incremental;
}

/**
 * Human-readable audit table for a completed scenario.
 */
export function formatAudit(result) {
  const lines = [];
  for (const step of result.steps) {
    const v = step.metrics;
    const inc = step.plans.incremental;
    const reb = step.plans.rebalanced;
    const lossText = v.maxSingleZoneLoss
      ? `${v.maxSingleZoneLoss.version}/${v.maxSingleZoneLoss.zone} ${v.maxSingleZoneLoss.count} (${(v.maxSingleZoneLoss.fraction * 100).toFixed(0)}%)`
      : 'n/a';
    lines.push(
      [
        `step ${String(step.index).padStart(2, '0')}`,
        step.id.padEnd(18),
        `plan=${step.plan}`,
        `maxLoss=${lossText}`,
        `incMoves=${inc.moves}`,
        `rebMoves=${reb.moves}`,
        `excess=${v.minimumMovesToRestoreSpread}`,
        `stranded=${v.strandedReplicas}`,
        step.passed ? 'PASS' : 'FAIL',
      ].join('  '),
    );
  }
  return lines.join('\n');
}
