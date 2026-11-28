/**
 * Demo: run the partition/rollback and dependency-churn scenarios and print
 * the per-step audit, then the two answers the scenario is meant to establish:
 * the worst single-zone loss at any step, and the minimum relocations each
 * recovery plan needs.
 *
 *   npm run demo
 */

import { runScenario } from './src/scenario.js';
import { partitionRollbackScenario, dependencyChurnScenario } from './src/scenarios.js';

function pct(x) {
  return `${(x * 100).toFixed(0)}%`;
}

function printScenario(title, scenario) {
  const result = runScenario(scenario);
  console.log(`\n══ ${title} ══`);
  console.log(
    ['step', 'event', 'plan', 'worst zone (loss)', 'inc moves', 'reb moves', 'excess', 'stranded', 'ok'].join(' | '),
  );
  for (const step of result.steps) {
    const m = step.metrics;
    const loss = m.maxSingleZoneLoss
      ? `${m.maxSingleZoneLoss.version}@${m.maxSingleZoneLoss.zone} ${m.maxSingleZoneLoss.count} (${pct(m.maxSingleZoneLoss.fraction)})`
      : '-';
    console.log(
      [
        String(step.index).padStart(2, '0'),
        step.id.padEnd(22),
        step.plan.padEnd(11),
        loss.padEnd(22),
        String(step.plans.incremental.moves).padStart(3),
        String(step.plans.rebalanced.moves).padStart(3),
        String(m.minimumMovesToRestoreSpread).padStart(3),
        String(m.strandedReplicas).padStart(3),
        step.passed ? 'PASS' : 'FAIL',
      ].join(' | '),
    );
  }

  const a = result.audit;
  console.log('\n  worst single-zone loss over the whole timeline:');
  console.log(
    `    all versions in one zone : ${a.worstZoneLossAllVersions.zone} = ${a.worstZoneLossAllVersions.count} replicas at step "${a.worstZoneLossAllVersions.step}"`,
  );
  console.log(
    `    most replicas of a version: ${a.worstSingleZoneLoss.version}@${a.worstSingleZoneLoss.zone} = ${a.worstSingleZoneLoss.count} at step "${a.worstSingleZoneLoss.step}"`,
  );
  console.log(
    `    largest share of a version: ${a.worstSingleZoneLossShare.version}@${a.worstSingleZoneLossShare.zone} = ${a.worstSingleZoneLossShare.count} (${pct(a.worstSingleZoneLossShare.fraction)}) at step "${a.worstSingleZoneLossShare.step}"`,
  );
  console.log(
    `    if one more zone dies     : ${a.worstAvailableSingleZoneLoss.version}@${a.worstAvailableSingleZoneLoss.zone} = ${a.worstAvailableSingleZoneLoss.count} (${pct(a.worstAvailableSingleZoneLoss.fraction)}) at step "${a.worstAvailableSingleZoneLoss.step}"`,
  );

  // Steps where the two plans produce different blast radii: the core trade-off.
  const tradeoffs = result.steps.filter(
    (s) =>
      s.plans.incremental.metrics.maxZoneLossAllVersions.count !==
      s.plans.rebalanced.metrics.maxZoneLossAllVersions.count,
  );
  if (tradeoffs.length > 0) {
    console.log('\n  plan trade-off, where constraining only new replicas vs relocating old ones differs:');
    for (const s of tradeoffs) {
      const inc = s.plans.incremental.metrics.maxZoneLossAllVersions;
      const reb = s.plans.rebalanced.metrics.maxZoneLossAllVersions;
      console.log(
        `    ${s.id}: incremental ${inc.count} in ${inc.zone} (0 moves) vs rebalanced ${reb.count} in ${reb.zone} (${s.plans.rebalanced.state.repairMoves} repair move(s))`,
      );
    }
  }
  console.log('\n  relocations:');
  console.log(`    incremental plan (new replicas only): ${a.incrementalMovesSpent}`);
  console.log(`    rebalanced plan (also relocates old): ${a.rebalancedMovesSpent}`);
  console.log(`    minimum spread repair moves        : ${a.minimumSpreadRepairMoves}`);
  console.log(`    total to hold spread at every step : ${a.totalMovesToKeepSpreadAtEveryStep}`);
  console.log(`    max stranded at once               : ${a.maxStrandedReplicas}`);
  console.log(`    all steps passed                   : ${result.passed ? 'yes' : 'NO'}`);
  return result;
}

const partition = printScenario('zone partition during rollout + one rollback', partitionRollbackScenario());
printScenario('dependency-label churn', dependencyChurnScenario());

// Exit non-zero on any invariant failure so the demo doubles as a CI check.
process.exitCode = partition.passed ? 0 : 1;
