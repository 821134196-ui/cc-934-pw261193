/**
 * Invariant checks applied to every transition produced by the scheduler.
 *
 * The checks encode the operating contract:
 *
 *  - canary (any version with requiredLabels) is only ever *placed* into zones
 *    that pass the dependency check, and never remains serving in an available
 *    zone that fails it;
 *  - a temporarily unavailable zone strands its replicas; incremental planning
 *    does not move them, and rebalanced planning never touches them;
 *  - the incremental plan performs no spread-repair moves at all;
 *  - the rebalanced plan adds exactly the over-cap excess in relocations, which
 *    is also the lower bound on moves needed to restore the spread cap.
 */

import {
  isAvailable,
  meetsRequirements,
  perZoneCap,
  placingZones,
  zoneMap,
} from './model.js';
import { EventKind } from './scheduler.js';

function check(name, ok, detail) {
  return { name, ok: Boolean(ok), detail };
}

function indexById(replicas) {
  const map = new Map();
  for (const replica of replicas) map.set(replica.id, replica);
  return map;
}

/**
 * @param {{
 *   previous: { replicas: Replica[], placement: Placement } | null,
 *   next: { replicas: Replica[], placement: Placement, events: object[] },
 *   zones: Zone[],
 *   versions: Record<string, VersionPolicy>,
 *   plan: 'incremental'|'rebalanced',
 *   unrepairedMetrics: object,  // metrics of the incremental (unrepaired) result
 *   postMetrics: object,
 *   repairMoves: number,
 *   allowBlockedRepair?: boolean,
 * }} args
 */
export function verifyTransition(args) {
  const { previous, next, zones, versions, plan, unrepairedMetrics, postMetrics, repairMoves } = args;
  const zMap = zoneMap(zones);
  const checks = [];
  const prevPlacement = previous?.placement ?? {};
  const prevReplicas = indexById(previous?.replicas ?? []);
  const nextReplicas = indexById(next.replicas);

  // ---- Structural: placements reference real zones, ids are unique, counts sane.
  const ids = new Set();
  let duplicates = 0;
  for (const replica of next.replicas) {
    if (ids.has(replica.id)) duplicates += 1;
    ids.add(replica.id);
  }
  checks.push(check('unique-replica-ids', duplicates === 0, { duplicates }));

  const missingZones = [];
  for (const [replicaId, zoneId] of Object.entries(next.placement)) {
    if (!zMap.has(zoneId)) missingZones.push({ replicaId, zoneId });
  }
  checks.push(check('placements-reference-live-zones', missingZones.length === 0, { missingZones }));

  for (const versionName of Object.keys(versions)) {
    const policy = versions[versionName];
    const all = next.replicas.filter((r) => r.version === versionName);
    const placed = all.filter((r) => next.placement[r.id] != null);
    checks.push(
      check(`count-within-desired:${versionName}`, all.length <= policy.desired, {
        replicas: all.length,
        desired: policy.desired,
      }),
    );
    checks.push(
      check(`placed-within-desired:${versionName}`, placed.length <= policy.desired, {
        placed: placed.length,
        desired: policy.desired,
      }),
    );
  }

  // ---- Safety: no placement into a zone that is unavailable or fails deps.
  const badTargets = [];
  for (const replica of next.replicas) {
    const zoneId = next.placement[replica.id];
    if (zoneId == null) continue;
    const zone = zMap.get(zoneId);
    if (!isAvailable(zone)) {
      // Only allowed if the replica was already there (stranded), not as a target.
      const wasThere = prevPlacement[replica.id] === zoneId;
      if (!wasThere) badTargets.push({ replicaId: replica.id, zoneId, reason: 'unavailable' });
      continue;
    }
    if (!meetsRequirements(zone, versions[replica.version])) {
      badTargets.push({ replicaId: replica.id, zoneId, reason: 'fails-required-labels' });
    }
  }
  checks.push(check('no-placement-into-unusable-zone', badTargets.length === 0, { badTargets }));

  // ---- Safety: canary never *serves* from an available zone failing deps.
  const unsafeCanaries = [];
  for (const [versionName, policy] of Object.entries(versions)) {
    if (Object.keys(policy.requiredLabels ?? {}).length === 0) continue;
    for (const replica of next.replicas) {
      if (replica.version !== versionName) continue;
      const zoneId = next.placement[replica.id];
      if (zoneId == null) continue;
      const zone = zMap.get(zoneId);
      if (isAvailable(zone) && !meetsRequirements(zone, policy)) {
        unsafeCanaries.push({ replicaId: replica.id, zoneId });
      }
    }
  }
  checks.push(check('canary-only-in-passing-zones', unsafeCanaries.length === 0, { unsafeCanaries }));

  // ---- No-move rule for replicas in usable zones (incremental), and for
  //      unavailable zones (both plans).
  const unauthorisedMoves = [];
  const strandedMoves = [];
  for (const [replicaId, prevZoneId] of Object.entries(prevPlacement)) {
    if (!nextReplicas.has(replicaId)) continue; // removed or retired
    const nextZoneId = next.placement[replicaId];
    if (nextZoneId === prevZoneId) continue;
    const prevZone = zMap.get(prevZoneId);
    if (!prevZone) continue; // zone itself disappeared: relocation is forced
    if (!isAvailable(prevZone)) {
      strandedMoves.push({ replicaId, from: prevZoneId, to: nextZoneId });
      continue;
    }
    if (!meetsRequirements(prevZone, versions[nextReplicas.get(replicaId).version])) {
      continue; // mandatory relocation out of a zone that stopped passing deps
    }
    if (plan === 'incremental') {
      unauthorisedMoves.push({ replicaId, from: prevZoneId, to: nextZoneId });
    }
  }
  checks.push(check('no-forced-moves-of-healthy-replicas:incremental', plan !== 'incremental' || unauthorisedMoves.length === 0, { moves: unauthorisedMoves }));
  checks.push(check('stranded-replicas-never-moved', strandedMoves.length === 0, { moves: strandedMoves }));

  // ---- Event accounting.
  const movedSpread = next.events.filter((e) => e.kind === EventKind.MOVED_SPREAD).length;
  if (plan === 'incremental') {
    checks.push(check('incremental-has-no-spread-moves', movedSpread === 0, { movedSpread }));
  } else {
    checks.push(check('repair-move-count-matches-events', movedSpread === repairMoves, { movedSpread, repairMoves }));
  }

  // ---- Spread restoration / lower-bound accounting for the rebalanced plan.
  if (plan === 'rebalanced') {
    const preExcess = unrepairedMetrics.minimumMovesToRestoreSpread;
    const postExcess = postMetrics.minimumMovesToRestoreSpread;
    checks.push(
      check('repair-count-equals-over-cap-excess', repairMoves === preExcess, { repairMoves, preExcess }),
    );
    checks.push(
      check('each-repair-removes-one-unit-of-excess', postExcess === preExcess - repairMoves, {
        preExcess,
        repairMoves,
        postExcess,
      }),
    );
    if (!args.allowBlockedRepair) {
      checks.push(check('spread-restored', postExcess === 0, { postExcess }));
    }
  }

  // ---- Per-version canary gate: eligible zones used by a version are all passing.
  for (const [versionName, policy] of Object.entries(versions)) {
    const eligibleIds = new Set(placingZones(zones, policy).map((z) => z.id));
    const illegal = [];
    for (const replica of next.replicas) {
      if (replica.version !== versionName) continue;
      const zoneId = next.placement[replica.id];
      if (zoneId == null) continue;
      const zone = zMap.get(zoneId);
      if (isAvailable(zone) && meetsRequirements(zone, policy) && !eligibleIds.has(zoneId)) {
        illegal.push({ replicaId: replica.id, zoneId });
      }
    }
    checks.push(check(`placement-target-is-eligible:${versionName}`, illegal.length === 0, { illegal }));
  }

  return checks;
}

/**
 * Cross-plan checks: same input, so the difference must be exactly the repair.
 */
export function verifyPlanPair(incremental, rebalanced) {
  const checks = [];
  const repairMoves = rebalanced.state.repairMoves ?? 0;
  checks.push(
    check('plans-share-base-diff', rebalanced.moves === incremental.moves + repairMoves, {
      incrementalMoves: incremental.moves,
      repairMoves,
      rebalancedMoves: rebalanced.moves,
    }),
  );
  checks.push(
    check('repair-equals-unrepaired-excess', repairMoves === incremental.metrics.minimumMovesToRestoreSpread, {
      repairMoves,
      excess: incremental.metrics.minimumMovesToRestoreSpread,
    }),
  );
  checks.push(
    check('incremental-creations-match', incremental.creations === rebalanced.creations, {
      incremental: incremental.creations,
      rebalanced: rebalanced.creations,
    }),
  );
  // Rebalanced never creates extra replicas just to spread them: it relocates.
  checks.push(
    check('rebalanced-never-loses-safety', rebalanced.metrics.unsafeReplicas === incremental.metrics.unsafeReplicas, {
      incremental: incremental.metrics.unsafeReplicas,
      rebalanced: rebalanced.metrics.unsafeReplicas,
    }),
  );
  return checks;
}

export function allPassed(checks) {
  return checks.every((c) => c.ok);
}

/**
 * The ideal one-zone-loss bound for a version: with d replicas evenly spread over
 * m eligible zones the worst zone holds ceil(d/m).
 */
export function idealLossBound(versions, zones) {
  const out = {};
  for (const [name, policy] of Object.entries(versions)) {
    const m = placingZones(zones, policy).length;
    out[name] = m === 0 ? null : perZoneCap(policy.desired, m);
  }
  return out;
}
