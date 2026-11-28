/**
 * Recovery-plan comparison.
 *
 * Two ways to heal spread after label churn / zone recovery:
 *
 *   A. `incremental` — constrain NEW replicas only. Existing replicas are never
 *      moved for spread. This is the default: it produces the least disruption,
 *      but if a zone was partitioned while others absorbed new replicas, the
 *      returned zone can be over the cap and one-zone loss can be higher.
 *
 *   B. `rebalanced` — A plus the minimum number of relocations of OLD replicas
 *      needed to bring every version back under its per-zone cap. Only healthy
 *      replicas in available, dependency-passing zones are eligible; stranded
 *      replicas (temporarily unavailable zones) are never touched.
 *
 * Both plans share the same reconcile pass, so their difference is exactly the
 * set of repair moves. `minimumMovesToRestoreSpread` is a lower bound: it is the
 * total over-cap excess, and the greedy repair reaches that bound whenever the
 * free capacity sits in eligible zones.
 */

import { computeMetrics } from './metrics.js';
import {
  groupReplicasByVersion,
  isAvailable,
  meetsRequirements,
  perZoneCap,
  placingZones,
  zoneMap,
} from './model.js';
import { EventKind, reconcile } from './scheduler.js';

function summarize(state, zones, versions) {
  const metrics = computeMetrics(state, zones, versions);
  return {
    state,
    metrics,
    moves: state.moves,
    creations: state.creations,
    counters: state.counters,
  };
}

export function planIncremental(input) {
  return summarize(reconcile(input), input.zones, input.versions);
}

export function planRebalanced(input) {
  const base = reconcile(input);
  const repaired = repairSpread(base, input.zones, input.versions);
  return summarize(repaired, input.zones, input.versions);
}

/**
 * Move the minimum number of replicas from over-cap zones to under-cap ones.
 * Returns a new state (base is not mutated) with the repair moves appended to
 * `moves` and `events`.
 */
export function repairSpread(baseState, zones, versions) {
  const zMap = zoneMap(zones);
  const replicas = baseState.replicas.map((r) => ({ ...r }));
  const placement = { ...baseState.placement };
  const events = [...baseState.events];
  const counters = { ...baseState.counters };
  let repairMoves = 0;

  const groups = groupReplicasByVersion(replicas);
  for (const versionName of Object.keys(versions).sort()) {
    const policy = versions[versionName];
    const eligible = placingZones(zones, policy);
    if (eligible.length === 0) continue;
    const eligibleIds = new Set(eligible.map((z) => z.id));

    // Only replicas that are safe to move: available, requirement-passing zones.
    const movable = [];
    const counts = new Map();
    // Seed every eligible zone so empty ones count as under-cap destinations.
    for (const zone of eligible) counts.set(zone.id, 0);
    let stranded = 0;
    for (const replica of groups.get(versionName) ?? []) {
      const zoneId = placement[replica.id];
      const zone = zoneId == null ? undefined : zMap.get(zoneId);
      if (!zone) continue;
      counts.set(zoneId, (counts.get(zoneId) ?? 0) + 1);
      if (!isAvailable(zone)) {
        stranded += 1;
        continue;
      }
      if (eligibleIds.has(zoneId) && meetsRequirements(zone, policy)) {
        movable.push(replica);
      }
    }
    const target = Math.max(0, policy.desired - stranded);
    const cap = perZoneCap(target, eligible.length);
    if (!Number.isFinite(cap)) continue;

    // Newest replicas move first: long-lived identities stay stable.
    movable.sort((a, b) => b.createdAt - a.createdAt || b.id.localeCompare(a.id));

    for (;;) {
      const overZones = [...counts.entries()]
        .filter(([zoneId, count]) => eligibleIds.has(zoneId) && count > cap)
        .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]));
      if (overZones.length === 0) break;
      const [fromZone] = overZones[0];

      const underZones = [...counts.entries()]
        .filter(([zoneId, count]) => eligibleIds.has(zoneId) && count < cap)
        .sort((a, b) => a[1] - b[1] || a[0].localeCompare(b[0]));
      if (underZones.length === 0) break; // no eligible slot; leave the excess visible

      const victim = movable.find((r) => placement[r.id] === fromZone);
      if (!victim) break; // only stranded replicas live there; do not move them

      const toZone = underZones[0][0];
      placement[victim.id] = toZone;
      counts.set(fromZone, counts.get(fromZone) - 1);
      counts.set(toZone, (counts.get(toZone) ?? 0) + 1);
      counters[EventKind.MOVED_SPREAD] += 1;
      events.push({
        kind: EventKind.MOVED_SPREAD,
        replicaId: victim.id,
        version: versionName,
        from: fromZone,
        to: toZone,
        reason: 'spread-repair',
      });
      repairMoves += 1;
    }
  }

  return {
    ...baseState,
    replicas,
    placement,
    events,
    counters,
    moves: baseState.moves + repairMoves,
    repairMoves,
  };
}

/**
 * Run both plans against the same input and report them side by side.
 */
export function compareRecoveryPlans(input) {
  const incremental = planIncremental(input);
  const rebalanced = planRebalanced(input);
  return {
    incremental,
    rebalanced,
    delta: {
      repairMoves: rebalanced.state.repairMoves ?? 0,
      moveBudget: rebalanced.moves - incremental.moves,
      maxLossIncremental: incremental.metrics.maxSingleZoneLoss,
      maxLossRebalanced: rebalanced.metrics.maxSingleZoneLoss,
      spreadExcessIncremental: incremental.metrics.minimumMovesToRestoreSpread,
      spreadExcessRebalanced: rebalanced.metrics.minimumMovesToRestoreSpread,
    },
  };
}
