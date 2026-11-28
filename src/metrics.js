/**
 * Metrics over a scheduler state.
 *
 * Two different "spread" questions are reported:
 *
 *  - `loss`: the blast radius of losing ONE zone entirely. This counts every
 *    replica in the zone. Two figures are given: over all zones, and over zones
 *    that are currently available. The latter answers "if one more zone dies",
 *    which is the resilience question a partition already consumed part of.
 *  - `excess` / `minimumMovesToRestoreSpread`: how far the *rebalanceable* zones
 *    are from the spread cap. Stranded zones are excluded from both the count
 *    and the target, because the no-move rule forbids relocating their replicas.
 *
 * Spread cap with stranded replicas: if `s` of `desired` replicas are parked in
 * temporarily unavailable zones, only `desired - s` replicas compete for the
 * `m` eligible zones, so the cap is ceil((desired - s) / m). This is what makes
 * "top up new replicas during a partition" legal without triggering churn.
 */

import {
  groupReplicasByVersion,
  isAvailable,
  lossStats,
  meetsRequirements,
  perZoneCap,
  placingZones,
  zoneCounts,
  zoneMap,
} from './model.js';

function normalizePolicy(policy) {
  return {
    desired: Math.max(0, Math.floor(policy?.desired ?? 0)),
    requiredLabels: policy?.requiredLabels ?? {},
  };
}

/** Target count that eligible zones must absorb, and the cap that follows. */
export function spreadTarget(desired, stranded, eligibleCount) {
  const target = Math.max(0, desired - stranded);
  return { target, cap: eligibleCount > 0 ? perZoneCap(target, eligibleCount) : null };
}

/**
 * @returns {{
 *   perVersion: Record<string, object>,
 *   maxSingleZoneLoss: { version: string, zone: string|null, count: number, fraction: number }|null,
 *   maxAvailableSingleZoneLoss: { version: string, zone: string|null, count: number, fraction: number }|null,
 *   minimumMovesToRestoreSpread: number,
 *   strandedReplicas: number,
 *   unsafeReplicas: number,
 * }}
 */
export function computeMetrics(state, zones, versions) {
  const zMap = zoneMap(zones);
  const groups = groupReplicasByVersion(state.replicas);
  const versionNames = Object.keys(versions).sort();
  const perVersion = {};
  const totalsByZone = new Map(); // zone -> all replicas of all versions there
  let maxLoss = null;
  let maxAvailableLoss = null;
  let minimumMoves = 0;
  let strandedReplicas = 0;
  let unsafeReplicas = 0;

  for (const versionName of versionNames) {
    const policy = normalizePolicy(versions[versionName]);
    const replicas = groups.get(versionName) ?? [];
    const counts = zoneCounts(replicas, state.placement);
    const eligible = placingZones(zones, policy);
    const availableIds = zones.filter(isAvailable).map((z) => z.id);

    let stranded = 0;
    let unsafe = 0;
    let eligibleReplicas = 0;
    for (const replica of replicas) {
      const zoneId = state.placement[replica.id];
      const zone = zoneId == null ? undefined : zMap.get(zoneId);
      if (!zone) {
        unsafe += 1;
        continue;
      }
      if (!isAvailable(zone)) stranded += 1;
      else if (!meetsRequirements(zone, policy)) unsafe += 1;
      else eligibleReplicas += 1;
    }

    const { target, cap } = spreadTarget(policy.desired, stranded, eligible.length);

    // Exclude stranded replicas from over-cap accounting but include them in
    // the loss picture: they are replicas this zone holds.
    let excess = 0;
    const overCapZones = [];
    if (cap != null && Number.isFinite(cap)) {
      for (const zone of eligible) {
        const over = Math.max(0, (counts.get(zone.id) ?? 0) - cap);
        if (over > 0) {
          excess += over;
          overCapZones.push({ zone: zone.id, count: counts.get(zone.id), cap, excess: over });
        }
      }
    }

    const perZone = Object.fromEntries([...counts.entries()].sort());
    const placed = [...counts.values()].reduce((a, b) => a + b, 0);
    const denom = Math.max(policy.desired, 1);
    const allWorst = lossStats(replicas, state.placement, policy.desired);
    const availWorst = lossStats(replicas, state.placement, policy.desired, availableIds);

    // Best achievable worst-zone count without moving stranded replicas:
    // they stay in their zone, so it must be at least as large as the fullest
    // reserved zone; the rest is distributed over the eligible zones.
    let reservedWorst = 0;
    for (const [zoneId, count] of counts) {
      const zone = zMap.get(zoneId);
      if (zone && !isAvailable(zone)) reservedWorst = Math.max(reservedWorst, count);
    }
    const spreadBound = Math.max(reservedWorst, Number.isFinite(cap) ? cap : 0);

    perVersion[versionName] = {
      desired: policy.desired,
      replicas: replicas.length,
      placed,
      placementless: Math.max(0, replicas.length - placed),
      // Serving shortfall: placed replicas (including stranded) vs desired.
      missing: Math.max(0, policy.desired - placed),
      surplus: Math.max(0, replicas.length - policy.desired),
      stranded,
      unsafe,
      eligibleReplicas,
      eligibleZones: eligible.map((z) => z.id),
      target,
      cap,
      zoneCounts: perZone,
      excess,
      overCapZones,
      minimumMovesToRestoreSpread: excess,
      idealWorstZoneCount: spreadBound,
      worstZone: { zone: allWorst.zone, count: allWorst.count, fraction: allWorst.count / denom },
      worstAvailableZone: {
        zone: availWorst.zone,
        count: availWorst.count,
        fraction: availWorst.count / denom,
      },
    };

    strandedReplicas += stranded;
    unsafeReplicas += unsafe;
    minimumMoves += excess;
    for (const [zoneId, count] of counts) totalsByZone.set(zoneId, (totalsByZone.get(zoneId) ?? 0) + count);

    const candidate = {
      version: versionName,
      zone: allWorst.zone,
      count: allWorst.count,
      fraction: allWorst.count / denom,
    };
    if (maxLoss == null || betterLoss(candidate, maxLoss)) maxLoss = candidate;

    const availCandidate = {
      version: versionName,
      zone: availWorst.zone,
      count: availWorst.count,
      fraction: availWorst.count / denom,
    };
    if (maxAvailableLoss == null || betterLoss(availCandidate, maxAvailableLoss)) {
      maxAvailableLoss = availCandidate;
    }
  }

  // A zone failure takes every replica in it, regardless of version. Report
  // that aggregate as well, since it is the true blast radius.
  let zoneTotalWorst = { zone: null, count: 0 };
  for (const [zoneId, count] of totalsByZone) {
    if (count > zoneTotalWorst.count || (count === zoneTotalWorst.count && zoneTotalWorst.zone !== null && zoneId < zoneTotalWorst.zone)) {
      zoneTotalWorst = { zone: zoneId, count };
    }
  }

  return {
    perVersion,
    zoneTotals: Object.fromEntries([...totalsByZone.entries()].sort()),
    maxSingleZoneLoss: maxLoss,
    maxAvailableSingleZoneLoss: maxAvailableLoss,
    maxZoneLossAllVersions: zoneTotalWorst,
    minimumMovesToRestoreSpread: minimumMoves,
    strandedReplicas,
    unsafeReplicas,
  };
}

function betterLoss(a, b) {
  // Operational impact: number of replicas lost if one zone dies. Fraction of a
  // version breaks ties (a 2-of-2 canary loss matters more than 2-of-12 stable).
  if (a.count !== b.count) return a.count > b.count;
  if (a.fraction !== b.fraction) return a.fraction > b.fraction;
  if (a.version !== b.version) return a.version < b.version;
  return String(a.zone) < String(b.zone);
}

export { normalizePolicy };
