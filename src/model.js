/**
 * Domain model for the zone-aware rollout scheduler.
 *
 * A "zone" is a failure domain (availability zone / rack / region). Its labels
 * are mutable: operators or controllers add, remove or change them over time.
 *
 * Two kinds of label-driven facts are deliberately distinguished:
 *
 *  - `available=false` models a *temporary* partition / drained node. It only
 *    restricts where NEW replicas may be placed. Existing replicas are left
 *    where they are ("stranded") until the zone comes back.
 *  - Any label required by a version (e.g. canary requires `deps-ok=true`) is a
 *    *safety* predicate. A replica that ends up in a zone which no longer
 *    satisfies it must be relocated; leaving it there would violate the
 *    canary dependency contract.
 */

/** @typedef {{ id: string, labels: Record<string, string> }} Zone */
/** @typedef {{ desired: number, requiredLabels: Record<string, string> }} VersionPolicy */
/** @typedef {{ id: string, version: string, createdAt: number }} Replica */
/** @typedef {Record<string, string>} Placement  replicaId -> zoneId */

export function zoneMap(zones) {
  const map = new Map();
  for (const zone of zones) map.set(zone.id, zone);
  return map;
}

/** A zone is available for new placements unless explicitly marked false. */
export function isAvailable(zone) {
  return String(zone.labels?.available ?? 'true') !== 'false';
}

/** Does `zone` currently satisfy the version's required labels? */
export function meetsRequirements(zone, version) {
  for (const [key, value] of Object.entries(version.requiredLabels ?? {})) {
    if (String(zone.labels?.[key] ?? '') !== String(value)) return false;
  }
  return true;
}

/**
 * Zones where a NEW replica of `version` may be placed: available and
 * satisfying every required label.
 */
export function placingZones(zones, version) {
  return zones.filter((z) => isAvailable(z) && meetsRequirements(z, version));
}

/**
 * Spread policy: with n replicas and m eligible zones, no zone may hold more
 * than ceil(n / m). This is the smallest cap that is always satisfiable, and
 * it keeps any single-zone loss proportional to 1/m for evenly divisible n.
 */
export function perZoneCap(count, eligibleCount) {
  if (count <= 0) return 0;
  if (eligibleCount <= 0) return Infinity;
  return Math.ceil(count / eligibleCount);
}

/**
 * Count replicas per zone for one version.
 * @returns {Map<string, number>}
 */
export function zoneCounts(replicasOfVersion, placement) {
  const counts = new Map();
  for (const replica of replicasOfVersion) {
    const zoneId = placement[replica.id];
    if (zoneId == null) continue;
    counts.set(zoneId, (counts.get(zoneId) ?? 0) + 1);
  }
  return counts;
}

/**
 * Worst-case loss if one zone disappears, over the given zone ids.
 * `fraction` is relative to `desired` and is only meaningful when the caller
 * passes the version's desired size.
 */
export function lossStats(replicasOfVersion, placement, desired, zoneIds = null) {
  const counts = zoneCounts(replicasOfVersion, placement);
  const candidates = zoneIds ?? [...counts.keys()];
  let worstZone = null;
  let worstCount = 0;
  for (const zoneId of candidates) {
    const count = counts.get(zoneId) ?? 0;
    if (count > worstCount || (count === worstCount && worstZone !== null && zoneId < worstZone)) {
      worstZone = zoneId;
      worstCount = count;
    }
  }
  const denom = Math.max(desired, 1);
  const placed = [...counts.values()].reduce((a, b) => a + b, 0);
  return {
    zone: worstZone,
    count: worstCount,
    fraction: worstCount / denom,
    placed,
    unplaced: Math.max(0, desired - placed),
    perZone: Object.fromEntries([...counts.entries()].sort()),
  };
}

export function groupReplicasByVersion(replicas) {
  const groups = new Map();
  for (const replica of replicas) {
    if (!groups.has(replica.version)) groups.set(replica.version, []);
    groups.get(replica.version).push(replica);
  }
  for (const list of groups.values()) list.sort((a, b) => a.createdAt - b.createdAt || a.id.localeCompare(b.id));
  return groups;
}

/**
 * Deterministic victim selection when a version shrinks.
 *
 * Preferences, in order:
 *   1. replicas already in unavailable zones (they are not serving anyway),
 *   2. replicas in the most crowded zone of that version (reduces loss),
 *   3. newest replicas first (keeps long-lived identities stable).
 */
export function chooseRemovals(replicasOfVersion, placement, zones, removeCount) {
  if (removeCount <= 0) return [];
  const zMap = zoneMap(zones);
  const counts = zoneCounts(replicasOfVersion, placement);
  const scored = replicasOfVersion.map((replica) => {
    const zoneId = placement[replica.id];
    const zone = zoneId == null ? undefined : zMap.get(zoneId);
    return {
      replica,
      stranded: zone ? (isAvailable(zone) ? 0 : 1) : 1,
      crowding: zoneId == null ? 0 : (counts.get(zoneId) ?? 0),
    };
  });
  scored.sort((a, b) => {
    if (a.stranded !== b.stranded) return b.stranded - a.stranded;
    if (a.crowding !== b.crowding) return b.crowding - a.crowding;
    if (a.replica.createdAt !== b.replica.createdAt) return b.replica.createdAt - a.replica.createdAt;
    return b.replica.id.localeCompare(a.replica.id);
  });
  return scored.slice(0, removeCount).map((s) => s.replica.id);
}
