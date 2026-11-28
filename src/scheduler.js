/**
 * Incremental, no-move-on-partition placement engine.
 *
 * The engine keeps the previous placement as the authoritative starting point:
 *
 *   1. Replicas in zones that are still usable are NEVER moved. A zone that is
 *      temporarily unavailable strands its replicas; they stay put and still
 *      count toward the version's desired size, so no replacement churn is
 *      created while the zone is away.
 *   2. Replicas whose zone stops satisfying a version's required labels are the
 *      exception: they are unsafe (a canary in a zone that no longer passes the
 *      dependency check must not keep serving) and get relocated, or removed if
 *      the version is also shrinking.
 *   3. Every version is topped up to its desired size, then any surplus is
 *      trimmed, and only the set of *new or still-unsafe* replicas is balanced
 *      under the per-zone spread cap. Old healthy replicas are not evicted
 *      here; that optional repair is a separate, auditable plan.
 *
 * The result is a pure data structure: `{ replicas, placement, events }`.
 * `events` classifies every replica by what happened, including which replicas
 * were deliberately left stranded.
 */

import {
  chooseRemovals,
  groupReplicasByVersion,
  isAvailable,
  meetsRequirements,
  perZoneCap,
  placingZones,
  zoneMap,
} from './model.js';

export const EventKind = Object.freeze({
  KEPT: 'kept',
  MOVED: 'moved', // relocated because its zone no longer satisfies policy
  MOVED_SPREAD: 'moved-spread', // optional spread-repair relocation (rebalanced plan only)
  PLACED: 'placed', // newly created and placed
  REMOVED: 'removed',
  STRANDED: 'stranded', // left in an unavailable zone on purpose
  UNSAFE: 'unsafe', // could not be placed or relocated
});

function cloneEventCounters() {
  return Object.fromEntries(Object.values(EventKind).map((k) => [k, 0]));
}

function normalizeVersions(versions) {
  const result = {};
  for (const [name, policy] of Object.entries(versions ?? {})) {
    result[name] = {
      desired: Math.max(0, Math.floor(policy?.desired ?? 0)),
      requiredLabels: policy?.requiredLabels ?? {},
    };
  }
  return result;
}

/**
 * @param {{
 *   previous?: { replicas: Replica[], placement: Placement } | null,
 *   zones: Zone[],
 *   versions: Record<string, VersionPolicy>,
 *   now?: number,
 *   idFactory?: (version: string, index: number) => string,
 * }} input
 */
export function reconcile(input) {
  const now = input.now ?? 0;
  const versions = normalizeVersions(input.versions);
  const zones = input.zones ?? [];
  const zMap = zoneMap(zones);
  const previousPlacement = input.previous?.placement ?? {};
  const previousReplicas = input.previous?.replicas ?? [];

  const prevGroups = groupReplicasByVersion(previousReplicas);
  const replicas = [];
  const placement = {};
  const events = [];
  const counters = cloneEventCounters();
  let nextIndex = 0;
  let created = 0;
  const usedIds = new Set(previousReplicas.map((r) => r.id));
  // Keep generated ids monotonic against the previous generation.
  for (const id of usedIds) {
    const match = /(\d+)$/.exec(id);
    if (match) nextIndex = Math.max(nextIndex, Number(match[1]) + 1);
  }
  const makeId = (version, index) =>
    input.idFactory ? input.idFactory(version, index) : `${version}-${String(index).padStart(3, '0')}`;

  function mintId(version) {
    for (;;) {
      const id = makeId(version, nextIndex++);
      if (!usedIds.has(id)) {
        usedIds.add(id);
        created += 1;
        return id;
      }
    }
  }

  function emit(kind, replica, from = null, to = null, reason = null) {
    counters[kind] += 1;
    events.push({ kind, replicaId: replica.id, version: replica.version, from, to, reason });
  }

  for (const versionName of Object.keys(versions)) {
    const policy = versions[versionName];
    const prevOfVersion = prevGroups.get(versionName) ?? [];
    const survivors = []; // healthy, eligible, kept in place
    const stranded = []; // kept in place inside an unavailable zone
    const pending = []; // unsafe or previously unplaced, must be re-placed

    for (const replica of prevOfVersion) {
      const zoneId = previousPlacement[replica.id];
      const zone = zoneId == null ? undefined : zMap.get(zoneId);
      if (!zone) {
        pending.push(replica);
      } else if (!isAvailable(zone)) {
        stranded.push(replica); // no-move rule
      } else if (!meetsRequirements(zone, policy)) {
        pending.push(replica); // mandatory relocation
      } else {
        survivors.push(replica);
      }
    }

    // ---- Shrink: release stranded replicas first (they are not serving
    // anyway), then healthy ones, always preferring the crowdest zone.
    const keptCount = survivors.length + stranded.length;
    if (keptCount > policy.desired) {
      const removals = new Set(
        chooseRemovals([...survivors, ...stranded], previousPlacement, zones, keptCount - policy.desired),
      );
      for (let i = survivors.length - 1; i >= 0; i -= 1) {
        if (removals.has(survivors[i].id)) {
          emit(EventKind.REMOVED, survivors[i], previousPlacement[survivors[i].id], null, 'shrink');
          survivors.splice(i, 1);
        }
      }
      for (let i = stranded.length - 1; i >= 0; i -= 1) {
        if (removals.has(stranded[i].id)) {
          emit(EventKind.REMOVED, stranded[i], previousPlacement[stranded[i].id], null, 'shrink');
          stranded.splice(i, 1);
        }
      }
    }

    // ---- Overflow: never keep more than desired, whatever the source.
    const overflow = survivors.length + stranded.length + pending.length - policy.desired;
    if (overflow > 0) {
      // Pending replicas are already unplaced; drop them before evicting live ones.
      const dropPending = Math.min(overflow, pending.length);
      const dropped = new Set(pending.slice(0, dropPending).map((r) => r.id));
      pending.splice(0, dropPending);
      for (const replica of prevOfVersion) {
        if (dropped.has(replica.id)) {
          emit(EventKind.REMOVED, replica, previousPlacement[replica.id] ?? null, null, 'surplus');
        }
      }
      const remainingOverflow = overflow - dropPending;
      if (remainingOverflow > 0) {
        const removals = new Set(
          chooseRemovals([...survivors, ...stranded], previousPlacement, zones, remainingOverflow),
        );
        for (let i = survivors.length - 1; i >= 0; i -= 1) {
          if (removals.has(survivors[i].id)) {
            emit(EventKind.REMOVED, survivors[i], previousPlacement[survivors[i].id], null, 'surplus');
            survivors.splice(i, 1);
          }
        }
        for (let i = stranded.length - 1; i >= 0; i -= 1) {
          if (removals.has(stranded[i].id)) {
            emit(EventKind.REMOVED, stranded[i], previousPlacement[stranded[i].id], null, 'surplus');
            stranded.splice(i, 1);
          }
        }
      }
    }

    // ---- Fill the missing capacity. Pending replicas are reused first.
    const baseCounts = new Map();
    for (const replica of survivors) bump(baseCounts, previousPlacement[replica.id]);
    for (const replica of stranded) bump(baseCounts, previousPlacement[replica.id]);

    const candidateZones = placingZones(zones, policy);
    const needed = Math.max(0, policy.desired - survivors.length - stranded.length);
    const fillers = pending.splice(0, needed);
    // Only mint fresh replicas when there is somewhere to put them; otherwise
    // report the shortfall explicitly instead of creating records that can
    // never be placed.
    while (fillers.length < needed && candidateZones.length > 0) {
      fillers.push({ id: mintId(versionName), version: versionName, createdAt: now });
    }
    for (const leftover of pending) {
      emit(EventKind.REMOVED, leftover, previousPlacement[leftover.id] ?? null, null, 'surplus');
    }
    const unminted = needed - fillers.length;
    if (unminted > 0) {
      counters[EventKind.UNSAFE] += unminted;
      events.push({
        kind: EventKind.UNSAFE,
        replicaId: null,
        version: versionName,
        from: null,
        to: null,
        reason: 'no-eligible-zone',
        count: unminted,
      });
    }

    // Only replicas that are not parked in unavailable zones need to fit.
    const target = Math.max(0, policy.desired - stranded.length);
    const cap =
      candidateZones.length > 0 ? perZoneCap(target, candidateZones.length) : Infinity;
    const fillPlacement = {};
    const occupancy = new Map(baseCounts);
    // Sort fillers so reused (relocated) replicas are decided deterministically.
    for (const replica of fillers) {
      const zoneId = chooseBestZone(replica.id, candidateZones, previousPlacement, occupancy, cap);
      if (zoneId == null) {
        emit(EventKind.UNSAFE, replica, previousPlacement[replica.id] ?? null, null, 'no-eligible-zone');
      } else {
        fillPlacement[replica.id] = zoneId;
        bump(occupancy, zoneId);
      }
    }

    // ---- Assemble output.
    for (const replica of survivors) {
      placement[replica.id] = previousPlacement[replica.id];
      replicas.push(replica);
      emit(EventKind.KEPT, replica, placement[replica.id], placement[replica.id]);
    }
    for (const replica of stranded) {
      placement[replica.id] = previousPlacement[replica.id];
      replicas.push(replica);
      emit(EventKind.STRANDED, replica, placement[replica.id], placement[replica.id], 'zone-unavailable');
    }
    for (const replica of fillers) {
      if (fillPlacement[replica.id] == null) {
        // Keep the record (unplaced) so the shortfall is visible to metrics.
        replicas.push(replica);
        continue;
      }
      placement[replica.id] = fillPlacement[replica.id];
      replicas.push(replica);
      const from = previousPlacement[replica.id] ?? null;
      if (from != null) emit(EventKind.MOVED, replica, from, placement[replica.id], 'policy');
      else emit(EventKind.PLACED, replica, null, placement[replica.id]);
    }
  }

  // Replicas of versions that no longer exist are retired.
  for (const replica of previousReplicas) {
    if (versions[replica.version]) continue;
    emit(EventKind.REMOVED, replica, previousPlacement[replica.id] ?? null, null, 'version-retired');
  }

  replicas.sort((a, b) => a.version.localeCompare(b.version) || a.id.localeCompare(b.id));
  return {
    replicas,
    placement,
    events,
    counters,
    // A "move" is a relocation of an existing replica, not the creation of one.
    moves: counters[EventKind.MOVED] + counters[EventKind.MOVED_SPREAD],
    creations: created,
  };
}

function bump(map, key) {
  map.set(key, (map.get(key) ?? 0) + 1);
}

/**
 * Pick the eligible zone with the fewest current occupants for this version.
 * Ties prefer the zone the replica already lives in, then the zone id.
 * If every eligible zone is at cap we still place (keeping the rollout whole);
 * the over-cap excess is reported by metrics and the rebalance plan can fix it.
 */
function chooseBestZone(replicaId, candidateZones, previousPlacement, occupancy, cap) {
  if (candidateZones.length === 0) return null;
  const preferred = previousPlacement[replicaId] ?? null;
  const pick = (respectCap) => {
    let best = null;
    for (const zone of candidateZones) {
      const count = occupancy.get(zone.id) ?? 0;
      if (respectCap && Number.isFinite(cap) && count >= cap) continue;
      const score = [count, zone.id === preferred ? 0 : 1, zone.id];
      if (best == null || compareScore(score, best.score) < 0) best = { zoneId: zone.id, score };
    }
    return best?.zoneId ?? null;
  };
  return pick(true) ?? pick(false);
}

function compareScore(a, b) {
  for (let i = 0; i < a.length; i += 1) {
    if (a[i] < b[i]) return -1;
    if (a[i] > b[i]) return 1;
  }
  return 0;
}

export { normalizeVersions };
