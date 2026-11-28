/**
 * Canonical scenarios used by the demo and the test suite.
 *
 * Zone model reminder:
 *   labels.deps       'ok' | 'bad'  -> dependency gate for canary placement
 *   labels.available  'true'|'false' -> temporary partition / drain
 */

function zone(id, { deps = 'ok', available = true } = {}) {
  return { id, labels: { deps, available: available ? 'true' : 'false' } };
}

export const VERSION = {
  stable: { desired: 8, requiredLabels: {} },
  canary: { desired: 0, requiredLabels: { deps: 'ok' } },
};

const zonesUp = () => [zone('a'), zone('b'), zone('c'), zone('d')];
const zonesWithoutC = () => [zone('a'), zone('b'), zone('c', { available: false }), zone('d')];

/**
 * Partition recovery interleaved with one rollback.
 *
 * 0  bootstrap                 stable 8 placed 2/zone
 * 1  canary-introduce          canary 2 (deps gate respected, cap 1/zone)
 * 2  canary-expand             canary 4, one per zone
 * 3  partition-c               c goes away; 2 stable + 1 canary are STRANDED (no moves)
 * 4  stable-scale-in-partition stable 12; new replicas only into a,b,d
 * 5  rollback-in-partition     canary -> 0; the stranded canary is removed, not moved
 * 6  c-recovers                stable 12; incremental leaves 1 over cap,
 *                              rebalanced relocates exactly 1 replica
 */
export function partitionRollbackScenario() {
  return {
    steps: [
      { id: 'bootstrap', zones: zonesUp(), versions: { ...VERSION } },
      { id: 'canary-introduce', zones: zonesUp(), versions: { ...VERSION, canary: { desired: 2, requiredLabels: { deps: 'ok' } } } },
      { id: 'canary-expand', zones: zonesUp(), versions: { ...VERSION, canary: { desired: 4, requiredLabels: { deps: 'ok' } } } },
      { id: 'partition-c', zones: zonesWithoutC(), versions: { ...VERSION, canary: { desired: 4, requiredLabels: { deps: 'ok' } } }, note: 'c unavailable; stranded replicas must not move' },
      { id: 'stable-scale-in-partition', zones: zonesWithoutC(), versions: { stable: { desired: 12, requiredLabels: {} }, canary: { desired: 4, requiredLabels: { deps: 'ok' } } }, note: 'new replicas only into a,b,d' },
      { id: 'rollback-in-partition', zones: zonesWithoutC(), versions: { stable: { desired: 12, requiredLabels: {} }, canary: { desired: 0, requiredLabels: { deps: 'ok' } } }, note: 'rollback removes stranded canary without moving it' },
      { id: 'c-recovers', zones: zonesUp(), versions: { stable: { desired: 12, requiredLabels: {} }, canary: { desired: 0, requiredLabels: { deps: 'ok' } } }, note: 'choose: constrain new only vs relocate old' },
    ],
  };
}

/**
 * Dependency-label churn: a zone passing the canary dependency check flips to
 * failing and back. Canaries already serving there must be relocated; new ones
 * must never target it. Stable replicas are unaffected.
 */
export function dependencyChurnScenario() {
  return {
    steps: [
      { id: 'bootstrap', zones: zonesUp(), versions: { ...VERSION } },
      { id: 'canary-spread', zones: zonesUp(), versions: { ...VERSION, canary: { desired: 4, requiredLabels: { deps: 'ok' } } } },
      { id: 'd-deps-fail', zones: [zone('a'), zone('b'), zone('c'), zone('d', { deps: 'bad' })], versions: { ...VERSION, canary: { desired: 4, requiredLabels: { deps: 'ok' } } }, note: 'canary in d must relocate off d' },
      { id: 'd-deps-recover', zones: zonesUp(), versions: { ...VERSION, canary: { desired: 4, requiredLabels: { deps: 'ok' } } }, note: 'd returns; incremental keeps excess, rebalanced repairs' },
    ],
  };
}

export { zone };
