#!/usr/bin/env python3
"""Deterministic SafeCut v3 TOCTOU microbenchmark trace.

The trace pins three traffic classes with legacy priority-group fields:
  pg=3 victim QP (old -> candidate spine)
  pg=4 synchronized alternate-spine burst
  pg=5 old-spine background / old-path late burst

The simulator uses SAFECUT_TOCTOU_* to force the victim candidate and hold,
which guarantees paired replay across commit policies.  Seeds permute the
*injector* QPs while keeping the victim, t_p/t_x/t_c and perturbation fixed.

On the 128-host, two-rack topology there are only 112 hosts outside the
destination rack (host 0 is the victim and is excluded as an injector).  R=128
therefore means 128 synchronized injector QPs, not 128 distinct physical hosts;
the manifest records the number of multi-QP hosts explicitly.
"""
import argparse
import json
import random
from collections import Counter, defaultdict
from pathlib import Path

from topology_plan import TopologyPlan

BASE_T = 2.0
KIB = 1024
VICTIM_SRC = 0
VICTIM_DST = 17
VICTIM_PG = 3
BURST_PG = 4
BACKGROUND_PG = 5
SUSTAINED_SCENARIOS = (
    'sustained_imbalance_short',
    'sustained_imbalance_medium',
    'sustained_imbalance_long',
)
SUSTAINED_PROFILES = {
    'sustained_imbalance_short': {
        'stop_us': 400.0, 'victim_kib': 4096, 'interval_us': 4.0,
        'flows_per_wave': 1, 'wave_kib': 8,
    },
    'sustained_imbalance_medium': {
        'stop_us': 1200.0, 'victim_kib': 16384, 'interval_us': 4.0,
        'flows_per_wave': 1, 'wave_kib': 8,
    },
    'sustained_imbalance_long': {
        'stop_us': 4000.0, 'victim_kib': 65536, 'interval_us': 4.0,
        'flows_per_wave': 1, 'wave_kib': 8,
    },
}
FIRST_SPORT = 10000
FIRST_DPORT = 100


def write_trace(path, records):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w') as f:
        f.write('%d\n' % len(records))
        for src, dst, pg, size, t in records:
            f.write(f'{src} {dst} {pg} {size} {t:.9f}\n')


def injector_hosts(topo):
    # Exclude destination leaf 1: only cross-ToR flows traverse a spine.
    return [h for h in range(topo.world)
            if topo.leaf_of(h) != 1 and h != VICTIM_SRC]


def repeated_plan(candidates, count, rng):
    """Build ``count`` seeded slots, cycling the physical candidate set."""
    if count <= 0:
        return []
    reps = (count + len(candidates) - 1) // len(candidates)
    plan = (candidates * reps)[:count]
    rng.shuffle(plan)
    return plan


def destination_plan(count, rng):
    # Avoid the victim destination so receiver-side victim attribution is not
    # polluted by another QP terminating at host 17.
    hosts = [h for h in range(16, 32) if h != VICTIM_DST]
    return repeated_plan(hosts, count, rng)


def operation_for(pg, t, trigger, scenario):
    if pg == VICTIM_PG:
        return 'victim'
    if scenario == 'source_quota':
        return 'source_quota_placeholder'
    is_mid_hold_pg = pg == BURST_PG or (
        scenario == 'old_path_late_burst' and pg == BACKGROUND_PG)
    if t >= trigger and is_mid_hold_pg:
        return 'mid_hold_burst'
    if scenario in SUSTAINED_SCENARIOS and pg == BACKGROUND_PG:
        return 'sustained_old_pressure'
    return 'base_background'


def generate(args):
    topo = TopologyPlan(world=args.world)
    rng = random.Random(args.seed)
    trigger = BASE_T + args.trigger_offset_us / 1e6
    tx = trigger + args.hold_us * args.delta_fraction / 1e6
    records = []

    # One long victim QP. Its path and transaction are forced by the simulator.
    victim_size = args.victim_kib * KIB
    records.append((VICTIM_SRC, VICTIM_DST, VICTIM_PG, victim_size, BASE_T))

    sustained = args.scenario in SUSTAINED_SCENARIOS
    sustained_profile = SUSTAINED_PROFILES.get(args.scenario, {})
    sustained_stop_us = args.sustained_stop_us
    if sustained_stop_us is None:
        sustained_stop_us = sustained_profile.get('stop_us', 250.0)
    sustained_interval_us = args.sustained_interval_us
    if sustained_interval_us is None:
        sustained_interval_us = sustained_profile.get('interval_us', 4.0)
    sustained_flows = args.sustained_flows
    if sustained_flows is None:
        sustained_flows = sustained_profile.get('flows_per_wave', 1)
    sustained_kib = args.sustained_kib
    if sustained_kib is None:
        sustained_kib = sustained_profile.get('wave_kib', 8)
    if args.victim_kib == 4096 and sustained:
        args.victim_kib = sustained_profile.get('victim_kib', 1024)
    if sustained:
        victim_size = args.victim_kib * KIB
        records[0] = (VICTIM_SRC, VICTIM_DST, VICTIM_PG, victim_size, BASE_T)

    # Persistent old-spine pressure. Small waves make the old path busy at tp
    # without turning the run into broad, uncontrolled overload.  The seed
    # permutes sources/destinations but leaves wave timing and offered bytes
    # fixed. Source-quota treatment uses only the victim plus in-leaf local
    # reservation placeholders. Sustained-commit runs replace the short 70-120us
    # pulse train with a lower, bounded pulse train that remains below the
    # 8-us saturated-counter cutoff.
    if args.scenario != 'source_quota' and not sustained:
        base_sources = repeated_plan(injector_hosts(topo), args.base_flows, rng)
        for wave, offset_us in enumerate(range(70, 121, 10)):
            t = BASE_T + offset_us / 1e6
            wave_dsts = destination_plan(len(base_sources), rng)
            for src, dst in zip(base_sources, wave_dsts):
                records.append((src, dst, BACKGROUND_PG,
                                args.background_kib * KIB, t))
    elif sustained:
        wave_count = int((sustained_stop_us - 70.0) // sustained_interval_us) + 1
        for wave in range(max(0, wave_count)):
            offset_us = 70.0 + wave * sustained_interval_us
            t = BASE_T + offset_us / 1e6
            wave_sources = repeated_plan(injector_hosts(topo), sustained_flows, rng)
            wave_dsts = destination_plan(len(wave_sources), rng)
            for src, dst in zip(wave_sources, wave_dsts):
                records.append((src, dst, BACKGROUND_PG, sustained_kib * KIB, t))

    if args.scenario == 'source_quota':
        # Source quota is injected by the simulator as aggregate local
        # reservations. Keep the trace traffic in-leaf so it does not confound
        # the treatment with spine-queue telemetry. Multiple QPs from the same
        # host are valid because the C++ loader assigns a unique sport per flow.
        offset = rng.randrange(1, 15)
        for i in range(args.fanout_r):
            src = 1 + (i % 15)
            dst = 1 + ((i + offset) % 15)
            records.append((src, dst, BACKGROUND_PG, 64, tx))
    elif args.scenario in ('alt_path_burst', 'old_path_late_burst',
                           'stale_telemetry', 'epoch_change'):
        pg = BACKGROUND_PG if args.scenario == 'old_path_late_burst' else BURST_PG
        fanout_sources = repeated_plan(injector_hosts(topo), args.fanout_r, rng)
        fanout_dests = destination_plan(args.fanout_r, rng)
        for src, dst in zip(fanout_sources, fanout_dests):
            records.append((src, dst, pg, args.burst_kib * KIB, tx))

    records.sort(key=lambda r: (r[4], r[0], r[1], r[2]))
    write_trace(args.output, records)

    # The C++ loader assigns ports in sorted trace-file order. Mirror that here
    # so the manifest can identify the exact (sport,dport) tuple of every QP.
    sport_ordinal = defaultdict(int)
    dport_ordinal = defaultdict(int)
    flow_entries = []
    fanout_hosts = []
    for i, (src, dst, pg, size, t) in enumerate(records):
        sport = FIRST_SPORT + sport_ordinal[src]
        dport = FIRST_DPORT + dport_ordinal[dst]
        sport_ordinal[src] += 1
        dport_ordinal[dst] += 1
        op = operation_for(pg, t, trigger, args.scenario)
        if op == 'mid_hold_burst' or op == 'source_quota_placeholder':
            fanout_hosts.append(src)
        flow_entries.append({
            'flow_index': i,
            'src': src,
            'dst': dst,
            'pg': pg,
            'size': size,
            'start_time_s': round(t, 9),
            'start_time_ns': int(round(t * 1e9)),
            'assigned_sport': sport,
            'assigned_dport': dport,
            'qp_id': f'{src}:{sport}->{dst}:{dport}:pg{pg}',
            'operation': op,
        })

    host_counts = Counter(fanout_hosts)
    physical_injectors = injector_hosts(topo)
    manifest = {
        'schema_version': 4,
        'workload_family': 'toctou',
        'workload_id': 'toctou_micro',
        'scenario': args.scenario,
        'seed': args.seed,
        'world': args.world,
        'duration_s': args.duration,
        'target_load': 0.9,
        'load_basis': 'controlled_microbenchmark',
        'generator': 'traffic_gen/toctou_microbench.py',
        'params': {
            'model': 'seeded deterministic forced-victim TOCTOU paired replay',
            'seeded_dimensions': ['injector_source_qps', 'injector_destinations',
                                  'source_quota_in_leaf_offset'],
            'paired_invariant_dimensions': [
                'victim_qp', 'tp', 'tx', 'tc', 'old_spine', 'alternate_spine',
                'perturbation_class', 'hold', 'delta', 'offered_burst_bytes'],
            'victim_src': VICTIM_SRC,
            'victim_dst': VICTIM_DST,
            'victim_pg': VICTIM_PG,
            'burst_pg': BURST_PG,
            'old_background_pg': BACKGROUND_PG,
            'old_spine_node': 136,
            'alternate_spine_node': 137,
            'source_tor_node': 128,
            'destination_tor_node': 129,
            'trigger_s': trigger,
            'hold_us': args.hold_us,
            'delta_fraction': args.delta_fraction,
            'tx_s': tx,
            'requested_fanout_r': args.fanout_r,
            'actual_fanout_qps': len(fanout_hosts),
            'available_physical_injector_hosts': len(physical_injectors),
            'unique_fanout_hosts': len(host_counts),
            'multi_qp_hosts': {str(h): c for h, c in sorted(host_counts.items()) if c > 1},
            'base_flows_per_wave': args.base_flows,
            'victim_bytes': victim_size,
            'burst_bytes': args.burst_kib * KIB,
            'background_bytes': args.background_kib * KIB,
            'sustained_stop_us': sustained_stop_us if sustained else None,
            'sustained_interval_us': sustained_interval_us if sustained else None,
            'sustained_flows_per_wave': sustained_flows if sustained else None,
            'sustained_wave_bytes': sustained_kib * KIB if sustained else None,
        },
        'roles': {str(h): ('victim' if h in (VICTIM_SRC, VICTIM_DST) else 'injector')
                  for h in range(args.world)},
        'offered_load_estimate': {},
        'flow_count': len(records),
        'flows': flow_entries,
    }
    args.manifest.parent.mkdir(parents=True, exist_ok=True)
    args.manifest.write_text(json.dumps(manifest, indent=2, sort_keys=True) + '\n')
    print(f'wrote {len(records)} TOCTOU microbenchmark flows to {args.output}')
    print(f'fanout: requested={args.fanout_r} qps={len(fanout_hosts)} '
          f'unique_hosts={len(host_counts)} multi_qp_hosts={len(host_counts) - sum(1 for c in host_counts.values() if c == 1)}')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--scenario', default='alt_path_burst',
                    choices=('alt_path_burst', 'old_path_late_burst',
                             'stale_telemetry', 'epoch_change', 'source_quota') +
                            SUSTAINED_SCENARIOS)
    ap.add_argument('--world', type=int, default=128)
    ap.add_argument('--seed', type=int, default=10)
    ap.add_argument('--duration', type=float, default=0.00025)
    ap.add_argument('--hold-us', type=float, default=8.0)
    ap.add_argument('--delta-fraction', type=float, default=0.5)
    ap.add_argument('--fanout-r', type=int, default=32)
    ap.add_argument('--base-flows', type=int, default=8)
    ap.add_argument('--trigger-offset-us', type=float, default=100.0)
    ap.add_argument('--victim-kib', type=int, default=4096)
    ap.add_argument('--burst-kib', type=int, default=256)
    ap.add_argument('--background-kib', type=int, default=128)
    ap.add_argument('--sustained-stop-us', type=float, default=None)
    ap.add_argument('--sustained-interval-us', type=float, default=None)
    ap.add_argument('--sustained-flows', type=int, default=None)
    ap.add_argument('--sustained-kib', type=int, default=None)
    ap.add_argument('--output', required=True)
    ap.add_argument('--manifest', required=True, type=Path)
    generate(ap.parse_args())


if __name__ == '__main__':
    main()
