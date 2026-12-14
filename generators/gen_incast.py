#!/usr/bin/python3
"""RDMA-write incast workload (the retained workload without a legacy generator).

Semantics: synchronized many-to-one RDMA writes. Every round runs one incast
episode per leaf: one receiver host in that leaf is fan-in'd by ``fanin``
senders sampled from remote leaves, all emitting a single one-way write at the
same phase timestamp (a round barrier). Receiver offsets rotate across rounds
so the offered load spreads uniformly over leaves and hosts.

Load basis matches the KV suite: each leaf injects ~fanin flows per round
in expectation (8 episodes x fanin send slots spread over 7 remote leaves), so
``period = period_for_bytes_per_leaf(fanin * flow_size)``.
"""
import random
import sys
from pathlib import Path
_GEN_ROOT = Path(__file__).resolve().parents[1]
if str(_GEN_ROOT) not in sys.path:
    sys.path.insert(0, str(_GEN_ROOT))

# Importing lib also puts vendor/traffic_gen on sys.path.
from lib import TRAFFIC_GEN_ROOT  # noqa: E402,F401

from supplemental_gen import rounds_for, BASE_T, KIB
from lib import FlowRecordBuilder
from lib.manifest_ext import base_manifest, with_extensions, write_pair
from lib.role_layout import RoleLayout
from generators._common import common_parser, make_topology

WORKLOAD_ID = 'rdma_write_incast'
SCENARIO = 'synchronized_fanin'
DEFAULT_FANIN = 16
DEFAULT_FLOW_SIZE = 256 * KIB


def generate_incast(seed, duration, target_load, topo, output_trace,
                    output_manifest, fanin=DEFAULT_FANIN,
                    flow_size=DEFAULT_FLOW_SIZE, base_time=BASE_T):
    rng = random.Random(seed)
    bytes_per_leaf_per_round = fanin * flow_size
    period = topo.period_for_bytes_per_leaf(
        bytes_per_leaf_per_round, target_load)
    # One-way writes need no response tail guard beyond one host tx time.
    tail_guard = flow_size * 8.0 / topo.host_rate_bps + 20e-6
    rounds = rounds_for(duration, period, tail_guard)

    builder = FlowRecordBuilder()
    for round_index in range(rounds):
        phase = base_time + round_index * period
        if phase > base_time + duration:
            continue
        round_id = f'round-{round_index}'
        for receiver_leaf in range(topo.leaf_count):
            receiver = (receiver_leaf * topo.leaf_size
                        + (round_index % topo.leaf_size))
            candidates = [
                h for h in range(topo.world)
                if topo.leaf_of(h) != receiver_leaf]
            senders = rng.sample(candidates, fanin)
            for sender in senders:
                builder.add(
                    sender, receiver, flow_size, phase,
                    phase='incast_write', operation='rdma_write',
                    round_id=round_id,
                    episode_id=f'{round_id}-leaf{receiver_leaf}',
                    receiver_host=receiver)

    layout = RoleLayout(topo)
    params = {
        'model': 'synchronized many-to-one RDMA-write incast',
        'fanin': fanin,
        'flow_size_bytes': flow_size,
        'period_s': period,
        'rounds': rounds,
        'episodes_per_round': topo.leaf_count,
        'synchronization': 'round_barrier',
    }
    manifest = base_manifest(
        'incast', WORKLOAD_ID, SCENARIO, seed, topo, duration,
        target_load, params, layout.uniform_role_manifest('H'),
        generator='generators/gen_incast.py')
    with_extensions(manifest, mode='synthetic', barrier_rounds=rounds)
    flows, manifest = write_pair(builder, output_trace, output_manifest,
                                 manifest, topo, period_s=period,
                                 roles=manifest['roles'])
    print(f'wrote {len(flows)} incast flows to {output_trace}')
    return flows, manifest


def main():
    ap = common_parser(__doc__)
    args = ap.parse_args()
    topo = make_topology(args.world)
    generate_incast(args.seed, args.duration, args.target_load, topo,
                    args.output, args.manifest)


if __name__ == '__main__':
    main()
