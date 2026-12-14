#!/usr/bin/python3
"""Generate P0 synthetic disaggregated KV-cache workloads.

The simulation trace remains the legacy five-field flow format. Semantic
information is emitted in a JSON sidecar so application-level metrics can be
reconstructed after simulation.
"""
import argparse
import random
from collections import defaultdict

from flow_record import FlowRecordBuilder
from topology_plan import TopologyPlan

BASE_T = 2.0
KIB = 1024
KV_SCENARIOS = (
    'kv_hit_fetch_fanin', 'kv_miss_store_fetch',
    'kv_hot_prefix_affinity', 'kv_mixed_pd_shard_straggler')


def rounds_for(duration, period, tail_guard):
    """Return rounds whose phase starts in the window.

    Late responses may spill into the configured cooldown. Counting one phase
    starting in the final period avoids artificially lowering offered load.
    """
    if duration <= 0:
        return 1
    return max(1, int((duration - 1e-12) // period) + 1)


def offered_load_estimate(flows, topo, duration, period, roles):
    bytes_by_leaf = defaultdict(int)
    bytes_by_host = defaultdict(int)
    bytes_by_role = defaultdict(int)
    bytes_by_host_bucket = defaultdict(int)
    for flow in flows:
        src = flow['src']
        leaf = topo.leaf_of(src)
        size = flow['size']
        bytes_by_leaf[leaf] += size
        bytes_by_host[src] += size
        role = roles.get(str(src), 'unknown')
        bytes_by_role[role] += size
        bucket = flow.get('round_id') or flow.get('request_id') or 'all'
        bytes_by_host_bucket[(src, bucket)] += size

    tor_loads = {
        str(leaf): bytes_ * 8.0 / (duration * topo.leaf_uplink_capacity_bps)
        for leaf, bytes_ in bytes_by_leaf.items()}
    host_loads = {
        str(host): bytes_ * 8.0 / (duration * topo.host_rate_bps)
        for host, bytes_ in bytes_by_host.items()}
    average_tor = sum(tor_loads.values()) / topo.leaf_count
    average_host_nic = sum(host_loads.values()) / topo.world
    role_counts = defaultdict(int)
    for role in roles.values():
        role_counts[role] += 1
    role_nic_avg = {
        role: bytes_ * 8.0 / (role_counts[role] * duration * topo.host_rate_bps)
        for role, bytes_ in bytes_by_role.items()}
    peak_host_period = max(
        bytes_ * 8.0 / (period * topo.host_rate_bps)
        for (_, _bucket), bytes_ in bytes_by_host_bucket.items())
    spine_load = average_tor
    return {
        'load_basis': 'tor_uplink',
        'host_nic_average': average_host_nic,
        'host_nic_by_host': host_loads,
        'tor_uplink_average': average_tor,
        'tor_uplink_by_leaf': tor_loads,
        'spine_average_estimate': spine_load,
        'spine_by_spine_estimate': {str(i): spine_load for i in range(topo.spine_count)},
        'role_nic_average': role_nic_avg,
        'peak_host_load_in_a_round_estimate': peak_host_period,
    }


def kv_roles(topo):
    p_offsets = (0, 1, 2, 3)
    d_offsets = (4, 5)
    k_offsets = tuple(range(6, 16))
    roles = {}
    for leaf in range(topo.leaf_count):
        for off in p_offsets:
            roles[str(leaf * topo.leaf_size + off)] = 'P'
        for off in d_offsets:
            roles[str(leaf * topo.leaf_size + off)] = 'D'
        for off in k_offsets:
            roles[str(leaf * topo.leaf_size + off)] = 'K'
    return roles, p_offsets, d_offsets, k_offsets


def hot_prefix_candidates(topo, round_index, decoder_leaf, k_count):
    hot_leaves = [(2 * round_index + j) % topo.leaf_count for j in range(5)]
    k_offsets = (
        6 + (round_index % 4),
        10 + (round_index % 3),
    )
    candidates = []
    for leaf in hot_leaves:
        if leaf == decoder_leaf:
            continue
        for off in k_offsets:
            candidates.append(leaf * topo.leaf_size + off)
    return candidates[:k_count]


def generate_kv(scenario, seed, duration, target_load, topo, output_trace, output_manifest):
    if scenario not in KV_SCENARIOS:
        raise ValueError(f'unknown KV scenario {scenario}')
    rng = random.Random(seed)
    roles, p_offsets, d_offsets, k_offsets = kv_roles(topo)
    request_size = KIB
    response_size = 256 * KIB
    store_size = 256 * KIB
    decode_request_size = KIB
    decode_response_size = 4 * KIB

    if scenario == 'kv_hit_fetch_fanin':
        fanin = 16
        include_store = False
        include_decode = False
        bytes_per_leaf = 2 * fanin * response_size
    elif scenario == 'kv_miss_store_fetch':
        fanin = 8
        include_store = True
        include_decode = False
        bytes_per_leaf = 2 * fanin * (store_size + response_size)
    elif scenario == 'kv_mixed_pd_shard_straggler':
        fanin = 8
        include_store = True
        include_decode = True
        bytes_per_leaf = 2 * fanin * (store_size + response_size)
    else:  # hot prefix affinity
        fanin = 8
        include_store = False
        include_decode = False
        bytes_per_leaf = 2 * fanin * response_size

    period = topo.period_for_bytes_per_leaf(bytes_per_leaf, target_load)
    request_gap = 4e-6
    store_ready_gap = 28e-6
    store_fetch_gap = 32e-6
    tail_guard = max(request_gap, store_fetch_gap) + 35e-6
    rounds = rounds_for(duration, period, tail_guard)
    builder = FlowRecordBuilder()

    for round_index in range(rounds):
        phase = BASE_T + round_index * period
        for leaf in range(topo.leaf_count):
            for d_index, d_off in enumerate(d_offsets):
                decoder = leaf * topo.leaf_size + d_off
                request_id = f'req-{round_index}-{leaf}-{d_index}'
                if scenario == 'kv_hot_prefix_affinity':
                    shards = hot_prefix_candidates(topo, round_index, leaf, fanin)
                else:
                    candidates = topo.remote_k_shards(decoder, k_offsets)
                    shards = rng.sample(candidates, fanin)

                request_ids = {}
                store_ids = {}
                for idx, shard in enumerate(shards):
                    block_id = (
                        f'hot-prefix-{round_index}-{idx}'
                        if scenario == 'kv_hot_prefix_affinity'
                        else f'{request_id}-block-{idx}')
                    if include_store:
                        p_off = p_offsets[idx % len(p_offsets)]
                        prefill = leaf * topo.leaf_size + p_off
                        store_ids[shard] = builder.add(
                            prefill, shard, store_size, phase,
                            phase='store', operation='kv_store',
                            round_id=f'round-{round_index}', request_id=request_id,
                            block_id=block_id, shard_id=shard)
                    request_time = phase + (store_ready_gap if include_store else 0)
                    request_ids[shard] = builder.add(
                        decoder, shard, request_size, request_time,
                        phase='fetch', operation='kv_fetch_request',
                        round_id=f'round-{round_index}', request_id=request_id,
                        block_id=block_id, shard_id=shard, cache_hit=not include_store)

                for idx, shard in enumerate(shards):
                    block_id = (
                        f'hot-prefix-{round_index}-{idx}'
                        if scenario == 'kv_hot_prefix_affinity'
                        else f'{request_id}-block-{idx}')
                    response_time = phase + (store_fetch_gap if include_store else request_gap)
                    is_straggler = (
                        scenario == 'kv_mixed_pd_shard_straggler'
                        and rng.random() < 0.20)
                    if is_straggler:
                        response_time += 20e-6
                    depends = [request_ids[shard]]
                    if include_store:
                        depends.append(store_ids[shard])
                    builder.add(
                        shard, decoder, response_size, response_time,
                        depends_on=depends,
                        phase='fetch_response', operation='kv_fetch_response',
                        round_id=f'round-{round_index}', request_id=request_id,
                        block_id=block_id, shard_id=shard,
                        cache_hit=not include_store, straggler=is_straggler,
                        output_tokens=64)

                if include_decode:
                    decode_shard = shards[0]
                    req_tmp = builder.add(
                        decoder, decode_shard, decode_request_size, phase + 8e-6,
                        phase='decode', operation='decode_request',
                        round_id=f'round-{round_index}', request_id=request_id,
                        shard_id=decode_shard)
                    builder.add(
                        decode_shard, decoder, decode_response_size, phase + 12e-6,
                        depends_on=[req_tmp],
                        phase='decode_response', operation='decode_response',
                        round_id=f'round-{round_index}', request_id=request_id,
                        shard_id=decode_shard, output_tokens=1)

    params = {
        'model': 'production-distribution-derived causal synthetic KV suite',
        'fanin': fanin,
        'request_size_bytes': request_size,
        'response_size_bytes': response_size,
        'store_size_bytes': store_size if include_store else 0,
        'period_s': period,
        'request_gap_s': request_gap,
        'store_ready_gap_s': store_ready_gap if include_store else 0,
        'rounds': rounds,
        'decode_tokens_per_fetch_request': 64,
    }
    manifest = {
        'schema_version': 1,
        'workload_family': 'kvcache',
        'workload_id': 'kv_cache_serving',
        'scenario': scenario,
        'seed': seed,
        'world': topo.world,
        'duration_s': duration,
        'target_load': target_load,
        'load_basis': 'tor_uplink',
        'generator': 'traffic_gen/supplemental_gen.py',
        'params': params,
        'roles': roles,
        'dependencies': [],
    }
    manifest['offered_load_estimate'] = {}
    flows = builder.write(output_trace, output_manifest, manifest)
    estimate = offered_load_estimate(flows, topo, duration, period, roles)
    import json
    from manifest_writer import write_manifest
    manifest = json.loads(open(output_manifest).read())
    manifest['offered_load_estimate'] = estimate
    write_manifest(manifest, output_manifest)
    print(f'wrote {len(flows)} KV-cache flows to {output_trace}')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--family', required=True, choices=('kvcache',))
    ap.add_argument('--scenario', required=True)
    ap.add_argument('--world', type=int, default=128)
    ap.add_argument('--seed', type=int, default=10)
    ap.add_argument('--duration', type=float, default=0.002)
    ap.add_argument('--target-load', type=float, default=0.9)
    ap.add_argument('--output', required=True)
    ap.add_argument('--manifest', required=True)
    args = ap.parse_args()
    topo = TopologyPlan(world=args.world)
    generate_kv(args.scenario, args.seed, args.duration, args.target_load,
                topo, args.output, args.manifest)


if __name__ == '__main__':
    main()
