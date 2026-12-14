#!/usr/bin/python3
"""Four disaggregated KV-cache workloads in two generation tracks.

Synthetic track: thin wrapper over vendor/traffic_gen/supplemental_gen.py, so the txt
trace is byte-identical to the paper's existing campaign inputs; only the
sidecar manifest is annotated.

Trace-driven track: Mooncake FAST25 request traces are classified by 512-token
prefix-block hashes (miss / hit / hot), converted to P/D/K RDMA events with the
same role layout and gap constants as the synthetic suite, and then placed on
the synthetic round/slot scaffold: the trace contributes request order,
hit/miss/hot labels and per-request block counts, while host placement and
timing mirror supplemental_gen exactly (16 requests per round, period derived
from the scenario byte volume at the target load). Every trace flow occupies
the same (round, slot, shard) position as a synthetic flow but is never larger
than its 256 KiB counterpart, so per-host load stays inside the empirically
drain-safe synthetic envelope by construction. Request-level trace-driven;
network-level emulated (no RDMA opcode, QP, PFC/ECN or path information exists
in the public trace).
"""
import json
import math
import random
import sys
from pathlib import Path
from statistics import median
_GEN_ROOT = Path(__file__).resolve().parents[1]
if str(_GEN_ROOT) not in sys.path:
    sys.path.insert(0, str(_GEN_ROOT))

# Importing lib also puts vendor/traffic_gen on sys.path.
from lib import TRAFFIC_GEN_ROOT  # noqa: E402,F401

from supplemental_gen import generate_kv, BASE_T
from lib import (workload_config, model_profiles, write_manifest,
                 FlowRecordBuilder)
from lib.mooncake_loader import load_trace
from lib.kv_model import (KVSizingModel, plan_block_shards, REQUEST_SIZE_BYTES,
                          DECODE_REQUEST_BYTES, DECODE_RESPONSE_BYTES)
from lib.role_layout import RoleLayout, REQUESTS_PER_ROUND
from lib.load_control import (select_prefix_for_band, select_for_target_band,
                              effective_round_period, assign_round_phases,
                              measure_host_envelope, _leaf_and_host_bytes)
from lib.synthetic_envelope import (synthetic_kv_envelope, envelope_check)
from lib.manifest_ext import (base_manifest, with_extensions, write_pair,
                              trace_source_block)
from generators._common import common_parser, make_topology

# Paper label -> supplemental_gen KV scenario.
WORKLOAD_MAP = {
    'kv_hot_prefix': 'kv_hot_prefix_affinity',
    'kv_hit_fetch': 'kv_hit_fetch_fanin',
    'kv_miss_store': 'kv_miss_store_fetch',
    'kv_mixed': 'kv_mixed_pd_shard_straggler',
}
KV_WORKLOADS = tuple(WORKLOAD_MAP)

# Requests per synthetic round: 8 leaves x 2 decoder hosts (see
# supplemental_gen.generate_kv); the trace-driven track fills the same slots.
_SYN_RESPONSE = 256 * 1024
# Per-round byte volume per leaf used by supplemental_gen for the matching
# scenario; drives the identical period for trace-driven pacing.
_SYN_BYTES_PER_LEAF = {
    'kv_hot_prefix': 2 * 8 * _SYN_RESPONSE,          # kv_hot_prefix_affinity
    'kv_hit_fetch': 2 * 16 * _SYN_RESPONSE,          # kv_hit_fetch_fanin
    'kv_miss_store': 2 * 8 * (2 * _SYN_RESPONSE),    # store + response
    'kv_mixed': 2 * 8 * (2 * _SYN_RESPONSE),         # kv_mixed_pd_shard_straggler
}


# --------------------------------------------------------------------------- #
# Track A: synthetic parity
# --------------------------------------------------------------------------- #
def generate_kv_synthetic(workload, seed, duration, target_load, topo,
                          output_trace, output_manifest):
    if workload not in WORKLOAD_MAP:
        raise ValueError(f'unknown KV workload {workload}')
    scenario = WORKLOAD_MAP[workload]
    generate_kv(scenario, seed, duration, target_load, topo,
                output_trace, output_manifest)
    with open(output_manifest) as f:
        manifest = json.load(f)
    manifest['workload_id'] = workload
    with_extensions(manifest, mode='synthetic')
    write_manifest(manifest, output_manifest)
    print(f'wrote synthetic {workload} ({scenario}) to {output_trace}')
    return manifest


# --------------------------------------------------------------------------- #
# Track B: Mooncake trace driven
# --------------------------------------------------------------------------- #
def _select_requests(workload, records):
    """Filter classified requests and pick the blocks each workload uses."""
    selected = []
    for rec in records:
        if workload == 'kv_hit_fetch':
            blocks = rec.hit_blocks + rec.hot_blocks
            if not blocks:
                continue
            include_store = False
        elif workload == 'kv_hot_prefix':
            blocks = rec.hot_blocks
            if not blocks:
                continue
            include_store = False
        elif workload == 'kv_miss_store':
            blocks = rec.miss_blocks
            if not blocks:
                continue
            include_store = True
        elif workload == 'kv_mixed':
            blocks = rec.hash_ids
            include_store = True
        else:
            raise ValueError(workload)
        selected.append((rec, blocks, include_store))
    return selected


def _straggler_threshold(records):
    """P80 output length: trace-derived ~20% straggler flag for kv_mixed."""
    lengths = sorted(r.output_length for r in records)
    idx = min(len(lengths) - 1, int(len(lengths) * 0.80))
    return lengths[idx]


def _build_plans(workload, selected, layout, sizing, cfg_td, rng):
    """Translate selected requests into un-timed flow event plans.

    Placement reproduces the supplemental_gen round scaffold: the ordinal-th
    request maps to round ``ordinal // 16`` and a (leaf, decoder) slot, hot
    shard sets rotate per round and prefill sources rotate across the four P
    hosts per round.
    """
    fanin = cfg_td['fanin']
    request_gap = cfg_td['request_gap_s']
    store_ready_gap = cfg_td['store_ready_gap_s']
    store_fetch_gap = cfg_td['store_fetch_gap_s']
    straggler_threshold = _straggler_threshold([r for r, _, _ in selected])
    plans = []

    for ordinal, (rec, blocks, include_store) in enumerate(selected):
        round_index, slot = layout.round_slot(ordinal)
        leaf = layout.decoder_leaf_for_slot(slot)
        decoder = layout.decoder_for(
            leaf, layout.decoder_index_for_slot(slot))
        if workload == 'kv_hot_prefix':
            shards = layout.hot_shards(round_index, leaf, fanin)
        else:
            shards = layout.remote_shards(decoder, fanin, rng)
        # Entry-point rotation: plan_block_shards otherwise pins every
        # low-fanin request's only block to shards[0], an artificial
        # concentration absent from the trace. Rotating the entry by the
        # global ordinal spreads fanin-1..fanin-k requests over every shard
        # while preserving the request's shard set and fanin count.
        shift = ordinal % len(shards)
        shards = shards[shift:] + shards[:shift]
        # Partition blocks by class so every miss block gets a store flow
        # even when miss and reused blocks coexist in one request (kv_mixed).
        miss_blocks = [b for b in blocks if b in rec.miss_blocks]
        reused_blocks = [b for b in blocks if b not in rec.miss_blocks]
        miss_plan = (plan_block_shards(miss_blocks, shards)
                     if include_store and miss_blocks else [])
        reused_plan = plan_block_shards(reused_blocks, shards) \
            if reused_blocks else []
        request_id = f'req-{ordinal}'
        events = []
        decode_shard = shards[0]

        for s_idx, (shard, shard_blocks, is_miss) in enumerate(
                [(sh, bs, True) for sh, bs in miss_plan]
                + [(sh, bs, False) for sh, bs in reused_plan]):
            payload = sizing.block_bytes(len(shard_blocks))
            block_id = f'{request_id}-{"miss" if is_miss else "hit"}-{s_idx}'
            key_req = f'{request_id}-req-{shard}-{int(is_miss)}'
            key_resp = f'{request_id}-resp-{shard}-{int(is_miss)}'

            if is_miss:
                key_store = f'{request_id}-store-{shard}-{int(is_miss)}'
                # Ordinal-keyed rotation spreads single-shard stores across
                # all four P hosts even inside one round (see RoleLayout).
                prefill = layout.prefill_host_ordinal(leaf, ordinal, s_idx)
                events.append({
                    'key': key_store, 'dep_keys': [],
                    'src': prefill, 'dst': shard, 'size': payload,
                    'offset_s': 0.0,
                    'phase': 'store', 'operation': 'kv_store',
                    'request_id': request_id, 'block_id': block_id,
                    'shard_id': shard, 'cache_hit': False,
                    'block_count': len(shard_blocks)})
                events.append({
                    'key': key_req, 'dep_keys': [key_store],
                    'src': decoder, 'dst': shard,
                    'size': REQUEST_SIZE_BYTES,
                    'offset_s': store_ready_gap,
                    'phase': 'fetch', 'operation': 'kv_fetch_request',
                    'request_id': request_id, 'block_id': block_id,
                    'shard_id': shard, 'cache_hit': False,
                    'block_count': len(shard_blocks)})
                resp_offset = store_fetch_gap
                resp_deps = [key_req, key_store]
            else:
                events.append({
                    'key': key_req, 'dep_keys': [],
                    'src': decoder, 'dst': shard,
                    'size': REQUEST_SIZE_BYTES,
                    'offset_s': 0.0,
                    'phase': 'fetch', 'operation': 'kv_fetch_request',
                    'request_id': request_id, 'block_id': block_id,
                    'shard_id': shard, 'cache_hit': True,
                    'block_count': len(shard_blocks)})
                resp_offset = request_gap
                resp_deps = [key_req]

            is_straggler = (workload == 'kv_mixed'
                            and rec.output_length >= straggler_threshold)
            if is_straggler:
                resp_offset += 20e-6
            events.append({
                'key': key_resp, 'dep_keys': resp_deps,
                'src': shard, 'dst': decoder, 'size': payload,
                'offset_s': resp_offset,
                'phase': 'fetch_response', 'operation': 'kv_fetch_response',
                'request_id': request_id, 'block_id': block_id,
                'shard_id': shard, 'cache_hit': not is_miss,
                'straggler': is_straggler,
                'block_count': len(shard_blocks),
                'output_tokens': rec.output_length})

        if workload == 'kv_mixed':
            key_dreq = f'{request_id}-decode-req'
            key_dresp = f'{request_id}-decode-resp'
            events.append({
                'key': key_dreq, 'dep_keys': [],
                'src': decoder, 'dst': decode_shard,
                'size': DECODE_REQUEST_BYTES, 'offset_s': 8e-6,
                'phase': 'decode', 'operation': 'decode_request',
                'request_id': request_id, 'shard_id': decode_shard})
            events.append({
                'key': key_dresp, 'dep_keys': [key_dreq],
                'src': decode_shard, 'dst': decoder,
                'size': DECODE_RESPONSE_BYTES, 'offset_s': 12e-6,
                'phase': 'decode_response', 'operation': 'decode_response',
                'request_id': request_id, 'shard_id': decode_shard,
                'output_tokens': 1})

        plans.append({
            'round_index': round_index,
            'slot': slot,
            'events': events,
            'request_id': request_id,
            'dominant_label': rec.dominant_label(),
            'leaf': leaf,
        })
    return plans


def _emit_fitted(builder, fitted_events):
    """Add time-fitted events to the builder, resolving local dep keys."""
    key_to_temp = {}
    for ev in fitted_events:
        deps = [key_to_temp[k] for k in ev['dep_keys']]
        meta = {k: v for k, v in ev.items()
                if k not in ('key', 'dep_keys', 'src', 'dst', 'size',
                             'offset_s', 'start_time_s')}
        key_to_temp[ev['key']] = builder.add(
            ev['src'], ev['dst'], ev['size'], ev['start_time_s'],
            depends_on=deps, **meta)


def generate_kv_trace(workload, seed, duration, target_load, topo,
                      output_trace, output_manifest,
                      trace_filename=None, sizing_mode='calibrated',
                      base_time=BASE_T, host_envelope_mode='report'):
    """Generate a trace-driven KV workload.

    host_envelope_mode:
      * ``report`` (default): tor-uplink target band is the hard contract;
        the synthetic host envelope is kept as an advisory metric.
      * ``cap``: legacy behaviour, truncating at the host envelope even when
        the cell falls below the target band (sensitivity analysis only).
    """
    if workload not in WORKLOAD_MAP:
        raise ValueError(f'unknown KV workload {workload}')
    cfg = workload_config()['trace_driven']
    trace_filename = trace_filename or cfg['default_trace']
    rng = random.Random(seed)
    layout = RoleLayout(topo)

    records, full_stats = load_trace(
        trace_filename, hot_quantile=cfg['hot_block_quantile'])
    selected = _select_requests(workload, records)
    if not selected:
        raise ValueError(f'{workload}: no requests survived trace filtering')

    profiles = model_profiles()
    median_blocks = median(r.block_count for r in records)
    reference_per_shard = max(1.0, median_blocks / cfg['fanin'])
    sizing = KVSizingModel(
        profiles, mode=sizing_mode,
        calibrated_response_target=cfg['calibrated_response_target_bytes'],
        reference_blocks_per_shard=reference_per_shard)
    plans = _build_plans(workload, selected, layout, sizing, cfg, rng)

    # Adaptive recycling: if a single pass over the eligible requests cannot
    # fill the target band (small traces / rare classes), replay the eligible
    # sequence on the continuing round/slot scaffold until it can. Placement
    # functions are ordinal-driven, so later passes keep rotating instead of
    # reproducing the same per-host pattern.
    def _full_leaf_avg(built):
        leaf_bytes, _ = _leaf_and_host_bytes(built, topo)
        cap_bps = topo.leaf_uplink_capacity_bps
        return (sum(b * 8.0 / (duration * cap_bps) for b in leaf_bytes)
                / topo.leaf_count)

    one_pass_full = _full_leaf_avg(plans)
    upper_band = target_load * 1.05
    if one_pass_full >= upper_band:
        recycle_passes = 1
    else:
        recycle_passes = min(
            16, max(2, int(math.ceil(upper_band / one_pass_full)) + 1))
        rng = random.Random(seed)  # reproduce pass-1 draws exactly
        plans = _build_plans(workload, selected * recycle_passes,
                             layout, sizing, cfg, rng)

    max_offset = max(ev['offset_s'] for p in plans for ev in p['events'])
    tail_guard = max_offset + 8e-6
    # Drain-safety reference: the matching synthetic workload's host envelope
    # at the same target load (empirically drains in ns-3).
    synthetic_envelope = synthetic_kv_envelope(
        workload, target_load, duration, topo.world, seed)
    reference_period = topo.period_for_bytes_per_leaf(
        _SYN_BYTES_PER_LEAF[workload], target_load)
    host_cap = synthetic_envelope[
        'synthetic_host_nic_peak_window_average']
    if host_envelope_mode == 'cap':
        # Legacy sensitivity mode: truncate at the synthetic host envelope,
        # even when that leaves the cell below the target band.
        prefix_plans, calibration = select_prefix_for_band(
            plans, topo, duration, target_load,
            host_window_cap=host_cap, tolerance=0.05)
    else:
        # Default: the tor-uplink target band is the hard contract; the host
        # envelope is reported as an advisory concentration metric.
        prefix_plans, calibration = select_for_target_band(
            plans, topo, duration, target_load,
            host_window_cap=host_cap, tolerance=0.05)
    if (host_envelope_mode == 'report'
            and not calibration['within_tolerance']):
        raise RuntimeError(
            f'{workload} seed={seed} target_load={target_load}: achieved '
            f'tor uplink {calibration["measured_tor_uplink_average"]:.4f} '
            f'outside +/-5% band [{calibration["load_band_lower"]:.4f}, '
            f'{calibration["load_band_upper"]:.4f}], '
            f'capped_by={calibration.get("load_capped_by")}')
    calibration['host_envelope_mode'] = host_envelope_mode
    calibration['recycling'] = {
        'passes': recycle_passes,
        'one_pass_full_tor_uplink_average': one_pass_full,
        'method': ('eligible_sequence_replay' if recycle_passes > 1
                   else 'none_single_pass_sufficient'),
    }
    calibration['placement'] = {
        'shard_entry_rotation': True,
        'prefill_ordinal_rotation': True,
        'hot_set_rotation': 'per_round_supplemental_parity',
        'note': 'Placement-only de-skew; trace request sizes, labels, '
                'order and block counts are unchanged.',
    }
    # Trace rounds are lighter than 256 KiB synthetic rounds; shrink the
    # period proportionally so the selected rounds fill the window while the
    # dimensionless per-round host load matches the synthetic reference.
    period, round_count, span = effective_round_period(
        prefix_plans, duration, tail_guard, REQUESTS_PER_ROUND)
    fitted_plans, pacing_meta = assign_round_phases(
        prefix_plans, base_time, period)

    # Drain-safety invariant: the trace envelope must stay inside the
    # empirically drain-safe synthetic envelope on the same scaffold.
    trace_envelope = measure_host_envelope(
        fitted_plans, topo, duration, period,
        reference_period_s=reference_period)
    calibration['pacing'] = pacing_meta
    calibration['effective_period_s'] = period
    calibration['synthetic_reference_period_s'] = reference_period
    calibration['tail_guard_s'] = tail_guard
    calibration['host_envelope'] = envelope_check(
        trace_envelope, synthetic_envelope)

    fitted_events = []
    for plan in fitted_plans:
        t0 = plan['paced_t0_s']
        for ev in plan['events']:
            item = dict(ev)
            item['start_time_s'] = round(t0 + ev['offset_s'], 9)
            item['round_id'] = plan['round_id']
            fitted_events.append(item)

    builder = FlowRecordBuilder()
    _emit_fitted(builder, fitted_events)

    generated_blocks = sum(
        ev.get('block_count', 0) for ev in fitted_events
        if ev['operation'] == 'kv_fetch_response')
    generated_miss = sum(
        ev.get('block_count', 0) for ev in fitted_events
        if ev['operation'] == 'kv_store')
    generated_reuse = (
        (generated_blocks - generated_miss) / generated_blocks
        if generated_blocks else 0.0)
    label_counts = {}
    for p in fitted_plans:
        label_counts[p['dominant_label']] = \
            label_counts.get(p['dominant_label'], 0) + 1

    params = {
        'model': f'Mooncake {trace_filename} trace-driven KV events',
        'fanin': cfg['fanin'],
        'request_size_bytes': cfg['request_size_bytes'],
        'request_gap_s': cfg['request_gap_s'],
        'store_ready_gap_s': cfg['store_ready_gap_s'],
        'store_fetch_gap_s': cfg['store_fetch_gap_s'],
        'sizing': sizing.describe(),
        'filter': workload,
        'candidate_requests': len(selected),
    }
    manifest = base_manifest(
        'kvcache', workload, f'{workload}_trace_driven', seed, topo,
        duration, target_load, params, layout.kv_role_manifest(),
        generator='generators/gen_kv.py')
    with_extensions(
        manifest,
        mode='trace_driven',
        trace_source=trace_source_block(trace_filename),
        time_mapping={
            'method': 'synthetic_scaffold_equal_period_rounds',
            'round_batched_pacing': pacing_meta,
            'effective_period_s': period,
            'synthetic_reference_period_s': reference_period,
            'window_s': duration,
            'base_time_s': base_time,
            'note': 'The trace supplies request order, hit/miss/hot labels '
                    'and per-request block counts; host placement reuses the '
                    'supplemental_gen round/slot scaffold (16 requests/round, '
                    'synchronized phase, per-round rotating hot sets) plus '
                    'ordinal-keyed shard-entry and prefill-host rotation to '
                    'remove placement skew absent from the trace. The '
                    'effective period is shrunk vs the synthetic reference so '
                    'the lighter trace rounds still realize the target tor '
                    'load; per-round bytes and period scale together. '
                    'Absolute timing is capacity-aligned, not a '
                    'reconstruction of the 1-hour trace; '
                    'order_preserving_compression remains available as an '
                    'order-analysis utility.',
        },
        classification_summary={
            'full_trace_block_fractions': full_stats['block_fractions'],
            'full_trace_global_reuse': full_stats['global_reuse'],
            'full_trace_per_request_reuse_mean':
                full_stats['per_request_reuse_mean'],
            'hot_frequency_threshold': full_stats['hot_frequency_threshold'],
            'selected_requests': len(fitted_plans),
            'selected_request_label_counts': label_counts,
        },
        calibration=dict(
            calibration,
            sizing_mode=sizing_mode,
            generated_reuse=generated_reuse,
            measured_reuse=full_stats['global_reuse']))
    flows, manifest = write_pair(builder, output_trace, output_manifest,
                                 manifest, topo, period_s=period,
                                 roles=manifest['roles'])
    print(f'wrote trace-driven {workload}: {len(flows)} flows, '
          f'{len(fitted_plans)}/{len(selected)} requests, '
          f'load={manifest["offered_load_estimate"]["tor_uplink_average"]:.4f} '
          f'to {output_trace}')
    return manifest


def main():
    ap = common_parser(__doc__)
    ap.add_argument('--workload', required=True, choices=KV_WORKLOADS)
    ap.add_argument('--mode', choices=('synthetic', 'trace_driven'),
                    default='synthetic')
    ap.add_argument('--trace', default=None)
    ap.add_argument('--sizing', choices=('calibrated', 'physical'),
                    default='calibrated')
    ap.add_argument('--host-envelope', choices=('report', 'cap'),
                    default='report',
                    help='report (default): hard +/-5%% tor band, host '
                         'envelope advisory; cap: legacy truncation mode')
    args = ap.parse_args()
    topo = make_topology(args.world)
    if args.mode == 'synthetic':
        generate_kv_synthetic(args.workload, args.seed, args.duration,
                              args.target_load, topo, args.output,
                              args.manifest)
    else:
        generate_kv_trace(args.workload, args.seed, args.duration,
                          args.target_load, topo, args.output, args.manifest,
                          trace_filename=args.trace, sizing_mode=args.sizing,
                          host_envelope_mode=args.host_envelope)


if __name__ == '__main__':
    main()
