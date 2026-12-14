"""Timeline scaffolding and load calibration for trace-driven requests.

The Mooncake traces span one hour while the ns-3 measurement window is 2 ms
and contain no RDMA-level timing, so the trace-driven track deliberately does
NOT attempt to reconstruct arrivals. The design has three pieces:

1. *Placement* (see :mod:`lib.role_layout`): request ordinal ``i`` occupies
   round ``i // 16`` and a (leaf, decoder) slot on the exact round/slot
   scaffold used by ``vendor/traffic_gen/supplemental_gen.py``. Hot shard sets rotate
   per round and prefill sources rotate across the four P hosts per round.
2. *Selection* (:func:`select_prefix_for_band`): largest trace-order prefix
   whose average tor-uplink load reaches the target +/-tolerance band while
   the busiest host window-average NIC load stays inside the empirically
   drain-safe synthetic envelope. The window metric is period-independent.
3. *Pacing* (:func:`assign_round_phases`): the selected rounds fill the
   effective window with an equal-period phase ``P' = span / round_count``.
   Trace rounds carry fewer bytes than the 256 KiB synthetic rounds, so both
   the per-round byte volume and the period shrink by the same ratio and the
   dimensionless per-round host load (the PFC/MMU-relevant quantity) matches
   the synthetic suite that ns-3 is known to drain.

``order_preserving_compression`` remains available as a tested order-analysis
utility on the raw timestamps but no longer drives send timing.

P0 update (2026-12): the host-window cap in the legacy
:func:`select_prefix_for_band` systematically underloaded hot-prefix /
miss-store cells because window-average host load is non-monotonic in prefix
length. The default path is now :func:`select_for_target_band`, where the
tor-uplink band is the hard contract and the host envelope is an advisory
concentration metric; the legacy selector remains available behind
``--host-envelope cap`` for sensitivity analyses.
"""


def _quantile(values, q):
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(len(ordered) * q))
    return ordered[idx]


def order_preserving_compression(timestamps_ms, gap_quantile_clip=0.95,
                                 spread_within_bucket=True):
    """Return per-request relative positions in [0, 1].

    Requests sharing one timestamp (the Mooncake trace has 1-ms resolution; up
    to ~26 requests can share one ms) would otherwise map to one instant and
    trigger synchronized fan-in bursts of hundreds of flows. Their true
    sub-ms ordering is unknowable, so requests inside one timestamp bucket are
    spread uniformly across the bucket's width while global order across
    buckets is preserved.
    """
    n = len(timestamps_ms)
    if n == 1:
        return [0.0]
    if not spread_within_bucket:
        gaps = [timestamps_ms[i] - timestamps_ms[i - 1] for i in range(1, n)]
        clipped_gap = _quantile(gaps, gap_quantile_clip)
        gaps = [min(g, clipped_gap) for g in gaps]
        cumulative = [0.0]
        total = 0.0
        for g in gaps:
            total += g
            cumulative.append(total)
        if total <= 0:
            return [i / (n - 1) for i in range(n)]
        return [c / total for c in cumulative]

    # Group arrivals by distinct timestamp, preserving arrival order.
    groups = []  # (timestamp, [request indices])
    for idx, ts in enumerate(timestamps_ms):
        if groups and groups[-1][0] == ts:
            groups[-1][1].append(idx)
        else:
            groups.append((ts, [idx]))
    if len(groups) == 1:
        return [i / (n - 1) if n > 1 else 0.0 for i in range(n)]

    raw_gaps = [groups[g][0] - groups[g - 1][0]
                for g in range(1, len(groups))]
    clipped_gap = _quantile(raw_gaps, gap_quantile_clip)
    group_gaps = [min(g, clipped_gap) for g in raw_gaps]
    # The final timestamp bucket reuses the mean gap as its width so its
    # requests also have room to spread; reserve that width up front to keep
    # every position strictly inside [0, 1].
    last_gap = sum(group_gaps) / len(group_gaps)
    total = float(sum(group_gaps) + last_gap)
    if total <= 0:
        return [i / (n - 1) for i in range(n)]
    widths = [g / total for g in group_gaps] + [last_gap / total]

    positions = [0.0] * n
    cursor = 0.0
    for g_idx, (_ts, indices) in enumerate(groups):
        width = widths[g_idx]
        k = len(indices)
        for j, req_idx in enumerate(indices):
            positions[req_idx] = cursor + (j + 0.5) / k * width
        cursor += width
    return positions


def _leaf_and_host_bytes(plans, topo):
    leaf_bytes = [0] * topo.leaf_count
    host_bytes = [0] * topo.world
    for plan in plans:
        for ev in plan['events']:
            host_bytes[ev['src']] += ev['size']
            leaf_bytes[topo.leaf_of(ev['src'])] += ev['size']
    return leaf_bytes, host_bytes


def select_prefix_for_band(plans, topo, duration_s, target_load,
                           host_window_cap, tolerance=0.05):
    """Largest trace-order prefix meeting the leaf band and host-window cap.

    ``host_window_cap`` is the busiest-host window-average NIC load of the
    matching synthetic workload at the same target (the empirically
    drain-safe envelope). It is a period-independent fluid drainability bound.
    The leaf average is calibrated to the target tor-uplink load.

    ``load_capped_by`` is set when the host envelope binds before the leaf
    band can be reached, so manifests can declare the constraint honestly
    instead of silently mislabelling an underloaded trace.
    """
    if not plans:
        raise ValueError('no request plans to select')
    upper = target_load * (1.0 + tolerance)
    lower = target_load * (1.0 - tolerance)

    def measure(n):
        leaf_bytes, host_bytes = _leaf_and_host_bytes(plans[:n], topo)
        leaf_loads = [b * 8.0 / (duration_s * topo.leaf_uplink_capacity_bps)
                      for b in leaf_bytes]
        host_loads = [b * 8.0 / (duration_s * topo.host_rate_bps)
                      for b in host_bytes]
        return (sum(leaf_loads) / topo.leaf_count, max(host_loads),
                leaf_bytes, host_bytes)

    lo, hi = 1, len(plans)
    iterations = 0
    while lo < hi:
        iterations += 1
        mid = (lo + hi + 1) // 2
        leaf_avg, host_peak, _, _ = measure(mid)
        if leaf_avg <= upper and host_peak <= host_window_cap:
            lo = mid
        else:
            hi = mid - 1
    n = lo
    leaf_avg, host_peak, leaf_bytes, host_bytes = measure(n)
    # Distinguish "trace does not contain enough eligible bytes" from "the
    # drain-safe host envelope binds first": measure the leaf volume the full
    # candidate set would offer without the host constraint.
    full_leaf_avg, _full_host, _, _ = measure(len(plans))
    capped_by = None
    if leaf_avg < lower:
        capped_by = ('trace_request_volume' if full_leaf_avg < lower
                     else 'host_envelope')
    return plans[:n], {
        'target_load': target_load,
        'measured_tor_uplink_average': leaf_avg,
        'within_tolerance': lower <= leaf_avg <= upper,
        'tolerance': tolerance,
        'load_band_lower': lower,
        'load_band_upper': upper,
        'load_capped_by': capped_by,
        'host_window_cap': host_window_cap,
        'measured_host_nic_peak_window': host_peak,
        'host_constraint_binding': capped_by == 'host_envelope',
        'full_candidate_tor_uplink_average': full_leaf_avg,
        'selected_requests': n,
        'candidate_requests': len(plans),
        'search_iterations': iterations,
        'bytes_by_leaf': leaf_bytes,
        'bytes_by_host_peak': max(host_bytes),
    }


def select_for_target_band(plans, topo, duration_s, target_load,
                           host_window_cap, tolerance=0.05):
    """Largest trace-order prefix meeting the leaf target band (hard gate).

    The host envelope is *advisory*, not a truncation constraint. Window-
    average host load is non-monotonic in prefix length (per-round rotation
    spreads load as coverage grows), so capping on it makes the legacy
    selector stop at short, poorly rotated prefixes and systematically
    underload hot-prefix / miss-store cells (observed -9 % to -52 %). The
    tor-uplink average is monotone in n, so binary search on it is exact.

    The returned report keeps every legacy field (same manifest schema) and
    adds ``host_envelope_ratio`` / ``host_envelope_binding_advisory`` so the
    excess concentration is disclosed rather than hidden; drainability at
    these concentrations is validated end-to-end in ns-3, not assumed.
    """
    if not plans:
        raise ValueError('no request plans to select')
    upper = target_load * (1.0 + tolerance)
    lower = target_load * (1.0 - tolerance)

    def measure(n):
        leaf_bytes, host_bytes = _leaf_and_host_bytes(plans[:n], topo)
        leaf_loads = [b * 8.0 / (duration_s * topo.leaf_uplink_capacity_bps)
                      for b in leaf_bytes]
        host_loads = [b * 8.0 / (duration_s * topo.host_rate_bps)
                      for b in host_bytes]
        return (sum(leaf_loads) / topo.leaf_count, max(host_loads),
                leaf_bytes, host_bytes)

    def leaf_average(n):
        leaf_bytes, _ = _leaf_and_host_bytes(plans[:n], topo)
        return sum(b * 8.0 / (duration_s * topo.leaf_uplink_capacity_bps)
                   for b in leaf_bytes) / topo.leaf_count

    lo, hi = 1, len(plans)
    iterations = 0
    while lo < hi:
        iterations += 1
        mid = (lo + hi + 1) // 2
        if leaf_average(mid) <= upper:
            lo = mid
        else:
            hi = mid - 1
    n = lo
    leaf_avg, host_peak, leaf_bytes, host_bytes = measure(n)
    full_leaf_avg = leaf_average(len(plans))
    capped_by = 'trace_request_volume' if leaf_avg < lower else None
    eps = 1e-12
    return plans[:n], {
        'target_load': target_load,
        'measured_tor_uplink_average': leaf_avg,
        'within_tolerance': lower <= leaf_avg <= upper,
        'tolerance': tolerance,
        'load_band_lower': lower,
        'load_band_upper': upper,
        'load_capped_by': capped_by,
        'selection_policy': 'target_band_first',
        'host_window_cap': host_window_cap,
        'measured_host_nic_peak_window': host_peak,
        'host_envelope_ratio': host_peak / max(host_window_cap, eps),
        'host_envelope_binding_advisory': host_peak > host_window_cap + eps,
        # Legacy keys retained so existing manifest consumers keep working.
        'host_constraint_binding': False,
        'full_candidate_tor_uplink_average': full_leaf_avg,
        'selected_requests': n,
        'candidate_requests': len(plans),
        'search_iterations': iterations,
        'bytes_by_leaf': leaf_bytes,
        'bytes_by_host_peak': max(host_bytes),
    }


def effective_round_period(selected_plans, window_s, tail_guard_s,
                           requests_per_round):
    """Equal-period cadence that schedules every selected round in-window."""
    span = window_s - tail_guard_s
    if span <= 0:
        raise ValueError('tail guard exhausts the simulation window')
    round_count = max(
        1, (len(selected_plans) + requests_per_round - 1)
        // requests_per_round)
    return span / round_count, round_count, span


def assign_round_phases(selected_plans, base_time_s, period_s):
    """Stamp each plan with its period-aligned round phase.

    Plans already carry a scaffold ``round_index`` (assigned in
    :mod:`lib.role_layout`); every request in a round shares one synchronized
    phase, matching supplemental_gen's round structure.
    """
    if not selected_plans:
        raise ValueError('no selected plans to phase')
    kept = []
    round_ids = set()
    for plan in selected_plans:
        round_index = plan['round_index']
        round_ids.add(round_index)
        stamped = dict(plan)
        stamped['paced_t0_s'] = round(
            base_time_s + round_index * period_s, 9)
        stamped['round_id'] = f'td-round-{round_index}'
        kept.append(stamped)
    meta = {
        'pacing_method': 'synthetic_scaffold_equal_period_rounds',
        'effective_period_s': period_s,
        'round_count': len(round_ids),
        'max_round_index': max(round_ids),
        'synchronized_phase': True,
        'base_time_s': base_time_s,
    }
    return kept, meta


def measure_host_envelope(plans, topo, duration_s, effective_period_s,
                          reference_period_s=None):
    """Busiest-host window load and busiest per-round burst.

    Window average tests fluid drainability (must stay below line rate). The
    per-round burst is reported on two time bases: normalized by the effective
    period (the queueing pressure the simulator actually sees round to round)
    and by the synthetic reference period (an apples-to-apples burst-size
    comparison with the drain-proven synthetic suite, since the trace
    effective period is shrunk in proportion to its lighter rounds).
    """
    host_bytes = [0] * topo.world
    round_host_bytes = {}
    for plan in plans:
        round_id = plan.get('round_id', f'r{plan["round_index"]}')
        for ev in plan['events']:
            host_bytes[ev['src']] += ev['size']
            bucket = round_host_bytes.setdefault(
                (round_id, ev['src']), 0)
            round_host_bytes[(round_id, ev['src'])] = bucket + ev['size']
    host_window_loads = [b * 8.0 / (duration_s * topo.host_rate_bps)
                         for b in host_bytes]
    peak_round_bytes = max(round_host_bytes.values())         if round_host_bytes else 0
    out = {
        'host_nic_peak_window_average': max(host_window_loads),
        'host_nic_peak_per_round_effective_period':
            peak_round_bytes * 8.0
            / (effective_period_s * topo.host_rate_bps),
        'peak_round_bytes': peak_round_bytes,
        'bytes_by_host_peak': max(host_bytes),
    }
    if reference_period_s is not None:
        out['host_nic_peak_per_round_reference_period'] = (
            peak_round_bytes * 8.0
            / (reference_period_s * topo.host_rate_bps))
    return out
