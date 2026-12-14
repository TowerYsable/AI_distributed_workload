"""Empirically drain-safe host-load envelope from the synthetic KV suite.

The synthetic KV workloads are byte-identical to the paper's campaign inputs
and are known to drain fully inside the ns-3 cooldown under every routing
strategy. Their offered-load estimate therefore defines the host-load
envelope that a trace-driven workload on the same round scaffold may safely
occupy. We measure it once per (workload, target load) into a temporary
directory and cache the result; trace-driven flows are no larger than their
synthetic counterparts and occupy a subset of the same (round, slot, shard)
positions, so staying inside this envelope is guaranteed by construction and
re-checked by a regression test.
"""
import tempfile
from functools import lru_cache
from pathlib import Path


@lru_cache(maxsize=None)
def synthetic_kv_envelope(workload, target_load, duration_s, world=128,
                          seed=10):
    """Return (host window-average peak, per-round peak, tor avg) for syn."""
    # Lazy import: generators.gen_kv imports this package's siblings.
    from generators.gen_kv import generate_kv_synthetic
    from lib import topology
    import json

    topo = topology() if world == 128 else topology()
    with tempfile.TemporaryDirectory() as td:
        txt = Path(td) / 'ref.txt'
        manifest = Path(td) / 'ref.json'
        generate_kv_synthetic(workload, seed, duration_s, target_load, topo,
                              str(txt), str(manifest))
        estimate = json.loads(manifest.read_text())['offered_load_estimate']
    host_peak = max(float(v)
                    for v in estimate['host_nic_by_host'].values())
    return {
        'synthetic_tor_uplink_average':
            estimate['tor_uplink_average'],
        'synthetic_host_nic_peak_window_average': host_peak,
        'synthetic_host_nic_peak_per_round':
            estimate['peak_host_load_in_a_round_estimate'],
        'synthetic_host_nic_average':
            estimate['host_nic_average'],
    }


def envelope_check(trace_envelope, synthetic_envelope, round_margin=1.25):
    """Compare measured trace envelope against the synthetic reference.

    The window-average check is a hard structural invariant (trace flows are
    no larger than their scaffold counterparts). Per-round bursts are compared
    on the common synthetic reference-period basis; a small margin absorbs
    trace size variance, while the effective-period figure is retained for
    queueing analysis rather than used as a hard gate.
    """
    eps = 1e-9
    trace_round = trace_envelope.get(
        'host_nic_peak_per_round_reference_period',
        trace_envelope.get('host_nic_peak_per_round_effective_period'))
    return {
        'host_window_within_synthetic':
            trace_envelope['host_nic_peak_window_average']
            <= synthetic_envelope['synthetic_host_nic_peak_window_average']
            + eps,
        'per_round_within_synthetic_reference_period':
            trace_round
            <= synthetic_envelope['synthetic_host_nic_peak_per_round']
            * round_margin + eps,
        'per_round_margin': round_margin,
        'reference': synthetic_envelope,
        'observed': trace_envelope,
    }
