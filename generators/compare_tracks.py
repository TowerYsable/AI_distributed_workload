#!/usr/bin/python3
"""Dual-track distribution comparison (design milestone M5).

Reads the sidecar manifests produced by run_all.py and compares the synthetic
(syn) and trace-driven (td) tracks on:

* flow-size CDF (p50/p90/p99/max);
* operation mix and KV cache-hit fraction;
* per-request fan-in distribution;
* burst structure: inter-arrival gap distribution per sending host.

Outputs JSON + Markdown under data/output/manifests/.
"""
import json
import statistics
import sys
from collections import Counter, defaultdict
from pathlib import Path

GEN_ROOT = Path(__file__).resolve().parents[1]
if str(GEN_ROOT) not in sys.path:
    sys.path.insert(0, str(GEN_ROOT))

from lib import OUTPUT_ROOT  # noqa: E402

PERCENTILES = (50, 90, 99)


def percentile(values, p):
    if not values:
        return None
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(len(ordered) * p / 100.0))
    return ordered[idx]


def load_cells():
    index = json.loads((OUTPUT_ROOT / 'manifests'
                        / 'matrix_manifest.json').read_text())
    return index['cells']


def flow_stats(manifest):
    flows = manifest['flows']
    sizes = [f['size'] for f in flows]
    ops = Counter(f.get('operation', 'unknown') for f in flows)
    hit_flags = [f['cache_hit'] for f in flows if 'cache_hit' in f]
    hit_fraction = (sum(1 for x in hit_flags if x) / len(hit_flags)
                    if hit_flags else None)
    # fan-in: flows sharing (request_id, phase) on the fetch path
    fanin_counter = Counter()
    groups = defaultdict(int)
    for f in flows:
        if f.get('operation') in ('kv_fetch_request', 'kv_store'):
            key = (f.get('request_id'), f.get('phase'))
            groups[key] += 1
    fanin_counter.update(groups.values())
    # per-host inter-arrival gaps (microseconds), burst structure
    by_host = defaultdict(list)
    for f in flows:
        by_host[f['src']].append(f['start_time_s'])
    gaps_us = []
    for times in by_host.values():
        times.sort()
        gaps_us.extend((b - a) * 1e6 for a, b in zip(times, times[1:]))
    return {
        'flow_count': len(flows),
        'size_bytes': {
            'min': min(sizes), 'p50': percentile(sizes, 50),
            'p90': percentile(sizes, 90), 'p99': percentile(sizes, 99),
            'max': max(sizes),
            'mean': round(statistics.mean(sizes), 1),
        },
        'operation_mix': dict(ops),
        'cache_hit_fraction': (round(hit_fraction, 4)
                               if hit_fraction is not None else None),
        'fanin_distribution': dict(sorted(fanin_counter.items())),
        'inter_arrival_gap_us': {
            'p50': percentile(gaps_us, 50),
            'p90': percentile(gaps_us, 90),
            'p99': percentile(gaps_us, 99),
        },
    }


def main():
    cells = load_cells()
    # Compare at the middle load, first seed: same offered load both tracks.
    selected = [c for c in cells
                if abs(c['load'] - 0.5) < 1e-9 and c['seed'] == 10]
    report = {}
    for cell in selected:
        manifest_path = (OUTPUT_ROOT / cell['track']
                         / cell['manifest_file'])
        manifest = json.loads(manifest_path.read_text())
        key = f"{cell['track']}:{cell['workload']}"
        report[key] = {
            'scenario': cell['scenario'],
            'measured_load': cell['measured_tor_uplink_average'],
            **flow_stats(manifest),
        }
        if cell['track'] == 'trace_driven':
            report[key]['classification_summary'] = \
                manifest.get('classification_summary')
            report[key]['trace_source'] = manifest.get('trace_source', {}) \
                .get('name')

    out_json = OUTPUT_ROOT / 'manifests' / 'track_comparison.json'
    out_json.write_text(json.dumps(report, indent=2, sort_keys=True) + '\n')

    lines = [
        '# Dual-track workload distribution comparison',
        '',
        'Cells sampled at load=0.5, seed=10, 2 ms window. Sizes in bytes, '
        'gaps in microseconds.',
        '',
        '| track:workload | flows | size p50 | p90 | p99 | max | hit frac | '
        'fan-in dist | gap p50/p90/p99 (us) |',
        '|---|---:|---:|---:|---:|---:|---:|---|---|',
    ]
    for key in sorted(report):
        r = report[key]
        s = r['size_bytes']
        g = r['inter_arrival_gap_us']
        lines.append(
            f"| {key} | {r['flow_count']} | {s['p50']} | {s['p90']} | "
            f"{s['p99']} | {s['max']} | {r['cache_hit_fraction']} | "
            f"{r['fanin_distribution']} | "
            f"{g['p50']}/{g['p90']}/{g['p99']} |")
    lines += [
        '',
        '## Interpretation guardrails',
        '',
        '1. Request-level trace-driven, network-level emulated: the public '
        'trace calibrates request sizes, arrival order and prefix reuse only; '
        'RDMA opcodes, QPs, PFC/ECN and paths remain emulated.',
        '2. Timing is the synthetic round/slot scaffold (16 requests/round, '
        'equal-period phases calibrated to the target tor load), not a '
        'reconstruction of the original 1-hour arrival timing; the trace '
        'contributes order, hit/miss/hot labels and per-request block counts.',
        '3. RDMA-write incast has no public trace and exists only on the '
        'synthetic track.',
    ]
    out_md = OUTPUT_ROOT / 'manifests' / 'track_comparison.md'
    out_md.write_text('\n'.join(lines) + '\n')
    print(f'wrote {out_json}\nwrote {out_md}')
    print(json.dumps({k: {'flows': v['flow_count'],
                          'hit': v['cache_hit_fraction'],
                          'p50': v['size_bytes']['p50']}
                      for k, v in report.items()}, indent=2))


if __name__ == '__main__':
    main()
