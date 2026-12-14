#!/usr/bin/python3
"""Generate the retained five-workload campaign matrix.

Synthetic track (tag ``syn``): rdma_write_incast and the four KV workloads,
byte-parity with traffic_gen for the KV paths.
Trace-driven track (tag ``td``): the four KV workloads from the Mooncake
toolagent trace. Incast stays synthetic because no public trace exists.

Outputs land in data/output/<track>/ with a co-located .manifest.json sidecar;
a matrix index with per-cell SHA-256 is written to
data/output/manifests/matrix_manifest.json.
"""
import argparse
import hashlib
import json
import sys
import time
from pathlib import Path

GEN_ROOT = Path(__file__).resolve().parents[1]
if str(GEN_ROOT) not in sys.path:
    sys.path.insert(0, str(GEN_ROOT))

from lib import (topology, workload_config, output_stem, output_paths,
                 OUTPUT_ROOT, TAG_SYNTHETIC, TAG_TRACE_DRIVEN)
from generators.gen_incast import generate_incast, SCENARIO as INCAST_SCENARIO
from generators.gen_kv import (generate_kv_synthetic, generate_kv_trace,
                               WORKLOAD_MAP, KV_WORKLOADS)

INCAST_WORKLOAD = 'rdma_write_incast'


def _sha256(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1 << 20), b''):
            h.update(chunk)
    return h.hexdigest()


def _cell(record, track, stem, workload, scenario, load, fanout, seed,
          duration, trace_filename=None):
    txt_path, manifest_path = output_paths(track, stem)
    manifest = json.loads(Path(manifest_path).read_text())
    return {
        'track': track,
        'workload': workload,
        'scenario': scenario,
        'load': load,
        'fanout': fanout,
        'seed': seed,
        'duration_s': duration,
        'trace_file': txt_path.name,
        'manifest_file': manifest_path.name,
        'flow_count': manifest['flow_count'],
        'sha256': _sha256(txt_path),
        'measured_tor_uplink_average':
            manifest['offered_load_estimate']['tor_uplink_average'],
        'trace_source': trace_filename,
    }


def run_synthetic(topo, cfg, loads, seeds, duration):
    cells = []
    syn_cfg = cfg['synthetic']
    for load in loads:
        for seed in seeds:
            # incast
            c = syn_cfg[INCAST_WORKLOAD]
            stem = output_stem(INCAST_WORKLOAD, INCAST_SCENARIO, load,
                               c['fanin'], duration, TAG_SYNTHETIC, seed)
            txt, manifest = output_paths('synthetic', stem)
            generate_incast(seed, duration, load, topo, txt, manifest,
                            fanin=c['fanin'],
                            flow_size=c['flow_size_bytes'])
            cells.append(_cell(None, 'synthetic', stem, INCAST_WORKLOAD,
                               INCAST_SCENARIO, load, c['fanin'], seed,
                               duration))
            # four KV workloads
            for workload in KV_WORKLOADS:
                c = syn_cfg[workload]
                stem = output_stem(workload, c['scenario'], load,
                                   c['fanin'], duration, TAG_SYNTHETIC, seed)
                txt, manifest = output_paths('synthetic', stem)
                generate_kv_synthetic(workload, seed, duration, load, topo,
                                      txt, manifest)
                cells.append(_cell(None, 'synthetic', stem, workload,
                                   c['scenario'], load, c['fanin'], seed,
                                   duration))
    return cells


def run_trace_driven(topo, cfg, loads, seeds, duration, trace_filename):
    cells = []
    td_cfg = cfg['trace_driven']
    fanin = td_cfg['fanin']
    for load in loads:
        for seed in seeds:
            for workload in KV_WORKLOADS:
                scenario = f'{workload}_trace_driven'
                stem = output_stem(workload, scenario, load, fanin, duration,
                                   TAG_TRACE_DRIVEN, seed)
                txt, manifest = output_paths('trace_driven', stem)
                generate_kv_trace(workload, seed, duration, load, topo, txt,
                                  manifest, trace_filename=trace_filename)
                cells.append(_cell(None, 'trace_driven', stem, workload,
                                   scenario, load, fanin, seed, duration,
                                   trace_filename=trace_filename))
    return cells


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--tracks', nargs='+',
                    choices=('synthetic', 'trace_driven'),
                    default=['synthetic', 'trace_driven'])
    ap.add_argument('--loads', nargs='+', type=float, default=None)
    ap.add_argument('--seeds', nargs='+', type=int, default=None)
    ap.add_argument('--trace', default=None)
    args = ap.parse_args()

    cfg = workload_config()
    loads = args.loads or cfg['loads']
    seeds = args.seeds or cfg['seeds']
    duration = cfg['duration_s']
    trace_filename = args.trace or cfg['trace_driven']['default_trace']
    topo = topology()

    started = time.time()
    cells = []
    if 'synthetic' in args.tracks:
        cells += run_synthetic(topo, cfg, loads, seeds, duration)
    if 'trace_driven' in args.tracks:
        cells += run_trace_driven(topo, cfg, loads, seeds, duration,
                                  trace_filename)

    index = {
        'schema_version': 1,
        'generated_at_epoch': int(started),
        'duration_s': duration,
        'loads': loads,
        'seeds': seeds,
        'trace_filename': trace_filename,
        'cell_count': len(cells),
        'cells': cells,
    }
    out_dir = OUTPUT_ROOT / 'manifests'
    out_dir.mkdir(parents=True, exist_ok=True)
    index_path = out_dir / 'matrix_manifest.json'
    with index_path.open('w') as f:
        json.dump(index, f, indent=2, sort_keys=True)
        f.write('\n')
    print(f'\n{len(cells)} cells in {time.time()-started:.1f}s; '
          f'index -> {index_path}')


if __name__ == '__main__':
    main()
