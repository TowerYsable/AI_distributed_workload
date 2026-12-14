"""Shared library for the standalone AI distributed-workload generator.

The project vendors the small subset of the original RoB-ns3 ``traffic_gen``
package needed by the synthetic KV generators under ``vendor/traffic_gen``.
This module puts both the project root and that vendor directory on ``sys.path``
so the flat-module legacy imports remain unchanged.
"""
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
GEN_WORKLOAD_ROOT = PROJECT_ROOT
TRAFFIC_GEN_ROOT = PROJECT_ROOT / 'vendor' / 'traffic_gen'
CONFIG_ROOT = PROJECT_ROOT / 'config'
MOONCAKE_ROOT = PROJECT_ROOT / 'data' / 'mooncake'
OUTPUT_ROOT = PROJECT_ROOT / 'data' / 'output'

# Backwards-compatible alias for older scripts/tests. This directory is now the
# standalone project root, not a subdirectory of the RoB-ns3 repository.
ROB_NS3_ROOT = PROJECT_ROOT

for _p in (str(TRAFFIC_GEN_ROOT), str(PROJECT_ROOT)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

# Re-export the reused traffic_gen symbols for convenience.
from flow_record import FlowRecordBuilder  # noqa: E402
from topology_plan import TopologyPlan  # noqa: E402
from manifest_writer import write_manifest, validate_manifest  # noqa: E402

TAG_SYNTHETIC = 'syn'
TAG_TRACE_DRIVEN = 'td'


def load_json(name):
    with (CONFIG_ROOT / name).open() as f:
        return json.load(f)


def topology():
    cfg = load_json('topology.json')
    return TopologyPlan(
        world=cfg['world'],
        leaf_size=cfg['leaf_size'],
        spine_count=cfg['spine_count'],
        host_rate_bps=cfg['host_rate_bps'],
        propagation_one_way_s=cfg['propagation_one_way_s'])


def model_profiles():
    return load_json('model_profiles.json')


def workload_config():
    return load_json('workloads.json')


def output_stem(workload, scenario, target_load, fanout, duration, tag, seed):
    """Filename stem aligned with scripts/safecut/run_one.py conventions."""
    load_pct = int(round(float(target_load) * 100.0))
    return (f'{workload}_{scenario}_load{load_pct}_fanout{fanout}'
            f'_T{duration}_{tag}_seed{seed}')


def output_paths(track, stem):
    out_dir = OUTPUT_ROOT / track
    return (out_dir / f'{stem}.txt',
            out_dir / f'{stem}.manifest.json')
