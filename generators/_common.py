"""Shared CLI/config helpers for the retained five-workload generators."""
import argparse
import sys
from pathlib import Path

# Make ``gen_workload`` importable when invoked as a plain script.
GEN_ROOT = Path(__file__).resolve().parents[1]
if str(GEN_ROOT) not in sys.path:
    sys.path.insert(0, str(GEN_ROOT))

from lib import topology, workload_config, model_profiles  # noqa: E402


def common_parser(description):
    ap = argparse.ArgumentParser(description=description)
    ap.add_argument('--seed', type=int, default=10)
    ap.add_argument('--duration', type=float,
                    default=workload_config()['duration_s'])
    ap.add_argument('--target-load', type=float, default=0.9)
    ap.add_argument('--world', type=int, default=128)
    ap.add_argument('--output', required=True)
    ap.add_argument('--manifest', required=True)
    return ap


def make_topology(world):
    cfg_topo = topology()
    if world == cfg_topo.world:
        return cfg_topo
    from lib import TopologyPlan
    return TopologyPlan(world=world)
