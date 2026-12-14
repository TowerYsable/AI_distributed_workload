#!/usr/bin/python3
"""JSON sidecar writer/validator."""
import json
from pathlib import Path

REQUIRED_TOP_LEVEL = (
    'schema_version', 'workload_family', 'workload_id', 'scenario', 'seed',
    'world', 'duration_s', 'target_load', 'load_basis', 'generator', 'params',
    'roles', 'offered_load_estimate')


def validate_manifest(manifest):
    for key in REQUIRED_TOP_LEVEL:
        if key not in manifest:
            raise ValueError(f'manifest missing {key}')
    flows = manifest.get('flows', [])
    if manifest.get('flow_count') != len(flows):
        raise ValueError('flow_count does not match sidecar flow records')
    seen = set()
    previous_ns = None
    for flow in flows:
        idx = flow.get('flow_index')
        if idx in seen:
            raise ValueError(f'duplicate flow_index {idx}')
        seen.add(idx)
        tns = int(round(flow['start_time_s'] * 1e9))
        if previous_ns is not None and tns < previous_ns:
            raise ValueError('flow timestamps are not globally ordered')
        previous_ns = tns
    if seen != set(range(len(flows))):
        raise ValueError('flow_index values must be contiguous')


def write_manifest(manifest, path):
    validate_manifest(manifest)
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + '.tmp')
    with tmp.open('w') as f:
        json.dump(manifest, f, indent=2, sort_keys=True)
        f.write('\n')
    tmp.replace(path)
