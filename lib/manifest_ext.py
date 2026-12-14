"""Sidecar manifest assembly for gen_workload.

Keeps the schema-v1 contract (13 required top-level keys, validated by
vendor/traffic_gen/manifest_writer.py) and adds optional, backward-compatible keys
that older consumers ignore.
"""
from . import write_manifest
from .mooncake_loader import load_provenance, sha256_file, trace_path

GENERATOR_NAME = 'gen_workload'


def trace_source_block(trace_filename):
    """Provenance block embedded in every trace-driven manifest."""
    provenance = load_provenance()
    meta = provenance['files'][trace_filename]
    actual_sha = sha256_file(trace_path(trace_filename))
    if actual_sha != meta['sha256']:
        raise ValueError(f'checksum drift on {trace_filename}')
    return {
        'name': trace_filename,
        'version': 'Mooncake FAST25-release',
        'license': provenance['license'],
        'sha256': actual_sha,
        'url': provenance['source'],
        'block_size_tokens': provenance['block_size_tokens'],
        'granularity': 'request-level trace-driven, network-level emulated',
    }


def base_manifest(workload_family, workload_id, scenario, seed, topo,
                  duration_s, target_load, params, roles, generator=None):
    """The 13 schema-v1 required keys; offered_load_estimate filled later."""
    return {
        'schema_version': 1,
        'workload_family': workload_family,
        'workload_id': workload_id,
        'scenario': scenario,
        'seed': seed,
        'world': topo.world,
        'duration_s': duration_s,
        'target_load': target_load,
        'load_basis': 'tor_uplink',
        'generator': generator or f'{GENERATOR_NAME}',
        'params': params,
        'roles': roles,
        'offered_load_estimate': {},
    }


def with_extensions(manifest, mode=None, trace_source=None, time_mapping=None,
                    classification_summary=None, calibration=None,
                    barrier_rounds=None, **extra):
    """Attach optional keys without touching the required schema-v1 set."""
    if mode is not None:
        manifest['mode'] = mode
    if trace_source is not None:
        manifest['trace_source'] = trace_source
    if time_mapping is not None:
        manifest['time_mapping'] = time_mapping
    if classification_summary is not None:
        manifest['classification_summary'] = classification_summary
    if calibration is not None:
        manifest['calibration'] = calibration
    if barrier_rounds is not None:
        manifest['barrier_rounds'] = barrier_rounds
    for key, value in extra.items():
        manifest[key] = value
    return manifest


def write_pair(builder, trace_path_out, manifest_path_out, manifest,
               topo, period_s=None, roles=None):
    """Write txt + manifest, then recompute the offered-load estimate.

    Reuses supplemental_gen.offered_load_estimate so the load fields are
    computed identically to the parity-track generator.
    """
    from supplemental_gen import offered_load_estimate
    flows = builder.write(trace_path_out, manifest_path_out, manifest)
    import json
    estimate = offered_load_estimate(
        flows, topo, manifest['duration_s'],
        period_s or manifest['duration_s'],
        roles or manifest['roles'])
    manifest = json.loads(open(manifest_path_out).read())
    manifest['offered_load_estimate'] = estimate
    write_manifest(manifest, manifest_path_out)
    return flows, manifest
