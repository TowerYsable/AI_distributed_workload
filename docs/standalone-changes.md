# Standalone organization notes

## What was moved

- The former `gen_workload/` project content forms the root of this directory.
- The required RoB `traffic_gen` Python modules are vendored under
  `vendor/traffic_gen/` instead of being loaded from a parent repository.
- Auxiliary collective, CDF-driven and TOCTOU generators are retained in the
  same vendored directory.
- Mooncake inputs remain in `data/mooncake/` with their provenance and SHA-256
  checksums.
- The 128-host ns-3 topology file needed by the optional simulator smoke test is
  copied to `ns3/topology/`.
- The archived ns-3 drainability report is stored under `docs/`.

## Standalone compatibility changes

- All parent-directory imports such as `../traffic_gen` were removed.
- `lib/__init__.py` now adds `vendor/traffic_gen/` to `sys.path` locally.
- ns-3 integration is optional and configured through `NS3_ROOT`,
  `NS3_BINARY` and `NS3_TOPOLOGY` environment variables. Missing simulator
  binaries produce skip code 77 rather than referencing a hard-coded parent
  build directory.
- `tests/test_rq3_perturb.py` generates its own synthetic/trace-driven fixtures
  in temporary directories, so it no longer requires an external `/workspace`
  campaign mount.
- `vendor/traffic_gen/flow_bins.py` received Python 3 `print()` syntax updates;
  its CDF binning logic is unchanged.
- Generated traces, manifests, Python caches and local simulator runs remain
  excluded via `.gitignore`.

## Deliberately not bundled

The full ns-3 simulator, waf build system and campaign orchestration scripts
are not part of this workload-only project. Use `NS3_ROOT` to point the optional
tests at an external built RoB-ns-3 checkout.
