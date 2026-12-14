# AI Distributed Workload Generator

Standalone generator for five RDMA/AI workloads. It writes five-field ns-3
flow traces together with JSON sidecar manifests and supports deterministic
synthetic emulation and Mooncake request-trace-driven KV-cache workloads.

## Workloads

| Paper label | Family | Synthetic (`syn`) | Trace-driven (`td`) |
|---|---|---|---|
| `rdma_write_incast` | synchronized RDMA-write incast | `generators/gen_incast.py` | — (no public trace) |
| `kv_hot_prefix` | disaggregated KV cache | `kv_hot_prefix_affinity` | Mooncake hot-block requests |
| `kv_hit_fetch` | disaggregated KV cache | `kv_hit_fetch_fanin` | Mooncake hit/hot-block requests |
| `kv_mixed` | disaggregated KV cache | `kv_mixed_pd_shard_straggler` | full filtered Mooncake event mix |
| `kv_miss_store` | disaggregated KV cache | `kv_miss_store_fetch` | Mooncake first-seen blocks; negative example |

See [`docs/workload-map.md`](docs/workload-map.md) for the paper-to-code map,
evidence endpoints and output naming convention.
[`docs/standalone-changes.md`](docs/standalone-changes.md) records the path and
compatibility changes made to extract this workload-only project.

## Directory layout

```text
.
├── generators/              # High-level CLIs for the five retained workloads
├── lib/                     # Mooncake loader, KV model, calibration and manifests
├── config/                  # Topology, model and workload matrix settings
├── data/mooncake/           # Bundled anonymized Mooncake FAST25 JSONL traces
├── tests/                   # Stdlib unittest gates and optional ns-3 smoke tests
├── vendor/traffic_gen/      # Vendored RoB traffic toolkit and CDF distributions
├── ns3/topology/            # Optional topology file used by the external ns-3 test
├── docs/                    # Workload map and archived drainability evidence
├── audit_load_band.py       # Offered-load tolerance gate
├── rq3_perturb.py           # RQ3 size/timing/fan-in trace perturbation tool
└── requirements.txt         # Stdlib-only project; no third-party Python package
```

## Quick start

Python 3.8+ is sufficient; the generator uses only the Python standard library.

```bash
cd /path/to/AI_distributed_workload

# Full matrix: 5 synthetic workloads x 4 loads x 3 seeds (60 cells) plus
# 4 trace-driven KV workloads x 4 loads x 3 seeds (48 cells; 108 total).
python3 generators/run_all.py
# or: make generate
#   -> data/output/synthetic/      (60 cells, tag syn)
#   -> data/output/trace_driven/   (48 KV cells, tag td)
#   -> data/output/manifests/matrix_manifest.json

# One incast workload.
python3 generators/gen_incast.py --target-load 0.5 --seed 10 \
        --output /tmp/incast.txt --manifest /tmp/incast.json

# One KV workload and track.
python3 generators/gen_kv.py --workload kv_hit_fetch --mode trace_driven \
        --target-load 0.7 --seed 10 \
        --output /tmp/kv.txt --manifest /tmp/kv.json
python3 generators/gen_kv.py --workload kv_hot_prefix --mode synthetic \
        --target-load 0.9 --seed 10 \
        --output /tmp/kv-syn.txt --manifest /tmp/kv-syn.json
```

Generated outputs under `data/output/` are git-ignored and can be regenerated.
The Mooncake inputs under `data/mooncake/` are checked in and are about 12 MB.

## Tests and audits

```bash
# Main validation gates (stdlib unittest; roughly 3-4 minutes on a laptop).
python3 -m unittest tests.test_gen_workload -v
# or: make test

# RQ3 single-feature perturbation tests; fixtures are generated in temp dirs.
python3 -m unittest tests.test_rq3_perturb -v
# or: make test-rq3

# Distribution comparison after generating the full matrix.
python3 generators/compare_tracks.py

# Every trace-driven cell must hit its +/-5% target ToR-uplink band.
python3 audit_load_band.py --json data/output/manifests/load_audit.json
```

The synthetic KV `.txt` traces are byte-identical to the outputs of the
vendored legacy generator `vendor/traffic_gen/supplemental_gen.py`; this parity
is enforced by `tests/test_gen_workload.py`.

## Optional external ns-3 integration

This repository intentionally contains only workload-generation code and does
not vendor the full RoB-ns-3 simulator. The optional end-to-end tests look for
a built simulator in `ns3/build/scratch/network-load-balance` by default and
return exit code 77 when it is absent.

Point the tests at an external built RoB-ns-3 checkout with:

```bash
export NS3_ROOT=/path/to/RoB_ns3
export NS3_BINARY="$NS3_ROOT/build/scratch/network-load-balance"
# Optional if the external checkout should use its own topology file.
export NS3_TOPOLOGY="$NS3_ROOT/config/leaf_spine_128_100G_OS2.txt"
python3 tests/ns3_smoke.py
```

Archived drainability evidence from the source repository is kept in
`docs/ns3_drain_check.md` and `docs/ns3_drain_check.json`.

## Vendored traffic toolkit

`vendor/traffic_gen/` contains the original RoB traffic-generation Python files
needed for byte parity, plus auxiliary collective and CDF-driven generators:

- `supplemental_gen.py`, `flow_record.py`, `topology_plan.py`,
  `manifest_writer.py` back the synthetic KV paths (incast also reuses shared
  timing/trace helpers);
- `collective_gen.py` provides synthetic AllReduce, permutation and
  all-to-all collective traces as upstream auxiliary tools;
- `traffic_gen.py` and `distributions/` provide generic CDF-driven traces;
- `UPSTREAM_README.md` preserves the original usage notes.

Example:

```bash
python3 vendor/traffic_gen/collective_gen.py \
        --pattern allreduce --world 64 --load 50 --duration 0.005 \
        --output /tmp/allreduce.txt

python3 vendor/traffic_gen/traffic_gen.py \
        -c vendor/traffic_gen/distributions/GoogleRPC2008.txt \
        -n 128 -l 0.3 -b 100G -t 0.002 -o /tmp/google_rpc.txt
```

## Mooncake inputs and provenance

`data/mooncake/` contains four Apache-2.0 Mooncake FAST25-release JSONL traces
(`toolagent`, `conversation`, `synthetic`, and the historical
`mooncake_trace`). The files contain only anonymized `timestamp` (ms),
`input_length`, `output_length`, and 512-token prefix-block `hash_ids`.
`provenance.json` records the source URL, license, request counts and SHA-256
checksums; the loader verifies checksums on every run.

Blocks are classified in arrival order:

- **miss**: block hash seen for the first time;
- **hot**: reused block whose global frequency reaches the 90th percentile over
  reused blocks (toolagent threshold = 5);
- **hit**: any other reused block.

For the toolagent trace (23,608 requests): global block reuse is 0.553,
per-request mean reuse is 0.630, and miss/hit/hot block fractions are
approximately 0.448/0.123/0.430.

## Trace-driven pipeline

1. Classify every request's blocks as miss, hit or hot.
2. Filter blocks for the selected KV workload.
3. Size payloads with `KVSizingModel`:
   - `calibrated` (default): median per-shard fetch response is 256 KiB,
     matching the synthetic flow-size regime;
   - `physical`: model-true bytes, including the 2 GiB/block DeepSeek-671B
     KV-cache calculation.
4. Place events on the synthetic round/slot scaffold with P (offsets 0-3),
   D (4-5) and K (6-15) roles and the same gap constants as synthetic traces.
5. Calibrate offered load at the ToR uplink and write both five-field traces
   and rich manifests.

The trace contributes request order, hit/miss/hot labels and per-request block
counts. Host placement and microsecond timing are capacity-aligned emulation,
not reconstruction of RDMA timing.

## Manifests and naming

Filename stem:

```text
{workload}_{scenario}_load{30|50|70|90}_fanout{F}_T0.002_{syn|td}_seed{S}.txt
```

Manifests preserve the schema-v1 required keys validated by
`vendor/traffic_gen/manifest_writer.py` and add optional backward-compatible
keys such as `mode`, `trace_source`, `classification_summary`, `calibration`
and `barrier_rounds`. Incast uses `barrier_rounds` to describe its synchronized
rounds; the five-field txt remains compatible with the unmodified simulator.

## Calibration properties

- All 48 trace-driven cells (4 KV workloads x 4 loads x 3 seeds) are designed
  and tested to land within a +/-5% ToR-uplink load band.
- Synthetic traces preserve the legacy `rounds_for()` convention. Loads
  0.5/0.7/0.9 measure within about 3%; load 0.3 can overshoot by 5-12% because
  only 15-24 rounds fit in 2 ms. This is retained deliberately to preserve
  byte parity with paper traces.
- `--host-envelope cap` keeps the legacy host-envelope truncation behavior for
  sensitivity analyses. The default target-band-first selector reports host
  concentration as an advisory metric instead of using it as a hidden cap.
- Host concentration is bounded by regression tests and independently checked
  by optional end-to-end ns-3 drainability tests.

## Honest boundaries

1. **Request-level trace-driven, network-level emulated.** The public Mooncake
   trace has no RDMA opcode, QP, PFC/ECN or path data; only request sizes,
   arrival structure and prefix reuse are observed.
2. **Scaffold timing is not timing reconstruction.** The trace has 1-ms
   timestamps and no RDMA timing; microsecond send timing uses the synthetic
   round/slot scaffold.
3. **Block granularity is explicit.** Mooncake prefix blocks are 512 tokens;
   its 16 KB network slice is a separate transport-layer concept.
4. **Incast has no public trace.** It remains labelled emulation.
5. **`kv_miss_store` is the negative example** for which SafeCut's P99 is worse
   than ECMP in the paper.

## License

Generator code: GPL-2.0, as in the source RoB-ns3 repository; see `LICENSE`.
Bundled Mooncake traces: Apache-2.0, © Mooncake contributors; see
`NOTICE.md` and `data/mooncake/provenance.json`.
