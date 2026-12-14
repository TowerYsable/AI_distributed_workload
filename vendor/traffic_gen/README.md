# Vendored RoB traffic-generation toolkit

This directory is a self-contained copy of the Python files from the original
RoB-ns3 `traffic_gen/` directory that are either required by the five
retained workloads or useful as auxiliary generators.

## Files used by the high-level workload generators

- `supplemental_gen.py` — local KV-cache-only synthetic generator; the
  project's synthetic KV `.txt` outputs are byte-parity tested against it.
- `flow_record.py` — ordered five-field trace builder and JSON-sidecar records.
- `topology_plan.py` — 128-host leaf/spine capacity and role helpers.
- `manifest_writer.py` — schema-v1 manifest writer and validator.

## Auxiliary generators retained from the source repository

- `collective_gen.py` — synthetic AllReduce, permutation and all-to-all
  collective traces. These are auxiliary generators outside the five-
  workload matrix.
- `traffic_gen.py` and `flow_bins.py` — CDF-driven generic datacenter flow
  generators. `flow_bins.py` received Python 3 `print()` syntax updates; its
  binning logic is unchanged.
- `toctou_microbench.py` — TOCTOU microbenchmark generator.
- `distributions/` — CDF inputs used by the generic CDF-driven generators.

The original upstream usage notes are preserved in `UPSTREAM_README.md`. When
running `traffic_gen.py` from this standalone project, pass CDF paths under
`distributions/`, for example:

```bash
python3 vendor/traffic_gen/traffic_gen.py \
  -c vendor/traffic_gen/distributions/GoogleRPC2008.txt \
  -n 128 -l 0.3 -b 100G -t 0.002 \
  -o /tmp/google_rpc.txt
```
