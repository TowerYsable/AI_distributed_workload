# Workload to generator map

This package generates five workloads across four offered loads (30%, 50%,
70%, 90%). Each generated cell consists of a five-field ns-3 trace and a JSON
manifest.

| Workload | Stable ID | High-level entry point | Synthetic track | Trace-driven track | Primary endpoint |
|---|---|---|---|---|---|
| RDMA-write incast | `rdma_write_incast` | `generators/gen_incast.py` | synchronized many-to-one RDMA writes | Not available; no public trace | P99 FCT, goodput |
| KV hot-prefix | `kv_hot_prefix` | `generators/gen_kv.py --workload kv_hot_prefix` | `kv_hot_prefix_affinity` | Mooncake hot prefix-block requests | P99 fetch, TTFT |
| KV hit-fetch | `kv_hit_fetch` | `generators/gen_kv.py --workload kv_hit_fetch` | `kv_hit_fetch_fanin` | Mooncake hit/hot prefix-block requests | P99 fetch, TTFT |
| KV mixed | `kv_mixed` | `generators/gen_kv.py --workload kv_mixed` | `kv_mixed_pd_shard_straggler` | filtered full Mooncake request mix | P99 fetch, TTFT |
| KV miss-store | `kv_miss_store` | `generators/gen_kv.py --workload kv_miss_store` | `kv_miss_store_fetch` | Mooncake first-seen prefix blocks; P-to-K stores | P99 FCT; negative example |

## Tracks and evidence

- **Synthetic (`syn`)**: deterministic emulation. The four KV synthetic traces
  wrap the vendored KV-only generator at
  `vendor/traffic_gen/supplemental_gen.py`; the tests enforce byte parity.
  Incast has a dedicated local generator.
- **Trace-driven (`td`)**: available for the four KV workloads. The public
  Mooncake release supplies request order, token lengths and anonymized
  prefix-block hashes. Network placement and microsecond timing use the same
  round/slot scaffold as the synthetic track because RDMA opcodes, QPs, paths,
  PFC and ECN events are not present in the public trace.
- **Incast**: remains synthetic-only. The project does not fabricate a public
  trace for it.
- **AllReduce and auxiliary collectives**: the auxiliary
  `vendor/traffic_gen/collective_gen.py` supports AllReduce, permutation and
  all-to-all traces outside the five-workload generation matrix.

## Output naming

```text
{workload}_{scenario}_load{30|50|70|90}_fanout{F}_T0.002_{syn|td}_seed{S}.txt
{same stem}.manifest.json
```

The five-field trace format is:

```text
<source host> <destination host> 3 <destination port> <flow size bytes> <start time seconds>
```

The first line is the number of flows. JSON manifests carry operation labels,
round/request identifiers, dependency edges, role layout, offered-load
calibration and trace provenance.
