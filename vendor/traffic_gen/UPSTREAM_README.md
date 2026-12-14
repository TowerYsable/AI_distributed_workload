# Traffic Generator
This folder includes the scripts for generating traffic.

## Usage

`python traffic_gen.py -h` for help.

Example:
`python traffic_gen.py -c WebSearch_distribution.txt -n 320 -l 0.3 -b 100G -t 0.1` generates traffic according to the web search flow size distribution, for 320 hosts, at 30% network load with 100Gbps host bandwidth for 0.1 seconds.

The generate traffic can be directly used by the simulation.

## Traffic format
The first line is the number of flows.

Each line after that is a flow: `<source host> <dest host> 3 <dest port number> <flow size (bytes)> <start time (seconds)>`

## Supplemental KV-cache workloads (locally modified)

The local `supplemental_gen.py` emits KV-cache simulation traces and their
JSON sidecars. Example:

```bash
python3 traffic_gen/supplemental_gen.py \
  --family kvcache \
  --scenario kv_hit_fetch_fanin \
  --duration 0.002 \
  --target-load 0.9 \
  --seed 10 \
  --output /tmp/kv.txt \
  --manifest /tmp/kv.json
```

Supported KV-cache scenarios are `kv_hit_fetch_fanin`,
`kv_miss_store_fetch`, `kv_hot_prefix_affinity`, and
`kv_mixed_pd_shard_straggler`. These are causal synthetic workloads and report
network-side KV-ready/TTFT proxies; they are not production trace replays.
