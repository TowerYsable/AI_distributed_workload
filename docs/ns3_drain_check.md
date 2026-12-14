# ns-3 ECMP drainability check (P0 fix verification)

32 cells: 4 KV workloads x 4 loads x 2 tracks, ECMP, seed 10, 2 ms window.
Drain criterion: FCT records == trace flow header (the simulator completion
marker only prints on full early finish; full-duration runs use fct.txt).

## Outcome at campaign cooldown (SIMULATOR_EXTRA_TIME=0.02 s)

| track | workload | load | drain | flows | PFC pause | wall s |
|---|---|---:|---|---:|---:|---:|
| synthetic | kv_hit_fetch | 30 | DRAIN OK | 4096 | 378687 | 54.0 |
| trace_driven | kv_hit_fetch | 30 | DRAIN OK | 5020 | 138357 | 45.0 |
| synthetic | kv_hit_fetch | 50 | DRAIN OK | 6144 | 1148736 | 101.0 |
| trace_driven | kv_hit_fetch | 50 | DRAIN OK | 8288 | 3720157 | 232.0 |
| synthetic | kv_hit_fetch | 70 | DRAIN OK | 8704 | 4010191 | 259.0 |
| trace_driven | kv_hit_fetch | 70 | SLOW_DRAIN | 11566 | 6406493 | see probe |
| synthetic | kv_hit_fetch | 90 | DRAIN OK | 11264 | 5645661 | 437.0 |
| trace_driven | kv_hit_fetch | 90 | SLOW_DRAIN | 14880 | 9934366 | see probe |
| synthetic | kv_hot_prefix | 30 | DRAIN OK | 3840 | 124370 | 42.0 |
| trace_driven | kv_hot_prefix | 30 | DRAIN OK | 5070 | 172148 | 46.0 |
| synthetic | kv_hot_prefix | 50 | DRAIN OK | 6144 | 880158 | 95.0 |
| trace_driven | kv_hot_prefix | 50 | DRAIN OK | 8420 | 1970511 | 162.0 |
| synthetic | kv_hot_prefix | 70 | DRAIN OK | 8704 | 1534432 | 160.0 |
| trace_driven | kv_hot_prefix | 70 | DRAIN OK | 11764 | 1937318 | 196.0 |
| synthetic | kv_hot_prefix | 90 | DRAIN OK | 11008 | 2226553 | 227.0 |
| trace_driven | kv_hot_prefix | 90 | DRAIN OK | 15134 | 2530396 | 290.0 |
| synthetic | kv_miss_store | 30 | DRAIN OK | 3072 | 0 | 38.0 |
| trace_driven | kv_miss_store | 30 | DRAIN OK | 3396 | 2799 | 34.0 |
| synthetic | kv_miss_store | 50 | DRAIN OK | 4608 | 34981 | 64.0 |
| trace_driven | kv_miss_store | 50 | DRAIN OK | 5742 | 66192 | 67.0 |
| synthetic | kv_miss_store | 70 | DRAIN OK | 6528 | 400058 | 106.0 |
| trace_driven | kv_miss_store | 70 | DRAIN OK | 8076 | 671213 | 122.0 |
| synthetic | kv_miss_store | 90 | DRAIN OK | 8448 | 1031528 | 165.0 |
| trace_driven | kv_miss_store | 90 | DRAIN OK | 10452 | 1357430 | 175.0 |
| synthetic | kv_mixed | 30 | DRAIN OK | 3328 | 235 | 39.0 |
| trace_driven | kv_mixed | 30 | DRAIN OK | 4220 | 2218 | 37.0 |
| synthetic | kv_mixed | 50 | DRAIN OK | 4992 | 51231 | 66.0 |
| trace_driven | kv_mixed | 50 | DRAIN OK | 7289 | 462760 | 87.0 |
| synthetic | kv_mixed | 70 | DRAIN OK | 7072 | 382425 | 104.0 |
| trace_driven | kv_mixed | 70 | DRAIN OK | 10182 | 1476846 | 155.0 |
| synthetic | kv_mixed | 90 | DRAIN OK | 9152 | 1048926 | 166.0 |
| trace_driven | kv_mixed | 90 | DRAIN OK | 13163 | 2173038 | 222.0 |

## Slow-drain cells and cooldown convergence

Two trace-driven kv_hit_fetch cells (L70/L90) leave ~2% of flows unfinished
at the 20 ms campaign cooldown under ECMP. They are not congestion collapse:
a longer cooldown reaches 100% drain with negligible extra wall time.

| cell | flows | FCT @20ms | FCT @100ms | FCT @300ms | congestion counters @20ms |
|---|---:|---:|---:|---:|---|
| td kv_hit_fetch L70 | 11566 | 11305 (97.7%) | 11566 (100.0%) | 11566 (100.0%) | ooo_flows=4495 nak=395661 retrans=335498 drop_egress=1238394 |
| td kv_hit_fetch L90 | 14880 | 14584 (98.0%) | 14880 (100.0%) | 14880 (100.0%) | ooo_flows=6866 nak=882513 retrans=694504 drop_egress=1727938 |

## Interpretation

1. 30/32 cells fully drain at the default cooldown, including every fixed
   hot-prefix and miss-store cell: the P0 target-band-first selector does
   not create undrainable concentrations.
2. The two exceptions are the highest-load trace-driven hit-fetch cells;
   synthetic hit-fetch at the same tor load drains fully, so the slow tail
   comes from the realistic fan-in dispersion (many fanin-1 requests) rather
   than the offered-load level.
3. Campaign implication: td kv_hit_fetch L70/L90 need SIMULATOR_EXTRA_TIME
   >= 0.1 s for uncensored FCT; otherwise ~2% of flows are right-censored.
   Extra simulation cost is ~1-2% wall time (452.6 vs 450.5 s; 866.7 vs 848.2 s).
4. Per-round bursts stay within the 1.25x synthetic margin throughout; the
   host-envelope advisory (0.95-1.46x) is therefore validated end-to-end as
   a disclosure metric, not a drainability violation.
