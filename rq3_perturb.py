#!/usr/bin/env python3
"""RQ3 Tier-1 single-feature perturbations (pure trace post-processors).

Two causal interventions on a five-field trace (src dst pg size start_time):

* F1 size variance  - replace large payload-flow sizes with the empirical
  reference distribution (the constant-256KiB synthetic assumption), then
  rescale so total large-flow bytes are unchanged (offered load invariant).
  Small <=4 KiB control flows are never touched.
* F5 timing burst    - rank-match the reference start_time distribution onto
  the target flows, preserving order and the [t0, t0+window] span; bytes are
  unchanged so offered load is exactly invariant.

Both are deterministic given a seed and never alter src/dst/pg, so placement
structure is held fixed while one feature is transplanted. Stdlib only.
"""
import argparse
import json
import random
from pathlib import Path

CONTROL_MAX_BYTES = 4096  # 1/4 KiB request & decode control flows


def read_trace(path):
    rows = []
    with open(path) as f:
        n = int(f.readline().strip())
        for line in f:
            p = line.split()
            rows.append({
                'src': int(p[0]), 'dst': int(p[1]), 'pg': int(p[2]),
                'size': int(p[3]), 'time': float(p[4]),
            })
    assert len(rows) == n, f'header {n} != rows {len(rows)}'
    return rows


def write_trace(path, rows, t0=2.0):
    path = Path(path)
    with path.open('w') as f:
        f.write(f'{len(rows)}\n')
        for r in rows:
            f.write(f"{r['src']} {r['dst']} {r['pg']} {r['size']} "
                    f"{r['time']:.9f}\n")


def _large_idx(rows):
    return [i for i, r in enumerate(rows) if r['size'] > CONTROL_MAX_BYTES]


def empirical_large_sizes(ref_rows):
    return sorted(r['size'] for r in ref_rows
                  if r['size'] > CONTROL_MAX_BYTES)


def perturb_size(target_rows, ref_rows, seed):
    """F1: transplant large-flow size variance, total bytes invariant."""
    rng = random.Random(seed)
    out = [dict(r) for r in target_rows]
    t_idx = _large_idx(out)
    ref_sizes = empirical_large_sizes(ref_rows)
    if not ref_sizes or not t_idx:
        raise ValueError('missing large flows in target or reference')
    target_total = sum(out[i]['size'] for i in t_idx)
    # sample with replacement from the empirical large-flow size pool
    sampled = [rng.choice(ref_sizes) for _ in t_idx]
    scale = target_total / float(sum(sampled))
    scaled = [max(1, int(round(s * scale))) for s in sampled]
    # absorb rounding error on the largest flow so the total matches exactly
    drift = target_total - sum(scaled)
    k = max(range(len(scaled)), key=lambda j: scaled[j])
    scaled[k] += drift
    assert scaled[k] > 0
    for j, i in enumerate(t_idx):
        out[i]['size'] = scaled[j]
    assert sum(out[i]['size'] for i in t_idx) == target_total
    return out, {'feature': 'F1_size_variance',
                 'ref_large_size_pool': len(ref_sizes),
                 'scale': scale,
                 'distinct_sizes': len(set(scaled))}


def perturb_timing(target_rows, ref_rows, seed):
    """F5: rank-match reference start times onto target, span invariant."""
    rng = random.Random(seed + 7919)  # timing uses an independent stream
    out = [dict(r) for r in target_rows]
    ref_times = sorted(r['time'] for r in ref_rows)
    t_order = sorted(range(len(out)), key=lambda i: out[i]['time'])
    t0, t1 = ref_times[0], ref_times[-1]
    span = t1 - t0
    # rank-map the reference time grid; if lengths differ, interpolate by
    # fractional rank so every target flow receives an in-window time.
    n_ref, n_t = len(ref_times), len(t_order)
    for rank, i in enumerate(t_order):
        frac = rank / max(1, n_t - 1)
        pos = frac * (n_ref - 1)
        lo = int(pos)
        hi = min(lo + 1, n_ref - 1)
        frac_in = pos - lo
        new_t = t0 + (ref_times[lo] * (1 - frac_in)
                      + ref_times[hi] * frac_in - t0)
        new_t = min(t1, max(t0, new_t))
        out[i]['time'] = new_t
    # deterministic micro-jitter only on exact ties (keeps strict order)
    out.sort(key=lambda r: (r['time'], r['src'], r['dst']))
    return out, {'feature': 'F5_timing_burst',
                 'ref_time_span_s': span,
                 'ref_flow_count': n_ref}


def offered_load(rows, window_s):
    return sum(r['size'] for r in rows) / float(window_s)


# --------------------------- F2: fan-in dispersion ---------------------- #
SHARD_OPS = ('kv_store', 'kv_fetch_request')   # flows whose dst is a K shard
RESP_OP = 'kv_fetch_response'                  # flows whose src is a K shard


def _empirical_fanin_hist(ref_flows):
    """Per-request distinct-shard histogram from the reference manifest."""
    per_req = {}
    for f in ref_flows:
        if f.get('operation') not in SHARD_OPS:
            continue
        per_req.setdefault(f['request_id'], set()).add(f['dst'])
    hist = {}
    for shards in per_req.values():
        k = len(shards)
        hist[k] = hist.get(k, 0) + 1
    return hist


def _sample_fanin(hist, rng, cap):
    """Draw an empirical effective fan-in, bounded to [1, cap]."""
    keys = sorted(k for k in hist if k <= cap) or [1]
    total = sum(hist[k] for k in keys)
    pick = rng.uniform(0, total)
    acc = 0
    for k in keys:
        acc += hist[k]
        if pick <= acc:
            return max(1, min(k, cap))
    return max(1, min(keys[-1], cap))


def perturb_fanin(target_manifest, ref_manifest, seed):
    """F2: remap each request's shard destinations to an empirically
    distributed effective fan-in. Only shard host ids change; sizes, times,
    decoder hosts and roles are untouched, so offered load is exactly
    invariant and the intervention is orthogonal to F1 (size).
    """
    rng = random.Random(seed + 4021)
    t_flows = target_manifest['flows']
    hist = _empirical_fanin_hist(ref_manifest['flows'])
    # valid replacement pool: shard hosts used by the target (topology-valid)
    shard_pool = sorted({f['dst'] for f in t_flows
                         if f.get('operation') in SHARD_OPS})

    by_req = {}
    for idx, f in enumerate(t_flows):
        by_req.setdefault(f['request_id'], []).append(idx)

    out = [dict(f) for f in t_flows]
    distinct_after = []
    for rid, idxs in by_req.items():
        old_shards = sorted({out[i]['dst'] for i in idxs
                             if out[i].get('operation') in SHARD_OPS})
        if not old_shards:
            continue
        k_target = _sample_fanin(hist, rng, cap=len(old_shards))
        new_shards = rng.sample(shard_pool, min(k_target, len(shard_pool)))
        # deterministic round-robin assignment old shard -> one of k_target
        mapping = {old: new_shards[j % len(new_shards)]
                   for j, old in enumerate(old_shards)}
        for i in idxs:
            op = out[i].get('operation')
            if op in SHARD_OPS:
                out[i]['dst'] = mapping[out[i]['dst']]
            elif op == RESP_OP:
                # response originates at the (remapped) shard
                if out[i]['src'] in mapping:
                    out[i]['src'] = mapping[out[i]['src']]
        distinct_after.append(len(set(mapping.values())))

    # emit five-field rows in start-time order, ties broken by flow index
    five = [{'src': f['src'], 'dst': f['dst'], 'pg': 3,
             'size': f['size'], 'time': f['start_time_s']}
            for f in sorted(out, key=lambda x: (x['start_time_s'],
                                                 x['flow_index']))]
    meta = {'feature': 'F2_fanin_dispersion',
            'empirical_hist': hist,
            'mean_effective_fanin': (sum(distinct_after) / len(distinct_after)
                                     if distinct_after else 0.0),
            'requests_remapped': len(distinct_after)}
    return five, meta


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--target', required=True, help='synthetic five-field trace (or manifest for F2)')
    ap.add_argument('--reference', required=True, help='td empirical trace (or manifest for F2)')
    ap.add_argument('--feature', required=True,
                    choices=('F1', 'F5', 'F1F5', 'F2', 'F2F5', 'F1F2F5'))
    ap.add_argument('--seed', type=int, default=10)
    ap.add_argument('--window', type=float, default=0.002)
    ap.add_argument('--output', required=True)
    ap.add_argument('--manifest', default=None)
    args = ap.parse_args()

    base_load = None
    meta = {'feature': args.feature, 'seed': args.seed, 'steps': []}

    if args.feature in ('F2', 'F2F5', 'F1F2F5'):
        # F2 first: manifest-level shard remapping -> five-field rows,
        # then optionally compose F1/F5 pure functions on the same rows
        with open(args.target) as f:
            target_m = json.load(f)
        with open(args.reference) as f:
            ref_m = json.load(f)
        rows, m2 = perturb_fanin(target_m, ref_m, args.seed)
        base_load = offered_load(
            [{'size': f['size']} for f in target_m['flows']], args.window)
        meta['steps'].append(m2)
        if args.feature in ('F2F5', 'F1F2F5'):
            ref = read_trace(args.reference.replace('.manifest.json', '.txt')
                             if args.reference.endswith('.json')
                             else args.reference)
        if args.feature == 'F1F2F5':
            rows, m1 = perturb_size(rows, ref, args.seed)
            meta['steps'].append(m1)
        if args.feature in ('F2F5', 'F1F2F5'):
            rows, m5 = perturb_timing(rows, ref, args.seed)
            meta['steps'].append(m5)
    else:
        target = read_trace(args.target)
        ref = read_trace(args.reference)
        base_load = offered_load(target, args.window)
        meta['base_offered_bytes_per_s'] = base_load
        rows = target
        if args.feature in ('F1', 'F1F5'):
            rows, m1 = perturb_size(rows, ref, args.seed)
            meta['steps'].append(m1)
        if args.feature in ('F5', 'F1F5'):
            rows, m5 = perturb_timing(rows, ref, args.seed)
            meta['steps'].append(m5)

    new_load = offered_load(rows, args.window)
    rel = abs(new_load - base_load) / base_load
    meta['new_offered_bytes_per_s'] = new_load
    meta['load_relative_drift'] = rel
    meta['load_invariant_within_1pct'] = rel <= 0.01
    if rel > 0.01:
        raise SystemExit(f'load invariant violated: {rel:.4%}')
    write_trace(args.output, rows)
    if args.manifest:
        Path(args.manifest).write_text(json.dumps(meta, indent=2) + '\n')
    print(json.dumps(meta))


if __name__ == '__main__':
    main()
