#!/usr/bin/python3
"""Synthetic collective traffic generator.

Two properties are required of this generator, and both were previously broken.

1. The trace must respond to the offered-load parameter. The caller never
   passed a load and the generator ignored it, so M1a/E5/E5b runs labelled
   "30%" and "90%" produced byte-identical 4096-flow traces. --load now derives
   the round period from the per-round byte volume so the target offered load
   is actually realised on the source link.

2. The per-round byte volume must be consistent across patterns. Offered load
   is fixed by the bytes an endpoint injects per collective round, NOT by the
   size of an individual flow. The defaults are ~8 MiB per endpoint per round
   for allreduce (one 8 MiB ring flow), permutation (one 8 MiB partner flow)
   and all-to-all (64 KiB x 127 peers).

--round-bytes therefore makes the per-round volume the controlled quantity and
derives the per-flow size from it, so the round count depends only on
(load, window) and is independent of pattern and world size. Pass
--round-bytes 0 to fall back to the explicit --*-size values.
"""
import argparse
import random
import sys
from pathlib import Path

BASE_T = 2.0
DEFAULT_LINK_RATE_GBPS = 100.0
MIN_PERIOD_S = 1e-5
DEFAULT_ROUND_BYTES = 8 * 1024 * 1024
DEFAULT_ROUNDS = 5
WARN_ROUNDS = 200


def write_flows(lines, path):
    out = Path(path)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open('w') as f:
        f.write('%d\n' % len(lines))
        for src, dst, size, t in lines:
            f.write('%d %d 3 %d %.9f\n' % (src, dst, size, t))


def effective_round_bytes(args):
    """Bytes each endpoint injects per collective round.

    --rounds takes precedence: it pins the number of rounds inside the
    measurement window, so shortening the window changes how much work a run
    does without changing the shape of the workload. Otherwise --round-bytes is
    used verbatim.

    The offered load is realised by the round period, so total bytes per
    endpoint is load * window * link_rate / 8 regardless of how it is sliced.
    Runtime tracks that total, which is why --rounds (not the flow size) is the
    knob that matters.
    """
    if args.rounds > 0 and args.load > 0 and args.duration > 0:
        total = (args.load / 100.0) * args.link_rate_gbps * 1e9 * args.duration / 8.0
        return max(1, int(total // args.rounds))
    return args.round_bytes


def flow_size_bytes(pattern, args, round_bytes):
    """Bytes carried by one flow of this pattern.

    Derived from the per-round byte budget when it is positive, otherwise taken
    from the explicit legacy --*-size option for the pattern.
    """
    if round_bytes > 0:
        if pattern in ('allreduce', 'permutation'):
            return round_bytes
        if pattern == 'alltoall':
            return max(1, round_bytes // max(1, args.world - 1))
    else:
        if pattern == 'allreduce':
            return args.ring_size
        if pattern == 'permutation':
            return args.perm_size
        if pattern == 'alltoall':
            return args.all_size
    raise ValueError(f'unknown pattern {pattern}')


def bytes_per_host_per_round(pattern, args, size):
    """Bytes each endpoint injects during one collective round."""
    if pattern in ('allreduce', 'permutation'):
        return size
    if pattern == 'alltoall':
        return size * (args.world - 1)
    raise ValueError(f'unknown pattern {pattern}')


def derive_period(per_round_bytes, args):
    """Round period that realises --load on one source link.

    offered_load = bytes_per_host_per_round * 8 / (period * link_rate)
    => period = bytes_per_host_per_round * 8 / (offered_load * link_rate)
    """
    if args.load <= 0:
        return args.period, False
    load_frac = args.load / 100.0
    link_rate_bps = args.link_rate_gbps * 1e9
    period = per_round_bytes * 8.0 / (load_frac * link_rate_bps)
    return max(period, MIN_PERIOD_S), True


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--pattern', required=True,
                    choices=['allreduce', 'permutation', 'alltoall'])
    ap.add_argument('--world', type=int, default=64)
    ap.add_argument('--seed', type=int, default=10)
    ap.add_argument('--duration', type=float, default=0.5)
    ap.add_argument('--period', type=float, default=0.05,
                    help='round period; ignored when --load > 0')
    ap.add_argument('--load', type=float, default=0,
                    help='target offered load in percent on one source link '
                         '(0 = use --period verbatim)')
    ap.add_argument('--link-rate-gbps', type=float, default=DEFAULT_LINK_RATE_GBPS)
    ap.add_argument('--rounds', type=int, default=DEFAULT_ROUNDS,
                    help='target number of collective rounds inside the window. '
                         'Overrides --round-bytes and derives the per-round byte '
                         'budget from the offered load, so the round structure '
                         'stays fixed when the window is shortened. '
                         '0 = fall back to --round-bytes.')
    ap.add_argument('--round-bytes', type=int, default=DEFAULT_ROUND_BYTES,
                    help='bytes each endpoint injects per collective round; '
                         'per-flow sizes are derived from it. 0 = use the '
                         'explicit --*-size options instead.')
    ap.add_argument('--ring-size', type=int, default=8 * 1024 * 1024,
                    help='allreduce: bytes per ring flow (only when --round-bytes 0)')
    ap.add_argument('--perm-size', type=int, default=8 * 1024 * 1024,
                    help='permutation: bytes per partner flow (only when --round-bytes 0)')
    ap.add_argument('--all-size', type=int, default=64 * 1024,
                    help='alltoall: bytes per peer flow (only when --round-bytes 0)')
    ap.add_argument('--host-skew-us', type=float, default=1.0,
                    help='per-endpoint start offset in microseconds, applied to '
                         'allreduce/permutation/alltoall. The 1.0 default '
                         'preserves their original behaviour.')
    ap.add_argument('--output', required=True)
    args = ap.parse_args()

    rng = random.Random(args.seed)

    round_bytes = effective_round_bytes(args)
    size = flow_size_bytes(args.pattern, args, round_bytes)
    per_round = bytes_per_host_per_round(args.pattern, args, size)
    period, load_derived = derive_period(per_round, args)
    # Epsilon guards the float boundary: when the period is derived as
    # duration/rounds, duration/period can land on 4.999999 and a bare floor
    # would silently drop a round.
    rounds = max(1, int(args.duration / period + 1e-9))
    # Per-endpoint start offset for allreduce/permutation/all-to-all. The 1 us
    # default reproduces their original behaviour exactly.
    host_skew = args.host_skew_us * 1e-6

    flows = []
    for r in range(rounds):
        phase = BASE_T + r * period
        endpoints = list(range(args.world))
        if args.pattern == 'allreduce':
            # Ring traffic captures the synchronization dependency used by a ring iteration.
            for i in endpoints:
                flows.append((i, (i + 1) % args.world, size, phase + i * host_skew))
        elif args.pattern == 'permutation':
            partners = endpoints[:]
            rng.shuffle(partners)
            for i, j in zip(endpoints, partners):
                if i == j:
                    partners[i], partners[(i + 1) % args.world] = partners[(i + 1) % args.world], partners[i]
            for i, j in zip(endpoints, partners):
                flows.append((i, j, size, phase + i * host_skew))
        elif args.pattern == 'alltoall':
            for i in endpoints:
                for j in endpoints:
                    if i != j:
                        flows.append((i, j, size, phase + host_skew * (i % 16)))
    write_flows(flows, args.output)
    print('wrote %d flows to %s (pattern=%s load=%s round_bytes=%d '
          'flow_size=%d period=%.9fs rounds=%d target_rounds=%s%s)'
          % (len(flows), args.output, args.pattern, args.load, per_round,
             size, period, rounds,
             args.rounds if (args.rounds > 0 and args.load > 0) else '-',
             ' derived' if load_derived else ' explicit'))
    if rounds > WARN_ROUNDS:
        sys.stderr.write(
            'WARNING: %d rounds in a %.6gs window (period %.3gus) -- this run '
            'will be very slow. Raise --round-bytes or shorten the window.\n'
            % (rounds, args.duration, period * 1e6))


if __name__ == '__main__':
    main()
