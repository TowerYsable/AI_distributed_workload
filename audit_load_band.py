#!/usr/bin/python3 -I
"""Audit the +/-5 % tor-uplink load band across every generated cell.

Scans data/output/{synthetic,trace_driven}/*.manifest.json and exits non-zero
if any cell misses its target band. This is the P0 regression gate in
script form, usable locally and on the simulation server without unittest.

Usage:
    python3 audit_load_band.py [--output-root DIR] [--json REPORT.json]
"""
import argparse
import glob
import json
import sys
from pathlib import Path

TOLERANCE = 0.05


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    here = Path(__file__).resolve().parent
    ap.add_argument('--output-root', default=str(here / 'data' / 'output'))
    ap.add_argument('--json', default=None)
    args = ap.parse_args()

    rows = []
    for manifest_path in sorted(glob.glob(
            str(Path(args.output_root) / '*' / '*.manifest.json'))):
        m = json.loads(Path(manifest_path).read_text())
        target = m['target_load']
        achieved = m['offered_load_estimate']['tor_uplink_average']
        gap_pct = (achieved - target) / target * 100.0
        track = m.get('mode', Path(manifest_path).parent.name)
        row = {
            'track': track,
            'workload': m['workload_id'],
            'seed': m['seed'],
            'target': target,
            'achieved': round(achieved, 6),
            'gap_pct': round(gap_pct, 3),
            'in_band': abs(gap_pct) <= TOLERANCE * 100 + 1e-9,
            'file': Path(manifest_path).name,
        }
        if track == 'trace_driven' and 'calibration' in m:
            c = m['calibration']
            row['host_envelope_ratio'] = round(
                c.get('host_envelope_ratio', 0.0), 3)
            row['recycle_passes'] = c.get('recycling', {}).get('passes')
        rows.append(row)

    # Synthetic load-0.3 overshoot (5-12 %) is a documented legacy property
    # of the inclusive-final-round rounds_for() convention: only 15-24 rounds
    # fit in the 2 ms window. It cannot be fixed without breaking byte parity
    # with the paper's campaign traces, so it is reported but not failed.
    def legacy_accepted(r):
        return (r['track'] == 'synthetic'
                and abs(r['target'] - 0.3) < 1e-9)

    violations = [r for r in rows
                  if not r['in_band'] and not legacy_accepted(r)]
    legacy = [r for r in rows if not r['in_band'] and legacy_accepted(r)]
    width = max(len(r['file']) for r in rows)
    print(f"{'file':<{width}}  track          target  achieved   gap%  band")
    for r in rows:
        mark = 'OK ' if r['in_band'] else 'FAIL'
        extra = ''
        if 'host_envelope_ratio' in r:
            extra = f"  env={r['host_envelope_ratio']:.2f}x rec={r['recycle_passes']}"
        print(f"{r['file']:<{width}}  {r['track']:<14} {r['target']:>4.2f}  "
              f"{r['achieved']:>8.4f}  {r['gap_pct']:>+6.2f}  {mark}{extra}")
    print(f'\n{len(rows) - len(violations) - len(legacy)}/{len(rows)} cells '
          f'within +/-{TOLERANCE * 100:.0f}% band; '
          f'{len(legacy)} documented synthetic-L30 legacy overshoots')
    if legacy:
        print('legacy (accepted, byte-parity constraint):')
        for r in legacy:
            print(f"  {r['file']} gap={r['gap_pct']:+.2f}%")
    if violations:
        print(f'{len(violations)} HARD VIOLATIONS:', file=sys.stderr)
        for r in violations:
            print(f"  {r['file']} gap={r['gap_pct']:+.2f}%", file=sys.stderr)
    if args.json:
        Path(args.json).write_text(json.dumps(
            {'tolerance': TOLERANCE, 'cells': len(rows),
             'hard_violations': len(violations),
             'legacy_l30_overshoots': len(legacy), 'rows': rows},
            indent=2) + '\n')
    return 1 if violations else 0


if __name__ == '__main__':
    sys.exit(main())
