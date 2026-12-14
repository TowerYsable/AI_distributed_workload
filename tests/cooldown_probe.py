#!/usr/bin/python3
"""Probe whether non-draining td hit-fetch cells converge with a longer
cooldown (slow drain) or stay congested (persistent overload).

Runs td kv_hit_fetch L70/L90 under ECMP with cooldowns 0.02 s (campaign
default), 0.1 s and 0.3 s, comparing finished/total flows, FCT records,
NAK/retrans/drop counters and PFC pauses. Container-only; Python 3.8.
"""
import os
import re
import subprocess
import sys
import time
from pathlib import Path

PROJECT_ROOT = GEN_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from lib import topology  # noqa: E402
from generators.gen_kv import generate_kv_trace  # noqa: E402
from tests.ns3_smoke import (  # noqa: E402
    write_config, BINARY, DURATION, NS3_ROOT)

FINISH_RE = re.compile(r'finished so far:\s*(\d+)/ total:\s*(\d+)')
COOLDOWNS = (0.02, 0.1, 0.3)
LOADS = (70, 90)


def main():
    if not BINARY.exists():
        print('SKIP: ns-3 binary missing at %s' % BINARY)
        return 77
    topo = topology()
    env = dict(os.environ)
    env['LD_LIBRARY_PATH'] = (str(NS3_ROOT / 'build') + ':'
                              + env.get('LD_LIBRARY_PATH', ''))
    out_root = PROJECT_ROOT / 'runs' / 'P0_cooldown_probe'
    out_root.mkdir(parents=True, exist_ok=True)
    summary = []
    for load_pct in LOADS:
        load = load_pct / 100.0
        gen_dir = out_root / ('gen_%d' % load_pct)
        gen_dir.mkdir(exist_ok=True)
        trace = gen_dir / 'flow.txt'
        manifest = gen_dir / 'flow.manifest.json'
        if not trace.exists():
            generate_kv_trace('kv_hit_fetch', 10, DURATION, load, topo,
                              str(trace), str(manifest))
        expected = int(trace.read_text().splitlines()[0])
        for cooldown in COOLDOWNS:
            run_dir = out_root / ('L%d_cd%s' % (load_pct, cooldown))
            run_dir.mkdir(exist_ok=True)
            # write_config points FLOW_FILE at run_dir/flow.txt, so the
            # generated trace must live in each run directory.
            (run_dir / 'flow.txt').write_bytes(trace.read_bytes())
            (run_dir / 'flow.manifest.json').write_bytes(
                manifest.read_bytes())
            cfg = write_config(run_dir, policy='ECMP', load_pct=load_pct,
                               fanout=8, scenario='cooldown_probe')
            text = cfg.read_text().replace(
                'SIMULATOR_EXTRA_TIME 0.02',
                'SIMULATOR_EXTRA_TIME %s' % cooldown)
            cfg.write_text(text)
            t0 = time.time()
            with (run_dir / 'config.log').open('w') as log:
                proc = subprocess.run([str(BINARY), str(cfg)],
                                      cwd=str(NS3_ROOT), stdout=log,
                                      stderr=subprocess.STDOUT, env=env,
                                      timeout=3000)
            wall = time.time() - t0
            text = (run_dir / 'config.log').read_text(errors='replace')
            stats = [ln for ln in text.splitlines()
                     if 'ROB_RDMA_STATS' in ln]
            fct_n = len([ln for ln in
                         (run_dir / 'fct.txt').read_text(
                             errors='replace').splitlines() if ln.strip()])
            m = FINISH_RE.search(text)
            # Marker only printed on full early completion; otherwise the
            # run reached full duration and completion is read from fct.txt.
            finished = int(m.group(1)) if m else fct_n
            total = int(m.group(2)) if m else expected
            row = {'load': load_pct, 'cooldown_s': cooldown,
                   'rc': proc.returncode, 'wall_s': round(wall, 1),
                   'expected': expected, 'finished': finished,
                   'total': total, 'fct_records': fct_n,
                   'complete_pct': round(100.0 * finished / expected, 2),
                   'stats': stats[-1] if stats else ''}
            summary.append(row)
            print('L%-3d cd=%ss finished=%d/%d (%s%%) fct=%d wall=%ss'
                  % (load_pct, cooldown, finished, expected,
                     row['complete_pct'], fct_n, row['wall_s']), flush=True)
            print(row['stats'], flush=True)
    (out_root / 'cooldown_probe_summary.json').write_text(
        __import__('json').dumps(summary, indent=2) + '\n')
    print('report -> %s' % (out_root / 'cooldown_probe_summary.json'))


if __name__ == '__main__':
    sys.exit(main())
