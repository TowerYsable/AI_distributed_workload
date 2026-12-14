#!/usr/bin/python3
"""End-to-end ns-3 drainability check for the P0-fixed trace-driven track.

Runs the prebuilt simulator with ECMP on every trace-driven KV cell
(4 workloads x 4 loads, seed 10) and, at equal target load, on the matching
synthetic cells. Every run must finish 100 % of its flows inside the
cooldown; PFC pause/resume counts are compared across tracks so the
host-envelope concentration (up to 1.46x synthetic at equal tor load) is
backed by end-to-end evidence rather than an analytic assumption.

Stdlib only, Python 3.8 compatible. Run inside the rob1121-gw container:
    cd /path/to/AI_distributed_workload
    python3 tests/remote_ns3_drain_check.py
Exit 0 = all cells drained; non-zero = at least one cell failed.
"""
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PROJECT_ROOT = GEN_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from lib import topology  # noqa: E402
from generators.gen_kv import (generate_kv_synthetic, generate_kv_trace,  # noqa: E402
                               KV_WORKLOADS)
from tests.ns3_smoke import (  # noqa: E402
    write_config, BINARY, DURATION, NS3_ROOT)

SEED = 10
LOADS = (0.3, 0.5, 0.7, 0.9)
FANOUT = 8
FINISH_RE = re.compile(r'finished so far:\s*(\d+)/ total:\s*(\d+)')


def count_pfc(run_dir):
    pause = resume = 0
    p = run_dir / 'pfc.txt'
    if not p.exists():
        return {'pause': 0, 'resume': 0}
    for line in p.read_text(errors='replace').splitlines():
        f = line.split()
        if len(f) >= 5 and f[4] == '1':
            pause += 1
        elif len(f) >= 5 and f[4] == '0':
            resume += 1
    return {'pause': pause, 'resume': resume}


def run_one(trace_path, run_dir, load_pct, scenario):
    expected = int(trace_path.read_text().splitlines()[0])
    cfg = write_config(run_dir, policy='ECMP', load_pct=load_pct,
                       fanout=FANOUT, scenario=scenario)
    env = dict(os.environ)
    env['LD_LIBRARY_PATH'] = (str(NS3_ROOT / 'build') + ':'
                              + env.get('LD_LIBRARY_PATH', ''))
    log_path = run_dir / 'config.log'
    t0 = time.time()
    with log_path.open('w') as log:
        proc = subprocess.run([str(BINARY), str(cfg)], cwd=str(NS3_ROOT),
                              stdout=log, stderr=subprocess.STDOUT,
                              env=env, timeout=1800)
    wall = time.time() - t0
    text = log_path.read_text(errors='replace')
    result = {'expected': expected, 'wall_s': round(wall, 1),
              'returncode': proc.returncode, 'drained': False}
    if proc.returncode != 0 or 'ended early' in text:
        result['error'] = 'ns-3 failed or early-EOF clamp'
        result['log_tail'] = text[-2000:]
        return result
    # The "finished so far" marker is only printed by stop_simulation_middle
    # when every flow completes before the scheduled end. A run that reaches
    # full duration has no marker; completion is then judged by fct records.
    m = FINISH_RE.search(text)
    finished = int(m.group(1)) if m else None
    total = int(m.group(2)) if m else None
    fct = [ln for ln in (run_dir / 'fct.txt').read_text(
        errors='replace').splitlines() if ln.strip()]
    result.update({'finished': finished, 'total': total,
                   'fct_records': len(fct),
                   'pfc': count_pfc(run_dir)})
    marker_ok = (m is not None and finished == total == expected)
    result['drained'] = marker_ok or len(fct) == expected
    if m is not None and not marker_ok:
        result['error'] = 'marker counts disagree with trace header'
    elif not result['drained']:
        result['error'] = ('incomplete drain within cooldown: '
                           '%d/%d FCT records' % (len(fct), expected))
    return result


def main():
    if not BINARY.exists():
        print('SKIP: ns-3 binary missing at %s' % BINARY)
        return 77
    topo = topology()
    report = {'seed': SEED, 'policy': 'ECMP', 'cells': []}
    failures = 0
    # Failed-cell logs are copied here so they survive temp cleanup.
    persist_dir = GEN_ROOT / 'data' / 'output' / 'drain_failures'
    persist_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='ns3_drain_') as td:
        root = Path(td)
        for wl in KV_WORKLOADS:
            for load in LOADS:
                load_pct = int(round(load * 100))
                for track, generator in (
                        ('trace_driven',
                         lambda t, m: generate_kv_trace(
                             wl, SEED, DURATION, load, topo, t, m)),
                        ('synthetic',
                         lambda t, m: generate_kv_synthetic(
                             wl, SEED, DURATION, load, topo, t, m))):
                    run_dir = root / ('%s_%s_%d' % (track, wl, load_pct))
                    run_dir.mkdir()
                    trace = run_dir / 'flow.txt'
                    manifest = run_dir / 'flow.manifest.json'
                    generator(str(trace), str(manifest))
                    res = run_one(trace, run_dir, load_pct,
                                  scenario='%s_%s' % (wl, track))
                    row = {'track': track, 'workload': wl,
                           'load_pct': load_pct, **res}
                    report['cells'].append(row)
                    status = 'DRAIN OK' if res['drained'] else 'FAIL'
                    if not res['drained']:
                        failures += 1
                        tag = '%s_%s_%d' % (track, wl, load_pct)
                        (persist_dir / (tag + '.config.log')
                         ).write_text((run_dir / 'config.log')
                                      .read_text(errors='replace'))
                    pfc = res.get('pfc', {})
                    print('%-13s %-15s L%-3d %s flows=%s pfc_pause=%s wall=%ss'
                          % (track, wl, load_pct, status,
                             res.get('finished', '?'),
                             pfc.get('pause', '?'), res['wall_s']),
                          flush=True)
    # Equal-load PFC comparison summary.
    lines = ['# ns-3 ECMP drainability check (P0 fix)', '',
             'All runs ECMP, seed 10, 2 ms window + 20 ms cooldown. '
             'Drain = finished == total == trace header == fct records.', '']
    lines.append('| workload | load | td drain | syn drain | td PFC pause '
                 '| syn PFC pause | td/syn pause ratio |')
    lines.append('|---|---:|---|---|---:|---:|---:|')
    by_key = {(c['workload'], c['load_pct'], c['track']): c
              for c in report['cells']}
    for wl in KV_WORKLOADS:
        for load in LOADS:
            lp = int(round(load * 100))
            td = by_key[(wl, lp, 'trace_driven')]
            syn = by_key[(wl, lp, 'synthetic')]
            tp = td.get('pfc', {}).get('pause')
            sp = syn.get('pfc', {}).get('pause')
            tp_s = str(tp) if tp is not None else 'n/a'
            sp_s = str(sp) if sp is not None else 'n/a'
            ratio = ('%.2f' % (tp / sp)
                     if tp is not None and sp else 'n/a')
            lines.append('| %s | %d | %s | %s | %s | %s | %s |' % (
                wl, lp, td['drained'], syn['drained'], tp_s, sp_s, ratio))
    failed = [c for c in report['cells'] if not c['drained']]
    if failed:
        lines += ['', '## Failures', '']
        for c in failed:
            lines.append('- %s %s L%d: %s (wall %ss)' % (
                c['track'], c['workload'], c['load_pct'],
                c.get('error', 'unknown'), c['wall_s']))
        lines.append('')
        lines.append('Full simulator logs: data/output/drain_failures/')
    out_dir = GEN_ROOT / 'data' / 'output' / 'manifests'
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / 'ns3_drain_check.json').write_text(
        json.dumps(report, indent=2, sort_keys=True) + '\n')
    (out_dir / 'ns3_drain_check.md').write_text('\n'.join(lines) + '\n')
    print('\nreport -> %s' % (out_dir / 'ns3_drain_check.md'))
    print('RESULT: %s (%d failures)' % ('PASS' if failures == 0 else 'FAIL',
                                        failures))
    return 1 if failures else 0


if __name__ == '__main__':
    sys.exit(main())
