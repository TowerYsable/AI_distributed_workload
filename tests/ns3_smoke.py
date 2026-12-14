#!/usr/bin/python3
"""End-to-end ns-3 smoke test for one generated trace (design gate #6).

Generates the smallest matrix cell (rdma_write_incast, load 0.3, ~1.9k flows),
writes a config equivalent to scripts/safecut/run_one.py, runs the simulator
and verifies that every flow is scheduled without the early-EOF clamp.

Skip (exit 77) when the ns-3 binary has not been built. Point ``NS3_ROOT`` at
a built RoB-ns-3 checkout, or set ``NS3_BINARY`` directly to
``build/scratch/network-load-balance``.
"""
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from lib import topology  # noqa: E402

NS3_ROOT = Path(os.environ.get("NS3_ROOT", PROJECT_ROOT / "ns3"))
BINARY = Path(os.environ.get(
    "NS3_BINARY",
    NS3_ROOT / "build" / "scratch" / "network-load-balance"))
DEFAULT_TOPOLOGY = PROJECT_ROOT / "ns3" / "topology" / "leaf_spine_128_100G_OS2.txt"
TOPOLOGY = os.environ.get("NS3_TOPOLOGY", str(DEFAULT_TOPOLOGY))
from generators.gen_incast import generate_incast  # noqa: E402

START = 2.0
DURATION = 0.002
COOLDOWN = 0.02


def write_config(run_dir, policy='ECMP', load_pct=30, fanout=16,
                 scenario='synchronized_fanin'):
    """Config mirroring scripts/safecut/run_one.py's template.

    The smoke test validates the trace->simulator pipeline rather than any
    load-balancing policy, so it defaults to ECMP: SafeCut-NoHold in the
    current simulator branch does not drain within the cooldown for fan-in
    workloads (observed ~50% flows unfinished), while ECMP and Full-SafeCut
    complete every flow. Policy experiments belong in run_campaign.py.
    """
    p = run_dir
    cfg = f"""TOPOLOGY_FILE {TOPOLOGY}
FLOW_FILE {p / 'flow.txt'}
FLOW_INPUT_FILE {p / 'flow_input_log.txt'}
CNP_OUTPUT_FILE {p / 'cnp.txt'}
FCT_OUTPUT_FILE {p / 'fct.txt'}
PFC_OUTPUT_FILE {p / 'pfc.txt'}
QLEN_MON_FILE {p / 'qlen.txt'}
VOQ_MON_FILE {p / 'voq.txt'}
VOQ_MON_DETAIL_FILE {p / 'voq_detail.txt'}
UPLINK_MON_FILE {p / 'uplink.txt'}
CONN_MON_FILE {p / 'conn.txt'}
EST_ERROR_MON_FILE {p / 'est_error.txt'}
QLEN_MON_START {START}
QLEN_MON_END {START + DURATION}
SIMULATOR_EXTRA_TIME {COOLDOWN}
SW_MONITORING_INTERVAL 10000
FLOWGEN_START_TIME {START}
FLOWGEN_STOP_TIME {START + DURATION}
BUFFER_SIZE 9
CC_MODE 1
LB_MODE 10
ENABLE_PFC 1
ENABLE_IRN 0
CONWEAVE_TX_EXPIRY_TIME 300
CONWEAVE_REPLY_TIMEOUT_EXTRA 4
CONWEAVE_PATH_PAUSE_TIME 16
CONWEAVE_EXTRA_VOQ_FLUSH_TIME 16
CONWEAVE_DEFAULT_VOQ_WAITING_TIME 200
ALPHA_RESUME_INTERVAL 1
RATE_DECREASE_INTERVAL 4
CLAMP_TARGET_RATE 0
RP_TIMER 300
FAST_RECOVERY_TIMES 1
EWMA_GAIN 0.00390625
RATE_AI 40Mb/s
RATE_HAI 100Mb/s
MIN_RATE 100Mb/s
DCTCP_RATE_AI 1000Mb/s
ERROR_RATE_PER_LINK 0
L2_CHUNK_SIZE 4000
L2_ACK_INTERVAL 1
L2_BACK_TO_ZERO 0
RATE_BOUND 1
HAS_WIN 1
VAR_WIN 0
FAST_REACT 0
MI_THRESH 0
INT_MULTI 1
GLOBAL_T 1
U_TARGET 0.95
MULTI_RATE 0
SAMPLE_FEEDBACK 0
ENABLE_QCN 1
USE_DYNAMIC_PFC_THRESHOLD 1
PACKET_PAYLOAD_SIZE 1000
LINK_DOWN 0 0 0
KMAX_MAP 1 100000000000 180
KMIN_MAP 1 100000000000 60
PMAX_MAP 1 100000000000 0.95
LOAD {load_pct}
RANDOM_SEED 10
SAFECUT_POLICY {policy}
SAFECUT_CAMPAIGN smoke
SAFECUT_RUN smoke
SAFECUT_FANOUT {fanout}
SAFECUT_SCENARIO {scenario}
SAFECUT_LOAD_BASIS tor_uplink
SAFECUT_FAST_LOGGING 0
SAFECUT_PACKET_TRACE 0
SAFECUT_LINK_RATE 100
SAFECUT_GAP_TRACE 0
SAFECUT_GAP_TRACE_FILE {p / 'gap_trace.csv'}
SAFECUT_GATE_PASSIVE_TIMEOUT_US 100.0
SAFECUT_GATE_PASSIVE_RISK_US 100.0
SAFECUT_GATE_MIN_PACKETS 32
SAFECUT_GATE_MIN_BYTES 32768
SAFECUT_GATE_MIN_AGE_US 16.0
SAFECUT_GATE_MIN_SCORE 0.15
SAFECUT_GATE_MIN_DELTA_US 8.0
SAFECUT_GATE_MAX_ABORT_RATE 0.95
SAFECUT_TOCTOU_MODE 0
SAFECUT_TOCTOU_VICTIM_SRC 0
SAFECUT_TOCTOU_VICTIM_DST 17
SAFECUT_TOCTOU_OLD_SPINE 136
SAFECUT_TOCTOU_ALT_SPINE 137
SAFECUT_TOCTOU_BURST_PG 4
SAFECUT_TOCTOU_BACKGROUND_PG 5
SAFECUT_TOCTOU_TRIGGER_S 2.0001
SAFECUT_TOCTOU_HOLD_US 8.0
SAFECUT_TOCTOU_DELTA_FRACTION 0.5
SAFECUT_TOCTOU_PERTURBATION smoke
SAFECUT_TOCTOU_RESOURCE_CAP_BYTES 2097152
SAFECUT_TOCTOU_SOURCE_TOR 128
SAFECUT_TOCTOU_DESTINATION_TOR 129
SAFECUT_AUDIT_FILE {p / 'transition_audit.csv'}
SAFECUT_EVENT_FILE {p / 'event_log.csv'}
SAFECUT_RESOURCE_FILE {p / 'resource_timeseries.csv'}
SAFECUT_ATTRIBUTION_FILE {p / 'ooo_attribution.csv'}
SAFECUT_TOCTOU_QUEUE_TRACE 0
SAFECUT_TOCTOU_QUEUE_TRACE_FILE {p / 'toctou_queue.csv'}
SAFECUT_TOCTOU_QUEUE_TRACE_INTERVAL_NS 64
SAFECUT_TOCTOU_QUEUE_TRACE_WINDOW_US 1400.0
SAFECUT_TOCTOU_PHYSICAL_DRAIN_MAX_US 1300.0
SAFECUT_TOCTOU_VICTIM_TRACE 0
SAFECUT_TOCTOU_VICTIM_TRACE_FILE {p / 'toctou_victim.csv'}
NATIVE_CONGA_FLOWLET_TIMEOUT_US 100.0
NATIVE_LETFLOW_FLOWLET_TIMEOUT_US 100.0
"""
    cfg_path = p / 'config.txt'
    cfg_path.write_text(cfg)
    return cfg_path


def main():
    if not BINARY.exists():
        print(f'SKIP: ns-3 binary not found at {BINARY}\n'
              'Set NS3_ROOT to a built RoB-ns-3 checkout, or set NS3_BINARY '
              'to build/scratch/network-load-balance.')
        return 77

    with tempfile.TemporaryDirectory() as td:
        run_dir = Path(td)
        trace = run_dir / 'flow.txt'
        manifest = run_dir / 'flow.manifest.json'
        generate_incast(10, DURATION, 0.3, topology(), trace, manifest)
        expected = int(trace.read_text().splitlines()[0])
        cfg_path = write_config(run_dir)
        log_path = run_dir / 'config.log'
        # ns-3 shared libraries live in build/; run_one.py exports the same
        # LD_LIBRARY_PATH before invoking the binary.
        env = None
        lib_dir = str(NS3_ROOT / 'build')
        if (NS3_ROOT / 'build').exists():
            env = dict(__import__('os').environ)
            env['LD_LIBRARY_PATH'] = lib_dir + ':' + env.get(
                'LD_LIBRARY_PATH', '')
        with log_path.open('w') as log:
            proc = subprocess.run([str(BINARY), str(cfg_path)],
                                  cwd=str(NS3_ROOT), stdout=log,
                                  stderr=subprocess.STDOUT, timeout=900,
                                  env=env)
        log = log_path.read_text(errors='replace')
        if proc.returncode != 0:
            print(log[-4000:])
            raise SystemExit(f'ns-3 exited {proc.returncode}')
        # Only the early-EOF clamp is an error. The "over the prefixed number
        # ... THIS IS THE LAST FLOW TO SEND" line is the normal end-of-input
        # marker (ReadFlowInput is polled once after the final flow).
        if 'ended early' in log:
            print(log[-4000:])
            raise SystemExit('ns-3 reported an early-EOF flow-input clamp')
        import re
        match = re.search(r'finished so far:\s*(\d+)/ total:\s*(\d+)', log)
        if not match:
            print(log[-4000:])
            raise SystemExit('ns-3 completion line not found in log')
        finished, total = int(match.group(1)), int(match.group(2))
        if not (finished == total == expected):
            raise SystemExit(
                f'ns-3 finished {finished}/{total}, trace header says '
                f'{expected}')
        fct_lines = [ln for ln in
                     (run_dir / 'fct.txt').read_text().splitlines() if ln.strip()]
        if len(fct_lines) != expected:
            raise SystemExit(
                f'fct.txt has {len(fct_lines)} records, expected {expected}')
        print(f'SMOKE OK: {expected} flows generated, {finished}/{total} '
              f'finished, {len(fct_lines)} FCT records')
        return 0


if __name__ == '__main__':
    sys.exit(main())
