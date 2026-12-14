#!/usr/bin/python3
"""Validation gates for gen_workload (stdlib unittest, no pytest needed).

Covers the six gates from the design doc:
1. ns-3 five-field contract and ordering;
2. tor-uplink offered load within +/-5 % of target -- a HARD gate on every
   cell (P0 fix: target-band-first selection replaced host-envelope
   truncation, which systematically underloaded hot-prefix/miss-store);
3. per-workload semantics (incast fan-in and KV hit/miss/hot);
4. Mooncake loader regression (line counts, checksum, reuse statistics);
5. deterministic output (same seed -> identical sha256);
plus synthetic-track byte parity with vendor/traffic_gen/supplemental_gen.py.
The synthetic host envelope is retained as an advisory, bounded
concentration metric; per-round bursts still obey the 1.25x reference margin.
"""
import hashlib
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from lib import topology, PROJECT_ROOT  # noqa: E402
from lib.mooncake_loader import (load_trace, load_raw, verify_trace_file,
                                 load_provenance)  # noqa: E402
from lib.kv_model import KVSizingModel, plan_block_shards  # noqa: E402
from lib.load_control import order_preserving_compression  # noqa: E402
from lib.manifest_ext import base_manifest  # noqa: E402
from generators.gen_incast import generate_incast  # noqa: E402
from generators.gen_kv import (generate_kv_synthetic, generate_kv_trace,
                               WORKLOAD_MAP, KV_WORKLOADS)  # noqa: E402

TOPO = topology()
DURATION = 0.002
TEST_LOADS = (0.5, 0.9)
SEED = 10


def sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


class TestMooncakeLoader(unittest.TestCase):
    def test_checksums_and_line_counts(self):
        provenance = load_provenance()
        for filename, meta in provenance['files'].items():
            verify_trace_file(filename)  # raises on checksum drift
            self.assertEqual(len(load_raw(filename)), meta['requests'])

    def test_toolagent_statistics_regression(self):
        records, stats = load_trace('toolagent_trace.jsonl')
        self.assertEqual(stats['requests'], 23608)
        self.assertAlmostEqual(stats['global_reuse'], 0.553, delta=0.01)
        self.assertAlmostEqual(stats['per_request_reuse_mean'], 0.63,
                               delta=0.01)
        # Three-way classification must be non-degenerate.
        for label, fraction in stats['block_fractions'].items():
            self.assertGreater(fraction, 0.0, label)
        self.assertAlmostEqual(sum(stats['block_fractions'].values()), 1.0)

    def test_other_traces_load(self):
        for filename in ('conversation_trace.jsonl',
                         'synthetic_trace.jsonl',
                         'mooncake_trace.jsonl'):
            records, stats = load_trace(filename)
            self.assertEqual(len(records), stats['requests'])
            self.assertGreater(stats['total_block_occurrences'], 0)

    def test_compression_is_order_preserving(self):
        records, _ = load_trace('toolagent_trace.jsonl')
        ts = [r.timestamp_ms for r in records[:1000]]
        rel = order_preserving_compression(ts)
        # Positions stay inside [0, 1]; the first/last points sit at the
        # centre of their timestamp buckets, not exactly on the boundaries.
        self.assertGreaterEqual(rel[0], 0.0)
        self.assertLessEqual(rel[-1], 1.0)
        for a, b in zip(rel, rel[1:]):
            self.assertLess(a, b)  # strict: no synchronized ties remain
        # Backward-compatible legacy mode still pins the boundaries.
        legacy = order_preserving_compression(ts, spread_within_bucket=False)
        self.assertEqual(legacy[0], 0.0)
        self.assertEqual(legacy[-1], 1.0)


class TestGeneratedMatrix(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._tmp = tempfile.TemporaryDirectory()
        cls.tmp = Path(cls._tmp.name)
        cls.cells = {}
        for load in TEST_LOADS:
            # synthetic five (incast plus four KV workloads)
            cls._gen_syn('rdma_write_incast', load)
            for wl in KV_WORKLOADS:
                cls._gen_syn(wl, load)
            # trace driven four
            for wl in KV_WORKLOADS:
                cls._gen_td(wl, load)

    @classmethod
    def tearDownClass(cls):
        cls._tmp.cleanup()

    @classmethod
    def _gen_syn(cls, workload, load):
        txt = cls.tmp / f'syn_{workload}_{load}.txt'
        man = cls.tmp / f'syn_{workload}_{load}.json'
        if workload == 'rdma_write_incast':
            generate_incast(SEED, DURATION, load, TOPO, txt, man)
        else:
            generate_kv_synthetic(workload, SEED, DURATION, load, TOPO,
                                  txt, man)
        cls.cells[('synthetic', workload, load)] = (txt, man)

    @classmethod
    def _gen_td(cls, workload, load):
        txt = cls.tmp / f'td_{workload}_{load}.txt'
        man = cls.tmp / f'td_{workload}_{load}.json'
        generate_kv_trace(workload, SEED, DURATION, load, TOPO, txt, man)
        cls.cells[('trace_driven', workload, load)] = (txt, man)

    def _iter_cells(self):
        for key, (txt, man) in self.cells.items():
            with man.open() as f:
                yield key, txt, json.load(f)

    # -- gate 1: five-field contract ----------------------------------------
    def test_ns3_contract(self):
        for key, txt, manifest in self._iter_cells():
            lines = txt.read_text().splitlines()
            self.assertEqual(int(lines[0]), len(lines) - 1, key)
            for line in lines[1:]:
                fields = line.split()
                self.assertEqual(len(fields), 5, key)
                src, dst, pg, size, t = fields
                self.assertEqual(pg, '3', key)
                self.assertTrue(0 <= int(src) < TOPO.world, key)
                self.assertTrue(0 <= int(dst) < TOPO.world, key)
                self.assertGreater(int(size), 0, key)
            previous = None
            for flow in manifest['flows']:
                t_ns = flow['start_time_ns']
                if previous is not None:
                    self.assertGreaterEqual(t_ns, previous, key)
                previous = t_ns
            self.assertEqual(manifest['flow_count'], len(manifest['flows']))

    def test_manifest_schema_v1(self):
        required = {'schema_version', 'workload_family', 'workload_id',
                    'scenario', 'seed', 'world', 'duration_s', 'target_load',
                    'load_basis', 'generator', 'params', 'roles',
                    'offered_load_estimate'}
        for key, _, manifest in self._iter_cells():
            self.assertTrue(required <= set(manifest), key)
            self.assertEqual(manifest['schema_version'], 1)
            self.assertTrue(manifest['offered_load_estimate'])

    # -- gate 2: load band (hard contract for every cell) -------------------
    def test_all_cells_within_load_band(self):
        """Every cell on both tracks realizes its target tor-uplink load
        within +/-5 %. The trace-driven track uses target-band-first
        selection; underload is a hard failure (P0 gate) rather than a
        declared-but-accepted outcome.
        """
        for key, _, manifest in self._iter_cells():
            target = manifest['target_load']
            measured = manifest['offered_load_estimate'][
                'tor_uplink_average']
            self.assertLessEqual(
                abs(measured - target), target * 0.05 + 1e-9,
                (key, target, measured))
            self.assertGreater(measured, 0.0, key)

    def test_trace_envelope_reported_with_bounds(self):
        """Host concentration is disclosed, not silently truncated:

        * per-round bursts stay inside the 1.25x synthetic reference margin
          (the queueing-relevant quantity);
        * the window-average host-envelope ratio is bounded and explicitly
          reported (real trace-calibrated concentration can exceed the
          synthetic envelope at equal tor load; drainability is validated
          end-to-end in ns-3).
        """
        for key, _, manifest in self._iter_cells():
            if key[0] != 'trace_driven':
                continue
            calibration = manifest['calibration']
            envelope = calibration['host_envelope']
            self.assertTrue(
                envelope['per_round_within_synthetic_reference_period'],
                (key, envelope))
            ratio = calibration['host_envelope_ratio']
            self.assertGreater(ratio, 0.0, key)
            self.assertLessEqual(ratio, 1.5, (key, ratio))
            self.assertIn('host_envelope_binding_advisory', calibration)
            self.assertIn('host_envelope_mode', calibration)
            self.assertEqual(calibration['host_envelope_mode'], 'report')
            self.assertIn('recycling', calibration)
            self.assertIn('passes', calibration['recycling'])
            self.assertEqual(calibration['placement']
                             ['shard_entry_rotation'], True)
            self.assertEqual(calibration['placement']
                             ['prefill_ordinal_rotation'], True)

    # -- gate 3: semantics ---------------------------------------------------
    def test_incast_semantics(self):
        for load in TEST_LOADS:
            _, man = self.cells[('synthetic', 'rdma_write_incast', load)]
            manifest = json.loads(man.read_text())
            episodes = {}
            for flow in manifest['flows']:
                episodes.setdefault(flow['episode_id'], set()).add(flow['dst'])
                self.assertEqual(flow['operation'], 'rdma_write')
                self.assertNotEqual(TOPO.leaf_of(flow['src']),
                                    TOPO.leaf_of(flow['dst']))
            self.assertTrue(all(len(d) == 1 for d in episodes.values()))
            self.assertEqual(manifest['barrier_rounds'],
                             manifest['params']['rounds'])

    def test_kv_semantics(self):
        for load in TEST_LOADS:
            # miss-store: P->K writes exist, every event is a cache miss
            _, man = self.cells[('trace_driven', 'kv_miss_store', load)]
            m = json.loads(man.read_text())
            self.assertTrue(any(f['operation'] == 'kv_store'
                                for f in m['flows']))
            self.assertTrue(all(
                f['cache_hit'] is False
                for f in m['flows'] if 'cache_hit' in f))
            # hit-fetch: no stores, all cache hits
            _, man = self.cells[('trace_driven', 'kv_hit_fetch', load)]
            m = json.loads(man.read_text())
            self.assertFalse(any(f['operation'] == 'kv_store'
                                 for f in m['flows']))
            self.assertTrue(all(
                f['cache_hit'] is True
                for f in m['flows'] if 'cache_hit' in f))
            # hot-prefix affinity
            _, man = self.cells[('trace_driven', 'kv_hot_prefix', load)]
            m = json.loads(man.read_text())
            self.assertTrue(all(
                f['cache_hit'] is True
                for f in m['flows'] if 'cache_hit' in f))
            # mixed carries stores and decode phases
            _, man = self.cells[('trace_driven', 'kv_mixed', load)]
            m = json.loads(man.read_text())
            ops = {f['operation'] for f in m['flows']}
            self.assertIn('kv_store', ops)
            self.assertIn('decode_request', ops)
            self.assertEqual(m['trace_source']['granularity'],
                             'request-level trace-driven, network-level emulated')

    # -- gate 5: determinism -------------------------------------------------
    def test_deterministic_output(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            a_txt, a_man = td / 'a.txt', td / 'a.json'
            b_txt, b_man = td / 'b.txt', td / 'b.json'
            generate_kv_trace('kv_mixed', 11, DURATION, 0.7, TOPO,
                              a_txt, a_man)
            generate_kv_trace('kv_mixed', 11, DURATION, 0.7, TOPO,
                              b_txt, b_man)
            self.assertEqual(sha256(a_txt), sha256(b_txt))
            # Determinism also holds for the previously underloaded,
            # placement-diversified workloads.
            for wl in ('kv_hot_prefix', 'kv_miss_store'):
                a2, m2 = td / f'{wl}_a.txt', td / f'{wl}_a.json'
                b2, n2 = td / f'{wl}_b.txt', td / f'{wl}_b.json'
                generate_kv_trace(wl, 12, DURATION, 0.9, TOPO, a2, m2)
                generate_kv_trace(wl, 12, DURATION, 0.9, TOPO, b2, n2)
                self.assertEqual(sha256(a2), sha256(b2), wl)
            generate_incast(11, DURATION, 0.7, TOPO,
                            td / 'i.txt', td / 'i.json')
            generate_incast(11, DURATION, 0.7, TOPO,
                            td / 'i2.txt', td / 'i2.json')
            self.assertEqual(sha256(td / 'i.txt'), sha256(td / 'i2.txt'))

    # -- synthetic byte parity against the legacy generator ------------------
    def test_synthetic_parity(self):
        supplemental = PROJECT_ROOT / 'vendor' / 'traffic_gen' / 'supplemental_gen.py'
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            for workload, scenario in WORKLOAD_MAP.items():
                txt, man = self.cells[('synthetic', workload, 0.9)]
                ref_txt, ref_man = td / f'{scenario}.txt', td / f'{scenario}.json'
                subprocess.check_call([
                    sys.executable, str(supplemental),
                    '--family', 'kvcache', '--scenario', scenario,
                    '--seed', str(SEED), '--duration', str(DURATION),
                    '--target-load', '0.9',
                    '--output', str(ref_txt),
                    '--manifest', str(ref_man)],
                    cwd=str(PROJECT_ROOT))
                self.assertEqual(sha256(txt), sha256(ref_txt), workload)


class TestTraceDrivenAllLoads(unittest.TestCase):
    """P0 regression: the full 4 x 4 trace-driven matrix (four KV workloads
    x four offered loads) must hit the +/-5 % tor band. Before the
    target-band-first selector, hot-prefix underloaded by 43-52 % and
    miss-store by 9-15 % because the host envelope truncated selection."""

    ALL_LOADS = (0.3, 0.5, 0.7, 0.9)

    @classmethod
    def setUpClass(cls):
        cls._tmp = tempfile.TemporaryDirectory()
        cls.tmp = Path(cls._tmp.name)
        cls.manifests = {}
        for wl in KV_WORKLOADS:
            for load in cls.ALL_LOADS:
                txt = cls.tmp / f'{wl}_{load}.txt'
                man = cls.tmp / f'{wl}_{load}.json'
                cls.manifests[(wl, load)] = generate_kv_trace(
                    wl, SEED, DURATION, load, TOPO, txt, man)

    @classmethod
    def tearDownClass(cls):
        cls._tmp.cleanup()

    def test_sixteen_cells_within_band(self):
        for (wl, load), manifest in self.manifests.items():
            measured = manifest['offered_load_estimate'][
                'tor_uplink_average']
            self.assertLessEqual(
                abs(measured - load), load * 0.05 + 1e-9,
                (wl, load, measured))
            self.assertTrue(manifest['calibration']['within_tolerance'],
                            (wl, load))

    def test_recycling_is_declared_and_sufficient(self):
        for (wl, load), manifest in self.manifests.items():
            recycling = manifest['calibration']['recycling']
            self.assertGreaterEqual(recycling['passes'], 1, wl)
            self.assertIn(recycling['method'],
                          ('none_single_pass_sufficient',
                           'eligible_sequence_replay'))

    def test_legacy_cap_mode_still_available(self):
        """The host-envelope truncation mode remains available for
        sensitivity analyses and honestly declares its cap."""
        with tempfile.TemporaryDirectory() as td:
            txt, man = Path(td) / 'cap.txt', Path(td) / 'cap.json'
            manifest = generate_kv_trace(
                'kv_hot_prefix', SEED, DURATION, 0.9, TOPO, txt, man,
                host_envelope_mode='cap')
            calibration = manifest['calibration']
            self.assertEqual(calibration['host_envelope_mode'], 'cap')
            self.assertEqual(calibration['load_capped_by'], 'host_envelope')
            self.assertFalse(calibration['within_tolerance'])


class TestKVModel(unittest.TestCase):
    def test_physical_and_calibrated_sizing(self):
        profiles = json.loads(
            (PROJECT_ROOT / 'config' / 'model_profiles.json').read_text())
        physical = KVSizingModel(profiles, mode='physical')
        # DeepSeek-671B: 512*128*8192*2*2 = 2 GiB per block
        self.assertEqual(physical.block_bytes(1), 2 * 1024 ** 3)
        calibrated = KVSizingModel(
            profiles, mode='calibrated',
            calibrated_response_target=262144,
            reference_blocks_per_shard=2.0)
        self.assertEqual(calibrated.block_bytes(2), 262144)

    def test_shard_plan_covers_all_blocks(self):
        blocks = list(range(13))
        plan = plan_block_shards(blocks, [100, 101, 102, 103])
        covered = [b for _, bs in plan for b in bs]
        self.assertEqual(sorted(covered), blocks)
        self.assertEqual(len(plan), 4)

    def test_base_manifest_has_required_keys(self):
        manifest = base_manifest('x', 'y', 'z', 1, TOPO, DURATION, 0.5,
                                 {}, {})
        self.assertEqual(manifest['load_basis'], 'tor_uplink')


if __name__ == '__main__':
    unittest.main(verbosity=2)
