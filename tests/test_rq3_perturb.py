#!/usr/bin/env python3
"""Unit tests for RQ3 Tier-1 perturbation invariants.

The standalone project generates the small synthetic/trace-driven reference
pair in a temporary directory, so the test does not depend on a pre-existing
campaign output tree or an external mount.
"""
import json
import statistics
import subprocess
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from rq3_perturb import (  # noqa: E402
    read_trace, perturb_size, perturb_timing, perturb_fanin,
    offered_load, CONTROL_MAX_BYTES)
from lib import topology  # noqa: E402
from generators.gen_kv import (  # noqa: E402
    generate_kv_synthetic, generate_kv_trace)

WINDOW = 0.002
SEED = 10
LOAD = 0.5
TOPO = topology()


class PerturbationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._tmp = tempfile.TemporaryDirectory()
        d = Path(cls._tmp.name)
        cls.syn_txt = d / 'kv_hit_fetch_syn.txt'
        cls.syn_man = d / 'kv_hit_fetch_syn.manifest.json'
        cls.td_txt = d / 'kv_hit_fetch_td.txt'
        cls.td_man = d / 'kv_hit_fetch_td.manifest.json'
        generate_kv_synthetic(
            'kv_hit_fetch', SEED, WINDOW, LOAD, TOPO,
            cls.syn_txt, cls.syn_man)
        generate_kv_trace(
            'kv_hit_fetch', SEED, WINDOW, LOAD, TOPO,
            cls.td_txt, cls.td_man)
        cls.target = read_trace(cls.syn_txt)
        cls.ref = read_trace(cls.td_txt)

    @classmethod
    def tearDownClass(cls):
        cls._tmp.cleanup()

    def test_f1_changes_size_variance_to_empirical(self):
        out, _meta = perturb_size(self.target, self.ref, SEED)

        def cv(rows):
            large = [r['size'] for r in rows if r['size'] > CONTROL_MAX_BYTES]
            return statistics.pstdev(large) / statistics.mean(large)

        self.assertAlmostEqual(cv(self.target), 0.0, places=6)
        self.assertGreater(cv(out), 0.2)

    def test_f1_preserves_total_bytes_and_placement(self):
        out, _ = perturb_size(self.target, self.ref, SEED)
        self.assertEqual(offered_load(out, WINDOW),
                         offered_load(self.target, WINDOW))
        for a, b in zip(self.target, out):
            self.assertEqual((a['src'], a['dst'], a['pg']),
                             (b['src'], b['dst'], b['pg']))
        for i, r in enumerate(self.target):
            if r['size'] <= CONTROL_MAX_BYTES:
                self.assertEqual(r['size'], out[i]['size'])

    def test_f5_preserves_non_time_multiset_and_load(self):
        out, _ = perturb_timing(self.target, self.ref, SEED)

        def keys(rows):
            return Counter((r['src'], r['dst'], r['pg'], r['size'])
                           for r in rows)

        self.assertEqual(keys(out), keys(self.target))
        self.assertEqual(offered_load(out, WINDOW),
                         offered_load(self.target, WINDOW))
        times = [r['time'] for r in out]
        self.assertGreaterEqual(min(times), 2.0 - 1e-12)
        self.assertLessEqual(max(times), 2.0 + WINDOW + 1e-9)

    def test_f5_reduces_round_gap_to_empirical(self):
        out, _ = perturb_timing(self.target, self.ref, SEED)

        def p90_gap(rows):
            ts = sorted(r['time'] for r in rows)
            gaps = [b - a for a, b in zip(ts, ts[1:]) if b > a]
            return sorted(gaps)[int(0.9 * len(gaps))]

        self.assertLess(p90_gap(out), 0.5 * p90_gap(self.target))

    def test_determinism(self):
        a, _ = perturb_size(self.target, self.ref, 42)
        b, _ = perturb_size(self.target, self.ref, 42)
        self.assertEqual([r['size'] for r in a], [r['size'] for r in b])
        c, _ = perturb_timing(self.target, self.ref, 42)
        d, _ = perturb_timing(self.target, self.ref, 42)
        self.assertEqual([r['time'] for r in c], [r['time'] for r in d])

    def test_cli_roundtrip_load_invariant(self):
        with tempfile.TemporaryDirectory() as d:
            out = Path(d) / 'hybrid.txt'
            man = Path(d) / 'hybrid.json'
            subprocess.check_call([
                sys.executable, str(PROJECT_ROOT / 'rq3_perturb.py'),
                '--target', str(self.syn_txt),
                '--reference', str(self.td_txt),
                '--feature', 'F1F5', '--seed', str(SEED),
                '--output', str(out), '--manifest', str(man)])
            rows = read_trace(out)
            self.assertTrue(man.exists())
            base = offered_load(self.target, WINDOW)
            self.assertLess(abs(offered_load(rows, WINDOW) - base) / base,
                            0.01)


class FaninPerturbationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._tmp = tempfile.TemporaryDirectory()
        d = Path(cls._tmp.name)
        cls.syn_txt = d / 'kv_hit_fetch_syn.txt'
        cls.syn_man = d / 'kv_hit_fetch_syn.manifest.json'
        cls.td_txt = d / 'kv_hit_fetch_td.txt'
        cls.td_man = d / 'kv_hit_fetch_td.manifest.json'
        generate_kv_synthetic(
            'kv_hit_fetch', SEED, WINDOW, LOAD, TOPO,
            cls.syn_txt, cls.syn_man)
        generate_kv_trace(
            'kv_hit_fetch', SEED, WINDOW, LOAD, TOPO,
            cls.td_txt, cls.td_man)
        cls.target_manifest = json.loads(cls.syn_man.read_text())
        cls.reference_manifest = json.loads(cls.td_man.read_text())

    @classmethod
    def tearDownClass(cls):
        cls._tmp.cleanup()

    def test_f2_disperses_constant_fanin(self):
        five, meta = perturb_fanin(
            self.target_manifest, self.reference_manifest, SEED)
        self.assertLess(meta['mean_effective_fanin'],
                        max(meta['empirical_hist'].keys()))
        self.assertGreater(meta['requests_remapped'], 0)
        self.assertTrue(five)

    def test_f2_preserves_bytes_times_and_host_validity(self):
        five, _ = perturb_fanin(
            self.target_manifest, self.reference_manifest, SEED)
        self.assertEqual(sum(r['size'] for r in five),
                         sum(f['size'] for f in self.target_manifest['flows']))
        self.assertEqual(sorted(r['time'] for r in five),
                         sorted(f['start_time_s']
                                for f in self.target_manifest['flows']))
        valid = ({f['dst'] for f in self.target_manifest['flows']}
                 | {f['src'] for f in self.target_manifest['flows']})
        self.assertTrue(all(r['dst'] in valid for r in five))
        self.assertEqual(len(five), len(self.target_manifest['flows']))

    def test_f2_determinism(self):
        a, _ = perturb_fanin(
            self.target_manifest, self.reference_manifest, 7)
        b, _ = perturb_fanin(
            self.target_manifest, self.reference_manifest, 7)
        self.assertEqual([(r['src'], r['dst'], r['size']) for r in a],
                         [(r['src'], r['dst'], r['size']) for r in b])


if __name__ == '__main__':
    unittest.main(verbosity=2)
