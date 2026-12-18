"""Tests for prom_window.py's histogram helper (stdlib unittest).
Run: python3 -m unittest -v scripts/test_prom_window.py"""
from __future__ import annotations

import math
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import prom_window as pw  # noqa: E402


class MaxBucketBoundTests(unittest.TestCase):
    def test_smallest_bucket_holding_every_observation(self):
        # 10 fsyncs: 8 under 5ms, one in (0.25, 0.5], one in (1, 2.5]
        b = {"0.005": 8, "0.25": 8, "0.5": 9, "1.0": 9, "2.5": 10, "5.0": 10, "+Inf": 10}
        self.assertEqual(pw.max_bucket_bound(b), 2.5)

    def test_tolerates_extrapolated_fractions(self):
        b = {"0.005": 99.98, "0.01": 100.02, "+Inf": 100.02}
        self.assertEqual(pw.max_bucket_bound(b), 0.005)

    def test_above_highest_finite_bucket(self):
        self.assertTrue(math.isinf(pw.max_bucket_bound({"30.0": 3, "+Inf": 4})))

    def test_no_observations(self):
        self.assertIsNone(pw.max_bucket_bound({}))
        self.assertIsNone(pw.max_bucket_bound({"0.005": 0, "+Inf": 0}))


if __name__ == "__main__":
    unittest.main()
