"""Tests for src/02_train.py. Run with: python -m unittest discover -s tests -v"""
import importlib.util
import os
import sys
import unittest

import numpy as np

SRC = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
sys.path.insert(0, SRC)
# the file name starts with a digit, so load it by path
_spec = importlib.util.spec_from_file_location("train", os.path.join(SRC, "02_train.py"))
T = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(T)


class TestFit(unittest.TestCase):
    def test_fit_full(self):
        rng = np.random.default_rng(0)
        n = 20000   # min_child_samples is 1000, so smaller tables cannot split
        X = np.c_[rng.integers(0, 24, n), rng.gamma(1, 1, n), rng.normal(10, 8, n)].astype(np.float32)
        y = rng.poisson(np.exp(0.5 + 0.04 * X[:, 0] - 0.2 * X[:, 1])).astype(float)
        w = np.ones(n, np.float32)
        feats = ["hour_local", "rain_mm", "temp_c"]
        bst = T.fit_full(X, y, w, feats, 20)
        self.assertEqual(bst.num_trees(), 20)
        self.assertEqual(bst.feature_name(), feats)
        self.assertTrue(np.all(bst.predict(X[:10]) > 0))
        # rain gets a decreasing monotone constraint
        self.assertEqual(T.params(feats)["monotone_constraints"], [0, -1, 0])


if __name__ == "__main__":
    unittest.main(verbosity=2)
