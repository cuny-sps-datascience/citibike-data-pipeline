"""Tests for src/model_config.py. Run with: python -m unittest discover -s tests -v"""
import os
import sys
import unittest

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"))
import model_config as P  # noqa: E402


def synth(n_st=3, start="2024-01-01", end="2026-11-03", seed=1):
    """Hourly table for n_st stations over the whole data range."""
    rng = np.random.default_rng(seed)
    hours = pd.date_range(start, end, freq="h", inclusive="left")
    df = pd.DataFrame({"station": np.repeat([f"S{i}" for i in range(n_st)], len(hours)),
                       "hour_utc": np.tile(hours.values, n_st)})
    lt = P.local_time(df.hour_utc.values)
    base = 1 + 4 * np.sin(np.pi * lt.hour / 24) ** 2
    scale = np.repeat(np.arange(1, n_st + 1), len(hours))
    df["starts"] = rng.poisson(base * scale)
    df["rain_mm"] = np.where(rng.random(len(df)) < 0.07, np.round(rng.gamma(1, 1.5, len(df)), 1), 0.0)
    df["rain_sum3"] = df.rain_mm
    df["is_snow"] = 0.0
    df["temp_c"] = 12 + 10 * np.sin(2 * np.pi * lt.day_of_year / 365)
    df["lag168"] = df.groupby("station").starts.shift(168)
    df["x1"] = lt.hour.values.astype(float)
    df["x2"] = rng.normal(size=len(df))
    return df


class TestClock(unittest.TestCase):
    def setUp(self):
        self.df = P.add_clock(synth(n_st=1))

    def test_dst_day_lengths(self):
        c = self.df.groupby("local_date").size()
        self.assertEqual(c[pd.Timestamp("2025-03-09")], 23)   # spring forward
        self.assertEqual(c[pd.Timestamp("2025-11-02")], 25)   # fall back
        self.assertEqual(c[pd.Timestamp("2025-07-01")], 24)

    def test_local_date_of_evening_peak(self):
        # 2025-07-01 23:00 UTC is 19:00 local on 07-01; 2025-07-02 03:00 UTC is 23:00 local on 07-01
        d = P.local_date(pd.to_datetime(["2025-07-01 23:00", "2025-07-02 03:00", "2025-07-02 04:00"]))
        self.assertTrue((d[:2] == np.datetime64("2025-07-01")).all())
        self.assertEqual(d[2], np.datetime64("2025-07-02"))

class TestClassesAndSubsample(unittest.TestCase):
    def test_rain_class_edges(self):
        # values are rounded to 0.01 mm first, so 0.094 is dry
        r = np.array([0, 0.094, 0.1, 2.4999950, 2.5, 7.594, 7.6000104, np.nan], dtype=np.float64)
        self.assertEqual(list(P.rain_class(r)), ["dry", "dry", "light", "moderate", "moderate", "moderate", "heavy",
                                                 "missing"])
        f32 = np.array([2.5, 7.6, 0.1], dtype=np.float32)   # float32 rounding must not change the class
        self.assertEqual(list(P.rain_class(f32)), ["moderate", "heavy", "light"])

    def test_subsample_deterministic_and_order_free(self):
        df = synth(n_st=2, end="2024-03-01")
        m1, w1 = P.subsample_rows(df)
        perm = np.random.default_rng(0).permutation(len(df))
        m2, _ = P.subsample_rows(df.iloc[perm])
        self.assertTrue((m1[perm] == m2).all())
        pri = P.weather_hours(df)
        self.assertTrue(m1[pri].all())
        frac = m1[~pri].mean()
        self.assertAlmostEqual(frac, 0.3, delta=0.02)
        self.assertTrue(np.allclose(np.unique(w1), [1.0, 1 / 0.3]))


if __name__ == "__main__":
    unittest.main(verbosity=2)
