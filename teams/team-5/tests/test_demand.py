"""Tests for src/demand.py. Run with: python -m unittest discover -s tests -v"""
import os
import sys
import unittest

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"))
import demand  # noqa: E402


def snaps(rows, station="a"):
    """rows: list of (time string, bikes, active)."""
    return demand.prepare(pd.DataFrame({
        "station_id": station,
        "fetched_at": pd.to_datetime([r[0] for r in rows]),
        "num_bikes_available": [r[1] for r in rows],
        "is_installed": [r[2] for r in rows],
        "is_renting": [r[2] for r in rows]}))


def taken(rows, prev=None):
    h, last = demand.hourly_taken(snaps(rows), prev)
    return h, last


class TestCounting(unittest.TestCase):
    def test_drop_counted(self):
        h, _ = taken([("2026-10-01 10:00", 10, True), ("2026-10-01 10:05", 8, True)])
        self.assertEqual(h["bikes_taken"].sum(), 2)

    def test_rise_ignored(self):
        h, _ = taken([("2026-10-01 10:00", 5, True), ("2026-10-01 10:05", 9, True)])
        self.assertEqual(h["bikes_taken"].sum(), 0)

    def test_long_gap_ignored(self):
        h, _ = taken([("2026-10-01 10:00", 10, True), ("2026-10-01 10:20", 5, True)])
        self.assertEqual(h["bikes_taken"].sum(), 0)

    def test_inactive_ignored(self):
        h, _ = taken([("2026-10-01 10:00", 10, True), ("2026-10-01 10:05", 5, False)])
        self.assertEqual(h["bikes_taken"].sum(), 0)

    def test_cap_at_six(self):
        h, _ = taken([("2026-10-01 10:00", 20, True), ("2026-10-01 10:05", 5, True)])
        self.assertEqual(h["bikes_taken"].sum(), 6)

    def test_carry_over_with_prev(self):
        _, last = taken([("2026-10-01 09:55", 10, True)])
        h, _ = taken([("2026-10-01 10:00", 7, True)], prev=last)
        self.assertEqual(h["bikes_taken"].sum(), 3)
        self.assertEqual(h["hour_utc"].iloc[0], pd.Timestamp("2026-10-01 10:00"))

    def test_hour_grouping(self):
        h, _ = taken([("2026-10-01 10:50", 10, True), ("2026-10-01 10:55", 9, True),
                      ("2026-10-01 11:00", 7, True), ("2026-10-01 11:05", 6, True)])
        got = h.set_index("hour_utc")["bikes_taken"]
        self.assertEqual(got[pd.Timestamp("2026-10-01 10:00")], 1)
        self.assertEqual(got[pd.Timestamp("2026-10-01 11:00")], 3)


class TestCalibration(unittest.TestCase):
    def test_round_trip(self):
        rng = np.random.default_rng(0)
        n = 4000
        d = pd.DataFrame({"station": rng.integers(0, 20, n).astype(str),
                          "hour_utc": pd.Timestamp("2026-10-01") + pd.to_timedelta(rng.integers(0, 24 * 10, n), "h"),
                          "starts": rng.integers(1, 10, n).astype(float)})
        d["proxy"] = 0.5 * d["starts"]
        d["hod"] = demand.local_hour(d["hour_utc"])
        dec = demand.size_deciles(d.groupby("station")["starts"].mean())
        d["decile"] = d["station"].map(dec)
        g, f = demand.fit_factors(d)
        self.assertAlmostEqual(g, 2.0)
        self.assertTrue(np.allclose(f.values, 2.0))
        calib = {"decile": {s: int(v) for s, v in dec.items()},
                 "factor": {f"{i}_{h}": float(v) for (i, h), v in f.items()}, "global": g}
        est = demand.apply_factors(d.rename(columns={"proxy": "bikes_taken"}), calib)
        self.assertTrue(np.allclose(est, d["starts"]))


class TestThinHours(unittest.TestCase):
    def test_poller_outage_hour_is_missing_but_a_closed_station_keeps_its_zero(self):
        h1, h2 = pd.Timestamp("2026-10-01 10:00"), pd.Timestamp("2026-10-01 11:00")
        px = pd.DataFrame({"station": ["a", "b", "c"] * 2, "hour_utc": [h1] * 3 + [h2] * 3,
                           "bikes_taken": [2.0, 1.0, 0.0, 1.0, 1.0, 0.0],
                           "n_intervals": [12, 12, 0, 3, 4, 2]})
        got = demand.drop_thin_hours(px)
        self.assertEqual(list(got.iloc[:3]), [2.0, 1.0, 0.0])   # normal hour, station c was out of service
        self.assertTrue(got.iloc[3:].isna().all())               # the poller missed most polls in the second hour
        calib = {"decile": {"a": 0, "b": 0, "c": 0}, "factor": {}, "global": 2.0}
        est = demand.apply_factors(px, calib)
        self.assertEqual(list(est.iloc[:3]), [4.0, 2.0, 0.0])
        self.assertTrue(est.iloc[3:].isna().all())


if __name__ == "__main__":
    unittest.main()
