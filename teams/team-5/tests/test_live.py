"""Tests for the live demand path: filling missing hours, the combined series, the lag columns of the live rows,
the merged training file, snapshot compaction and the live-row lookup. Run with:
python -m unittest discover -s tests -v"""
import importlib.util
import json
import os
import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
import config  # noqa: E402
import demand  # noqa: E402
import features as fv  # noqa: E402
import tables  # noqa: E402


def load_script(name):
    """The pipeline scripts start with a digit, so load them by path."""
    spec = importlib.util.spec_from_file_location("s_" + name.split("_")[0], ROOT / "data_pipeline" / name)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class InRoot(unittest.TestCase):
    """Points config.DATA_ROOT at a fresh temporary folder for each test."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.old = (config.DATA_ROOT, config.TRIPS_FILE)
        config.DATA_ROOT = self.tmp.name
        config.TRIPS_FILE = "trips/trips_hourly.parquet"

    def tearDown(self):
        config.DATA_ROOT, config.TRIPS_FILE = self.old
        self.tmp.cleanup()


class TestFill(unittest.TestCase):
    def test_week_order_and_range(self):
        x = np.full((1, 800), np.nan, np.float32)
        x[0, 600 - 168] = 5      # one week before column 600
        x[0, 601 - 336] = 7      # two weeks before 601, and nothing a week before
        x[0, 602 - 504] = 9      # three weeks before 602
        x[0, 603 - 168], x[0, 603 - 336] = 1, 2    # both exist: the nearer week wins
        out = demand.fill_weeks_back(x, 600, 700)
        self.assertEqual(out[0, 600], 5)
        self.assertEqual(out[0, 601], 7)
        self.assertEqual(out[0, 602], 9)
        self.assertEqual(out[0, 603], 1)
        self.assertTrue(np.isnan(out[0, 604]))             # nothing to copy from
        self.assertTrue(np.isnan(out[0, 750]))             # after last_col
        self.assertTrue(np.isnan(demand.fill_weeks_back(x, 601, 700)[0, 600]))   # before first_col
        self.assertTrue(np.isnan(x[0, 600]))               # the input is not changed

    def test_existing_values_stay(self):
        x = np.arange(400, dtype=np.float32)[None, :].copy()
        self.assertTrue((demand.fill_weeks_back(x, 200, 399) == x).all())


class TestCombinedSeries(InRoot):
    def setUp(self):
        super().setUp()
        self.hours = pd.date_range("2024-01-01", periods=900, freq="h")
        rows = [(s, h, np.int32(i % 5)) for s in ("a", "b") for i, h in enumerate(self.hours[:800])]
        t = pd.DataFrame(rows, columns=["station", "hour_utc", "starts"])
        t["station"] = t["station"].astype("string")
        p = Path(config.DATA_ROOT, "trips", "trips_hourly.parquet")
        p.parent.mkdir(parents=True)
        pq.write_table(pa.Table.from_pandas(t, preserve_index=False), p)
        self.trips = str(p)
        er = [("a", self.hours[i], 10.0) for i in range(720, 768)]
        er += [("b", self.hours[i], 20.0) for i in range(720, 768) if i != 740]     # b misses hour 740
        self.est = pd.DataFrame(er, columns=["station", "hour_utc", "est_starts"])

    def test_trips_then_estimates(self):
        est_from = self.hours[720]
        starts, is_est, sys_h = demand.combined_series(["a", "b"], self.hours, self.trips, self.est, est_from)
        self.assertEqual(starts[0, 100], 100 % 5)                       # trips before est_from
        self.assertEqual(starts[0, 730], 10)                            # estimate, not the trip count there
        self.assertEqual(starts[1, 730], 20)
        self.assertEqual(starts[1, 740], 572 % 5)                       # missing: one week earlier
        self.assertTrue(np.isnan(starts[0, 800]))                       # after the last estimate, not filled
        self.assertEqual(int(is_est[0, 100]), 0)
        self.assertEqual(int(is_est[0, 730]), 1)
        self.assertEqual(sys_h[100], 2 * (100 % 5))                     # trips total before est_from
        self.assertEqual(sys_h[730], 30)
        self.assertEqual(sys_h[740], 10)                                # only a had an estimate that hour
        self.assertTrue(np.isnan(sys_h[800]))

    def test_fill_until(self):
        starts, _, _ = demand.combined_series(["a"], self.hours, self.trips, self.est, self.hours[720],
                                              fill_until=self.hours[770])
        self.assertEqual(starts[0, 770], (770 - 168) % 5)               # hours after the estimates, up to fill_until
        self.assertTrue(np.isnan(starts[0, 771]))


class TestLagColumns(unittest.TestCase):
    """The day-ahead lag columns of 07_build_issue_tables.py against a plain recomputation from the series."""

    @classmethod
    def setUpClass(cls):
        cls.M7 = load_script("07_build_issue_tables.py")
        n = cls.M7.N2
        cls.names = ["s0", "s1"]
        h = np.arange(n)
        cls.starts = np.stack([((h * 7 + s * 3) % 11).astype(np.float32) for s in range(2)])
        cls.starts[0, 5000:5010] = np.nan                    # a few missing hours
        cls.ohour = np.zeros(n, bool)
        stt = pd.DataFrame({"cell": [0, 1]})
        cls.zero = np.zeros((2, n), np.float32)

    def ctx(self, starts):
        return self.M7.make_context(self.names, pd.DataFrame({"cell": [0, 1]}), ["c0", "c1"], starts, self.ohour,
                                    self.zero, self.zero)

    @staticmethod
    def source(t_utc, k):
        """UTC hour of the same New York hour k days before t_utc."""
        ny, utc = ZoneInfo("America/New_York"), ZoneInfo("UTC")
        loc = t_utc.replace(tzinfo=utc).astimezone(ny)
        wall = loc.replace(tzinfo=None) - pd.Timedelta(days=k).to_pytimedelta()
        return wall.replace(tzinfo=ny, fold=0).astimezone(utc).replace(tzinfo=None)

    def run_issue(self, issue, starts):
        M7 = self.M7
        T = int(fv.hour_index([issue])[0])
        th = np.arange(T + 4, T + 29)
        si = np.repeat([0, 1], len(th))
        thr = np.tile(th, 2)
        D = {}
        M7.issue_lags(D, si, thr, np.full(len(thr), T), self.ctx(starts))
        return T, si, thr, D

    def check(self, issue):
        issue = pd.Timestamp(issue)
        T, si, thr, D = self.run_issue(issue, self.starts)
        hours = fv.HOURS
        for i in range(0, len(si), 7):
            t = hours[thr[i]].to_pydatetime()
            src = {k: int(fv.hour_index([np.datetime64(self.source(t, k), "h")])[0]) for k in range(1, 9)}
            use1 = src[1] <= T - 1
            k0 = 1 if use1 else 2
            row = self.starts[si[i]]
            self.assertEqual(int(D["lag24_src_days"][i]), k0)
            self.assertAlmostEqual(float(D["lag24"][i]), float(row[src[k0]]), places=4)
            last7 = [row[src[k]] for k in range(k0, k0 + 7)]
            fin = [v for v in last7 if np.isfinite(v)]
            want = np.mean(fin) if len(fin) >= 4 else np.nan
            np.testing.assert_allclose(D["mean_last7d_same_hour"][i], want, rtol=1e-5, equal_nan=True)
            upto = row[:T]
            self.assertAlmostEqual(float(D["station_mean_to_t24"][i]), float(np.nanmean(upto)), places=3)

    def test_summer(self):
        self.check("2025-06-10 00:00")

    def test_fall_back_day(self):
        self.check("2025-11-02 00:00")

    def test_hours_from_the_issue_on_are_not_used(self):
        issue = pd.Timestamp("2025-06-10 00:00")
        T = int(fv.hour_index([issue])[0])
        spoiled = self.starts.copy()
        spoiled[:, T:] = 1e6
        _, _, _, clean = self.run_issue(issue, self.starts)
        _, _, _, dirty = self.run_issue(issue, spoiled)
        for k in ("lag24", "lag24_ex", "mean_last7d_same_hour", "mean_last7d_same_hour_trim",
                  "station_mean_to_t24", "zero_run_t24"):
            np.testing.assert_allclose(clean[k], dirty[k], equal_nan=True, err_msg=k)

    def test_zero_run(self):
        issue = pd.Timestamp("2025-06-10 00:00")
        T = int(fv.hour_index([issue])[0])
        s = self.starts.copy()
        s[1, T - 6] = 3
        s[1, T - 5:T] = 0
        _, si, _, D = self.run_issue(issue, s)
        self.assertTrue((D["zero_run_t24"][si == 1] == 5).all())


class TestMergedFile(InRoot):
    def make_trips(self):
        hours = pd.date_range("2024-01-02", periods=48, freq="h")
        df = pd.DataFrame([(s, h) for s in ("a", "b") for h in hours], columns=["station", "hour_utc"])
        df["starts"] = np.arange(len(df), dtype="int32") % 4
        for c in ("ends", "starts_member", "starts_casual", "starts_classic", "starts_electric"):
            df[c] = np.int32(1)
        df["hour_local"] = df["hour_utc"] - pd.Timedelta(hours=5)
        t = pa.Table.from_pandas(df, preserve_index=False).cast(pa.schema([
            ("station", pa.large_string()), ("hour_utc", pa.timestamp("us")), ("starts", pa.int32()),
            ("ends", pa.int32()), ("starts_member", pa.int32()), ("starts_casual", pa.int32()),
            ("starts_classic", pa.int32()), ("starts_electric", pa.int32()), ("hour_local", pa.timestamp("us"))]))
        p = Path(config.DATA_ROOT, "trips", "trips_hourly.parquet")
        p.parent.mkdir(parents=True)
        pq.write_table(t, p)

    def make_estimates(self):
        est = pd.DataFrame([("a", h, 0.3, 12) for h in pd.date_range("2024-01-04", periods=24, freq="h")],
                           columns=["station", "hour_utc", "est_starts", "n_intervals"])
        d = Path(config.DATA_ROOT, "demand", "estimated_starts_hourly")
        d.mkdir(parents=True)
        est.to_parquet(d / "date=2024-01-04.parquet", index=False)

    def test_merge_and_read_back(self):
        self.make_trips()
        self.make_estimates()
        M12 = load_script("12_merge_estimates.py")
        M12.main()
        t = pq.read_table(Path(config.DATA_ROOT, "trips", "trips_with_estimates.parquet")).to_pandas()
        self.assertEqual(len(t), 96 + 24)
        self.assertEqual(int(t["starts_is_est"].sum()), 24)
        est = t[t["starts_is_est"] == 1]
        self.assertTrue(np.allclose(est["starts"], 0.3))
        self.assertTrue(est["ends"].isna().all())                       # ends are not estimated
        self.assertEqual(t["starts"].dtype, np.float32)
        b = json.loads(Path(config.DATA_ROOT, "trips", "series_bounds.json").read_text())
        self.assertEqual(b["trips_end"], "2024-01-03 23:00")
        self.assertEqual(b["series_end"], "2024-01-04 23:00")
        self.assertEqual(b["rebuild_from"], "2024-01")
        config.TRIPS_FILE = "trips/trips_with_estimates.parquet"
        starts, ends, flag = fv.load_trips(["a", "b"], with_flag=True)
        self.assertEqual(int(flag.sum()), 24)
        i = int(fv.hour_index([np.datetime64("2024-01-04T05")])[0])
        self.assertAlmostEqual(float(starts[0, i]), 0.3, places=5)
        self.assertTrue(np.isnan(ends[0, i]))
        self.assertTrue(np.isnan(starts[1, i]))                         # b has no estimate

    def test_unfinished_rebuild_stays_marked(self):
        self.make_trips()
        self.make_estimates()
        M12 = load_script("12_merge_estimates.py")
        saved = config.BOUNDS
        config.BOUNDS = {"trips_end": "2024-01-03 23:00", "rebuild_from": "2023-11"}
        try:
            M12.main()
        finally:
            config.BOUNDS = saved
        b = json.loads(Path(config.DATA_ROOT, "trips", "series_bounds.json").read_text())
        self.assertEqual(b["rebuild_from"], "2023-11")                  # the due rebuild has not been done yet

    def test_rebuild_marker_moves_on_after_a_rebuild(self):
        (Path(config.DATA_ROOT) / "trips").mkdir(parents=True)
        B7 = load_script("07_build_issue_tables.py")
        saved = config.BOUNDS
        config.BOUNDS = {"trips_end": "2026-11-30 23:00", "rebuild_from": "2026-10", "series_end": "2026-12-06 00:00"}
        try:
            B7.mark_rebuilt()
        finally:
            config.BOUNDS = saved
        b = json.loads(Path(config.DATA_ROOT, "trips", "series_bounds.json").read_text())
        self.assertEqual(b["rebuild_from"], "2026-11")                  # the month after the last trip count
        self.assertEqual(b["series_end"], "2026-12-06 00:00")           # the other bounds are kept

    def test_plain_trips_file_has_no_flag(self):
        self.make_trips()
        starts, ends, flag = fv.load_trips(["a", "b"], with_flag=True)
        self.assertEqual(int(flag.sum()), 0)
        self.assertEqual(len(fv.load_trips(["a", "b"])), 2)


class TestCompaction(InRoot):
    def write_snapshots(self, day):
        base = Path(config.DATA_ROOT, "status", "live", f"date={day}")
        base.mkdir(parents=True)
        for k, hhmmss in enumerate(("100000", "100500", "101000")):
            t = pd.Timestamp(f"{day} {hhmmss[:2]}:{hhmmss[2:4]}:{hhmmss[4:]}")
            df = pd.DataFrame({"station_id": ["x", "y"], "fetched_at": t, "num_bikes_available": [k, k + 1],
                               "num_ebikes_available": 0, "is_installed": True, "is_renting": True,
                               "last_reported": 1})
            df.to_parquet(base / f"{hhmmss}.parquet", index=False)
        return base

    def test_compact_then_read(self):
        M9 = load_script("09_status_to_hourly.py")
        base = self.write_snapshots("2026-12-01")
        self.assertEqual(M9.compact_day("2026-12-01"), 3)
        self.assertEqual([p.name for p in base.iterdir()], ["compacted.parquet"])
        self.assertEqual(len(pq.read_table(base / "compacted.parquet")), 6)
        got = M9.read_live(datetime(2026, 12, 1, 10, 2), datetime(2026, 12, 1, 10, 7))
        self.assertEqual(sorted(got["fetched_at"].unique()), [pd.Timestamp("2026-12-01 10:05:00")])
        self.assertEqual(M9.compact_day("2026-12-01"), 0)               # nothing left to do

    def test_recent_days_are_left_alone(self):
        M9 = load_script("09_status_to_hourly.py")
        base = self.write_snapshots("2026-12-08")
        M9.run_compact(datetime(2026, 12, 7).date())
        self.assertEqual(len(list(base.iterdir())), 3)


class TestLiveRows(InRoot):
    def write_live(self, product, issue):
        df = pd.DataFrame({"station": ["x"], "hour_utc": [pd.Timestamp(issue) + pd.Timedelta(hours=5)],
                           "local_date": [pd.Timestamp(issue).normalize()], "issue_time_utc": [pd.Timestamp(issue)],
                           "lead_h": np.int8(5), "lag24": np.float32(2.5)})
        p = Path(tables.live_path(product, issue))
        p.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(p, index=False)

    def test_live_file_is_read_first(self):
        self.write_live("dayahead", "2026-12-09 00:00")
        d = tables.load_frame("dayahead", ["lag24"], issue_time=pd.Timestamp("2026-12-09 00:00"))
        self.assertEqual(list(d.columns[:5]), tables.KEYS)
        self.assertEqual(float(d["lag24"].iloc[0]), 2.5)

    def test_latest_issue_from_live_files(self):
        self.write_live("nowcast", "2026-12-09 12:00")
        self.write_live("nowcast", "2026-12-09 14:00")
        self.assertEqual(tables.latest_issue("nowcast"), pd.Timestamp("2026-12-09 14:00"))

    def test_require_names_missing_files(self):
        with self.assertRaises(SystemExit) as e:
            config.require("reference/station_info.parquet", step="a test")
        self.assertIn("reference/station_info.parquet", str(e.exception))
        self.assertIn("copy the existing files", str(e.exception))


class TestGuards(unittest.TestCase):
    def test_old_issue_stops_the_build(self):
        M11 = load_script("11_build_live_rows.py")
        now = pd.Timestamp("2026-12-10 02:30")
        M11.check_fresh(pd.Timestamp("2026-12-10 00:00"), now, "dayahead")      # today's cycle, 2.5 hours old
        with self.assertRaises(SystemExit):
            M11.check_fresh(pd.Timestamp("2026-12-09 00:00"), now, "dayahead")  # yesterday's, 26.5 hours old
        M11.check_fresh(pd.Timestamp("2026-12-09 00:00"), now, "dayahead", 0)   # check switched off
        M11.check_fresh(pd.Timestamp("2026-12-09 23:00"), now, "nowcast")       # 3.5 hours old
        with self.assertRaises(SystemExit):
            M11.check_fresh(pd.Timestamp("2026-12-09 18:00"), now, "nowcast")   # 8.5 hours old

    def test_cycle_not_published_yet_is_left_out_of_the_weather_tables(self):
        M6 = load_script("06_fetch_hrrr.py")
        empty = np.full((6, 4, 6), np.nan, np.float32)
        real = empty.copy()
        real[:, :, :2] = 1.0
        self.assertTrue(M6.unpublished(empty))
        self.assertFalse(M6.unpublished(real))

    def test_estimate_rows_take_the_schema_of_the_trips_file(self):
        M12 = load_script("12_merge_estimates.py")
        schema = pa.schema([("station", pa.string()), ("hour_utc", pa.timestamp("ns")), ("starts", pa.float32()),
                            ("ends", pa.float32()), ("starts_member", pa.int32()), ("starts_casual", pa.int32()),
                            ("starts_classic", pa.int32()), ("starts_electric", pa.int32()),
                            ("hour_local", pa.timestamp("ns")), ("starts_is_est", pa.int8())])
        est = pd.DataFrame({"station": ["a"], "hour_utc": pd.to_datetime(["2026-12-01 10:00"]).astype("datetime64[ns]"),
                            "est_starts": np.array([2.5], np.float32)})
        self.assertEqual(M12.estimate_table(est, schema).schema, schema)


if __name__ == "__main__":
    unittest.main(verbosity=2)
