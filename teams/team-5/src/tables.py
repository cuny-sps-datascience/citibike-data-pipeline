"""Read the issue-time and nowcast tables for training and prediction. Works on a local folder, a /Volumes path
or an S3 URI."""
from __future__ import annotations

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq

import config
import model_spec as ms
import model_config as P

KEYS = ["station", "hour_utc", "local_date", "issue_time_utc", "lead_h"]
FS_REL = ("features", "features_sample.parquet")
# Rows for issues after the end of the tables are written by data_pipeline/11_build_live_rows.py, one file per
# issue, with every column a model needs (for the nowcast that includes the columns joined from features_sample).
LIVE_REL = ("forecast", "live")


def live_path(product: str, issue_time) -> str:
    return config.path(*LIVE_REL, product, f"issue={pd.Timestamp(issue_time):%Y%m%d%H}.parquet")


def read_live(product: str, issue_time):
    """The live rows of one issue as a DataFrame, or None if there is no such file."""
    p = live_path(product, issue_time)
    if not config.exists(p):
        return None
    fs, inner = config.filesystem(p)
    return _to_pandas(pq.read_table(inner, filesystem=fs))


def live_issues(product: str) -> list:
    out = []
    for f in config.list_files(config.path(*LIVE_REL, product)):
        stem = f.rsplit("/", 1)[-1][:-len(".parquet")]
        if stem.startswith("issue="):
            out.append(pd.to_datetime(stem[len("issue="):], format="%Y%m%d%H"))
    return out


def dataset(*rel) -> ds.Dataset:
    fs, inner = config.filesystem(config.path(*rel))
    return ds.dataset(inner, filesystem=fs, format="parquet")


def _date_filter(start=None, end=None):
    f = None
    if start is not None:
        f = pc.field("local_date") >= pa.scalar(pd.Timestamp(start).date(), pa.date32())
    if end is not None:
        g = pc.field("local_date") <= pa.scalar(pd.Timestamp(end).date(), pa.date32())
        f = g if f is None else f & g
    return f


def _and(a, b):
    return b if a is None else (a if b is None else a & b)


def _to_pandas(t: pa.Table) -> pd.DataFrame:
    d = t.to_pandas()
    if "station" in d:
        d["station"] = d["station"].astype(str)
    if "local_date" in d:
        d["local_date"] = pd.to_datetime(d["local_date"])
    return d


def _fs_columns(names, start, end, extra_filter=None) -> pd.DataFrame:
    """Read columns from features_sample for the nowcast product."""
    want = ["station", "hour_utc"] + list(dict.fromkeys(names))
    t = dataset(*FS_REL).to_table(columns=want, filter=_and(_date_filter(start, end), extra_filter))
    d = _to_pandas(t)
    return d


def lead_pick_mask(df: pd.DataFrame) -> np.ndarray:
    """Mask that keeps one lead per (station, hour_utc), picked by a fixed hash."""
    key = pd.DataFrame({"s": df["station"].astype(str).values, "h": pd.DatetimeIndex(df["hour_utc"].values).asi8})
    u = (pd.util.hash_pandas_object(key, index=False, hash_key=ms.LEAD_KEY).values >> np.uint64(11)) \
        .astype(np.float64) / float(2 ** 53)
    return df["lead_h"].values.astype(int) == (1 + np.floor(u * 6)).astype(int)


def _months(start, end):
    a = pd.Timestamp(start if start is not None else config.SERIES_START).to_period("M")
    b = pd.Timestamp(end).to_period("M")
    return pd.period_range(a, b, freq="M")


def _nowcast_frame(cols_nc, cols_fs, start, end, extra_filter=None, lead_pick=False) -> pd.DataFrame:
    nc = _to_pandas(dataset(*ms.PRODUCTS["nowcast"]["table"]).to_table(
        columns=cols_nc, filter=_and(_date_filter(start, end), extra_filter)))
    if lead_pick and len(nc):
        nc = nc.loc[lead_pick_mask(nc)].reset_index(drop=True)
    if cols_fs and len(nc):
        fsd = _fs_columns(cols_fs, nc["local_date"].min(), nc["local_date"].max())
        obs = ms.WEATHER + ["wx_missing_qpe", "wx_missing_temp"]
        fsd = fsd.rename(columns={c: "obs_" + c for c in obs if c in fsd})
        nc = nc.merge(fsd, on=["station", "hour_utc"], how="left", validate="many_to_one")
    return nc


def _split_columns(product, feats, extra):
    """Split wanted columns into (product table columns, features_sample columns)."""
    if product == "dayahead":
        have = set(dataset(*ms.PRODUCTS["dayahead"]["table"]).schema.names)
        cols = [c for c in dict.fromkeys(KEYS + ["starts"] + list(feats) + list(extra)) if c in have]
        return cols, []
    have = set(dataset(*ms.PRODUCTS["nowcast"]["table"]).schema.names)
    want = list(dict.fromkeys(KEYS + ["starts"] + list(feats) + list(extra)))
    nc = [c for c in want if c in have]
    fs = [c for c in want if c not in have]
    # features_sample has observed weather under the plain name; it is renamed to obs_* after the read
    fs = [c[4:] if c.startswith("obs_") else c for c in fs]
    return nc, fs


def load_training(product: str, feats, end, start=None, subsample: bool = True):
    """Training rows for local dates start to end (inclusive), without outage days, dry hours subsampled on
    observed weather. Returns (X float32, y, weights, local dates, row count before subsampling)."""
    sub_cols = ["obs_rain_mm", "obs_rain_sum3", "obs_temp_c"]
    nc_cols, fs_cols = _split_columns(product, feats, sub_cols + ["outage_day"])
    parts_x, parts_y, parts_w, parts_d = [], [], [], []
    n_before = 0

    def take(d: pd.DataFrame):
        nonlocal n_before
        d = d.loc[d["outage_day"].fillna(0).values == 0]
        n_before += len(d)
        if not len(d):
            return
        if subsample:
            sdf = pd.DataFrame({"station": d["station"].values, "hour_utc": d["hour_utc"].values,
                                "rain_mm": d["obs_rain_mm"].values, "rain_sum3": d["obs_rain_sum3"].values,
                                "temp_c": d["obs_temp_c"].values})
            if "is_snow" in d:
                sdf["is_snow"] = d["is_snow"].values
            keep, w = P.subsample_rows(sdf)
            d = d.loc[keep]
        else:
            w = np.ones(len(d))
        parts_x.append(d[list(feats)].to_numpy(np.float32))
        parts_y.append(d["starts"].to_numpy(np.float64))
        parts_w.append(np.asarray(w, np.float32))
        parts_d.append(d["local_date"].values.astype("datetime64[D]"))

    if product == "dayahead":
        dset = dataset(*ms.PRODUCTS["dayahead"]["table"])
        for b in dset.to_batches(columns=nc_cols, filter=_date_filter(start, end), batch_size=500_000):
            take(_to_pandas(pa.Table.from_batches([b])))
    else:
        for m in _months(start, end):
            a = max(pd.Timestamp(m.start_time), pd.Timestamp(start)) if start is not None else m.start_time
            b = min(pd.Timestamp(m.end_time).normalize(), pd.Timestamp(end))
            if a > b:
                continue
            take(_nowcast_frame(nc_cols, fs_cols, a, b, lead_pick=True))
    if not parts_y:
        raise SystemExit(f"no training rows for {product} from {start} to {end}")
    return (np.concatenate(parts_x), np.concatenate(parts_y), np.concatenate(parts_w), np.concatenate(parts_d),
            n_before)


def load_frame(product: str, columns, start=None, end=None, issue_time=None) -> pd.DataFrame:
    """Rows for prediction as a DataFrame. issue_time selects one issue. An issue that has a live file is read
    from it (all columns are there already); otherwise from the issue table."""
    if issue_time is not None:
        live = read_live(product, issue_time)
        if live is not None:
            return live[[c for c in dict.fromkeys(KEYS + list(columns)) if c in live]]
    nc_cols, fs_cols = _split_columns(product, columns, [])
    f = None
    if issue_time is not None:
        f = pc.field("issue_time_utc") == pa.scalar(pd.Timestamp(issue_time).to_pydatetime(), pa.timestamp("us"))
    if product == "dayahead":
        t = dataset(*ms.PRODUCTS["dayahead"]["table"]).to_table(columns=nc_cols,
                                                                 filter=_and(_date_filter(start, end), f))
        return _to_pandas(t)
    if issue_time is not None and start is None:
        # target hours run up to 6 h after the issue, which can fall on the next local day
        start = (pd.Timestamp(issue_time) - pd.Timedelta(days=1)).normalize()
        end = (pd.Timestamp(issue_time) + pd.Timedelta(days=1)).normalize()
    return _nowcast_frame(nc_cols, fs_cols, start, end, extra_filter=f)


def latest_issue(product: str) -> pd.Timestamp:
    """Newest issue. When live rows exist it is the newest live issue, the one 11_build_live_rows.py just built
    from the newest HRRR cycle. The issue tables also hold hours after the last HRRR cycle (up to the end of the
    demand series) with no forecast; taking their newest issue would predict from empty weather."""
    found = list(live_issues(product))
    if found:
        return max(found)
    try:
        t = dataset(*ms.PRODUCTS[product]["table"]).to_table(columns=["issue_time_utc"])
        found.append(pd.Timestamp(pc.max(t["issue_time_utc"]).as_py()))
    except (FileNotFoundError, OSError, pa.ArrowInvalid):
        pass
    if not found:
        raise SystemExit(f"no {product} issues yet: no table and no live rows")
    return max(found)


def latest_date(product: str) -> pd.Timestamp:
    """Last local date with a known trip count in the product table."""
    t = dataset(*ms.PRODUCTS[product]["table"]).to_table(columns=["local_date", "starts"],
                                                          filter=pc.field("starts").is_valid())
    return pd.Timestamp(pc.max(t["local_date"]).as_py())
