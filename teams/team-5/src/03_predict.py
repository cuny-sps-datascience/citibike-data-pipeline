"""Predict trip starts for one issue with M3 and write DATA_ROOT/predictions/<product>/issue=YYYYMMDDHH.parquet.

Rows with fc_missing = 1, or with an empty rain or temperature value, get the M0 prediction and fallback = 1. The issue rows must already exist, as a live file from 11_build_live_rows.py or in the issue table.

  python src/03_predict.py --product dayahead --issue-time latest
  python src/03_predict.py --product nowcast --issue-time 2026-10-15T14
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
import config  # noqa: E402
import model_spec as ms  # noqa: E402
import store  # noqa: E402
import tables  # noqa: E402


def predict_issue(product: str, issue_time, tag=None) -> pd.DataFrame:
    config.require(*[f"models/{product}/{m}/current.json" for m in ms.MODELS] if tag is None else [],
                   step=f"03_predict ({product}); run 02_train.py first")
    boosters = {m: store.load_booster(product, m, tag) for m in ms.MODELS}
    feats = {m: ms.features(product, m) for m in ms.MODELS}
    cols = list(dict.fromkeys(sum(feats.values(), []) + ["fc_missing"]))
    df = tables.load_frame(product, cols, issue_time=issue_time)
    if not len(df):
        raise SystemExit(f"no {product} rows for issue {issue_time}; build the issue rows first")
    p = {m: bst.predict(df[feats[m]].to_numpy(np.float32), num_threads=config.NUM_THREADS)
         for m, (bst, _) in boosters.items()}
    fallback = np.zeros(len(df), np.int8)
    if "fc_missing" in df:
        fallback = (df["fc_missing"].fillna(1).values > 0).astype(np.int8)
    # M3 also reads the rain and temperature columns that M0 does not have; if any of them is empty, use M0
    weather = [c for c in feats["M3"] if c not in feats["M0"]]
    fallback = (fallback | df[weather].isna().any(axis=1).to_numpy()).astype(np.int8)
    out = df[["station", "hour_utc", "local_date", "issue_time_utc", "lead_h"]].copy()
    out["model"] = "M3"
    out["pred_starts"] = np.where(fallback == 1, p["M0"], p["M3"]).astype(np.float32)
    out["fallback"] = fallback
    out["model_tag"] = boosters["M3"][1]["tag"]
    out["version"] = config.VERSION
    return out.reset_index(drop=True)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--product", choices=list(ms.PRODUCTS), default="dayahead")
    ap.add_argument("--issue-time", default="latest", help="UTC issue hour, e.g. 2026-10-15T00, or 'latest'")
    ap.add_argument("--tag", default=None, help="booster tag for M0 and M3 (default: current.json)")
    ap.add_argument("--out", default=None, help="output file (default under DATA_ROOT/predictions)")
    a = ap.parse_args(argv)
    t0 = time.time()
    issue = tables.latest_issue(a.product) if a.issue_time == "latest" else pd.Timestamp(a.issue_time)
    pred = predict_issue(a.product, issue, a.tag)
    out = a.out or config.path("predictions", a.product, f"issue={issue:%Y%m%d%H}.parquet")
    fs, inner = config.filesystem(out)
    fs.create_dir(str(Path(inner).parent) if not config.is_remote(out) else inner.rsplit("/", 1)[0],
                  recursive=True)
    pq.write_table(pa.Table.from_pandas(pred, preserve_index=False), inner, filesystem=fs, compression="zstd")
    secs = time.time() - t0
    print(f"{a.product} issue {issue}: {len(pred):,} station-hours ({int(pred['fallback'].sum()):,} on fallback) "
          f"in {secs:.1f}s -> {out}", flush=True)


if __name__ == "__main__":
    main()
