"""Train the models for one product. The weekly job runs this every Monday.

Each run starts from scratch and fits on every row from the first date in the table up to --end (default: the
last date in the table). There is no rolling window and nothing carried over from last week's model; windows of
30 and 90 days did worse in our tests. It fits M3 (with weather) and M0 (without weather, used for rows with
no forecast or no observed rain or temperature).

Output: DATA_ROOT/models/<product>/<model>/<tag>/ with booster.txt.gz and meta.json. current.json is then
pointed at the new tag, which is the model 03_predict.py loads. Use --no-promote to keep the old one live.

  python src/02_train.py full --product dayahead
  python src/02_train.py full --product nowcast --end 2026-11-29
"""
from __future__ import annotations

import argparse
import json
import resource
import sys
import time
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import config  # noqa: E402
import model_spec as ms  # noqa: E402
import model_config as P  # noqa: E402
import store  # noqa: E402
import tables  # noqa: E402

# Number of trees, chosen earlier on a backtest (learning rate 0.1). It is not re-tuned each week.
DEFAULT_TREES = P.TUNED["n_trees"]["D"]


def peak_gb() -> float:
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1e6


def params(feats, num_threads=None) -> dict:
    return P.tuned_params(list(feats), num_threads=num_threads or config.NUM_THREADS)


def fit_full(X, y, w, feats, n_trees):
    import lightgbm as lgb
    prm = params(feats)
    data = lgb.Dataset(X, label=y, weight=w, feature_name=list(feats), params=prm, free_raw_data=True)
    return lgb.train(prm, data, int(n_trees))


def train_full(a) -> None:
    end = pd.Timestamp(a.end).normalize()
    n_trees = a.n_trees
    saved = {}
    tag = f"full_{end:%Y%m%d}"
    if any(config.exists(store.model_dir(a.product, m, tag) + "/booster.txt.gz") for m in ms.MODELS):
        # a second fit with the same last date must not overwrite the model that may be live
        tag += time.strftime("_%H%M%S", time.gmtime())
    for model in ms.MODELS:
        feats = ms.features(a.product, model)
        t0 = time.time()
        X, y, w, d, n_before = tables.load_training(a.product, feats, end)
        t_load = time.time() - t0
        t1 = time.time()
        bst = fit_full(X, y, w, feats, n_trees)
        meta = dict(mode="full", train_start=str(d.min()), train_end=str(d.max()), train_rows=int(len(y)),
                    rows_before_subsample=int(n_before), features=feats, params=params(feats), trees=n_trees,
                    total_trees=bst.num_trees(), outage_rule=P.TUNED["rows"], load_seconds=round(t_load, 1),
                    fit_seconds=round(time.time() - t1, 1), peak_rss_gb=round(peak_gb(), 2))
        where = store.save_booster(a.product, model, tag, bst, meta, make_current=False)
        saved[model] = tag
        print(f"{a.product} {model} {tag}: rows {len(y):,} ({d.min()} to {d.max()}), trees {bst.num_trees()}, "
              f"load {t_load:.0f}s, fit {meta['fit_seconds']:.0f}s, peak {meta['peak_rss_gb']:.2f} GB -> {where}",
              flush=True)
        del X, y, w, d, bst
    if not a.no_promote:
        # Both models are saved before either pointer moves, so a prediction never pairs a new M0 with an old M3.
        for model, tag in saved.items():
            config.write_bytes(config.path("models", a.product, model, "current.json"), json.dumps({"tag": tag}).encode())


def parse(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("mode", choices=["full"], help="fit on all history up to --end")
    ap.add_argument("--product", choices=list(ms.PRODUCTS), default="dayahead")
    ap.add_argument("--end", default="latest",
                    help="last local training date (inclusive), YYYY-MM-DD, or 'latest' (last date in the table)")
    ap.add_argument("--n-trees", type=int, default=DEFAULT_TREES, help="number of trees (default: %(default)s)")
    ap.add_argument("--no-promote", action="store_true", help="save without pointing current.json at the model")
    a = ap.parse_args(argv)
    if a.end == "latest":
        a.end = str(tables.latest_date(a.product).date())
    return a


def main(argv=None):
    a = parse(argv)
    need = ["/".join(ms.PRODUCTS[a.product]["table"])]
    if a.product == "nowcast":
        need.append("features/features_sample.parquet")
    config.require(*need, step=f"02_train ({a.product})")
    print(f"{config.VERSION} DATA_ROOT={config.DATA_ROOT} mode={a.mode} product={a.product}", flush=True)
    train_full(a)


if __name__ == "__main__":
    main()
