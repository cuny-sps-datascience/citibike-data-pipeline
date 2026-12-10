"""Download HRRR forecasts for the grid cells from the public hrrrzarr bucket (University of Utah copy of NOAA
HRRR) and write hrrr/hrrr_issue_cycle.parquet and hrrr/hrrr_short_lead.parquet.

Fields: 2 m temperature (C), 1 h precipitation (mm) and 10 m wind speed (m/s) at the nearest HRRR point, plus
max, mean and wet share (>= 0.25 mm) of precipitation over HRRR points within 10 km. Plan 1 is the 00 UTC cycle
for the day-ahead table (leads 1 to 30); plan 2 is every cycle, leads 1 to 6, for the nowcast table.

Day files are cached in cache/hrrr/days/ and skipped if present. Missing cycles are listed in
cache/hrrr/missing.csv; --grib-fill fills them from the NOAA GRIB2 archive. --latest refetches yesterday and
today (UTC) and then rebuilds both tables.
"""
import argparse
import json
import os
import sys
import tempfile
import time
import urllib.error
import urllib.request
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / 'src'))
import config  # noqa: E402
from hrrr_decode import blosc_decode  # noqa: E402

ZARR = 'https://hrrrzarr.s3.amazonaws.com/sfc'
GRIB = 'https://noaa-hrrr-bdp-pds.s3.amazonaws.com'
CHUNK = '0.4.10'
Y0, X0, CS = 600, 1500, 150
VARS = {'tmp': '2m_above_ground/TMP', 'apcp': 'surface/APCP_1hr_acc_fcst',
        'u': '10m_above_ground/UGRD', 'v': '10m_above_ground/VGRD'}
FEATS = ['temp_c', 'precip_mm', 'wind_ms', 'nb10_precip_max', 'nb10_precip_mean', 'nb10_wet_share']
WET_MM = 0.25
NB_KM = 10.0
CELLS = Path(config.GRID_CELLS)
CACHE = config.local_path('cache', 'hrrr')
DAYS = CACHE / 'days'
GRID = CACHE / 'grid_index.npz'
MISSING = CACHE / 'missing.csv'
OUT = config.local_path('hrrr')


def get(url, tries=6):
    """Return bytes, or None if the object is not there."""
    err = None
    for i in range(tries):
        try:
            with urllib.request.urlopen(url, timeout=60) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            if e.code in (403, 404):
                return None
            err = e
        except Exception as e:
            err = e
        time.sleep(2 ** i)
    raise RuntimeError(f'{url}: {err}')


def load_cells():
    rows = [l.split(',') for l in CELLS.read_text().splitlines()[1:] if l.strip()]
    return [r[0] for r in rows], np.array([float(r[1]) for r in rows]), np.array([float(r[2]) for r in rows])


def build_grid():
    """Save the nearest HRRR point and the points within 10 km of every cell to cache/hrrr/grid_index.npz."""
    import xarray as xr
    url = f'{GRIB}/hrrr.20250101/conus/hrrr.t00z.wrfsfcf01.grib2'
    lines = [l.split(':') for l in get(url + '.idx').decode().splitlines() if l]
    k = next(i for i, l in enumerate(lines) if l[3] == 'TMP' and l[4] == '2 m above ground')
    req = urllib.request.Request(url, headers={'Range': f'bytes={lines[k][1]}-{int(lines[k + 1][1]) - 1}'})
    with urllib.request.urlopen(req, timeout=60) as r:
        blob = r.read()
    with tempfile.NamedTemporaryFile(suffix='.grib2', delete=False) as f:
        f.write(blob)
    ds = xr.open_dataset(f.name, engine='cfgrib', backend_kwargs={'indexpath': ''})
    lat = ds.latitude.values[Y0:Y0 + CS, X0:X0 + CS]
    lon = ds.longitude.values[Y0:Y0 + CS, X0:X0 + CS]
    ds.close(); os.unlink(f.name)
    lon = np.where(lon > 180, lon - 360, lon)
    names, clat, clon = load_cells()
    R = 6371.0
    la1, lo1 = np.radians(clat)[:, None], np.radians(clon)[:, None]
    la2, lo2 = np.radians(lat.ravel())[None], np.radians(lon.ravel())[None]
    d = 2 * R * np.arcsin(np.sqrt(np.sin((la2 - la1) / 2) ** 2 + np.cos(la1) * np.cos(la2) * np.sin((lo2 - lo1) / 2) ** 2))
    near = d.argmin(1)
    nb = d <= NB_KM
    ys, xs = np.unravel_index(np.where(nb.any(0))[0], (CS, CS))
    assert ys.min() > 0 and xs.min() > 0 and ys.max() < CS - 1 and xs.max() < CS - 1, 'neighbourhood leaves the chunk'
    CACHE.mkdir(parents=True, exist_ok=True)
    config.save_npz(GRID, near=near, near_km=d[np.arange(len(near)), near], nb=nb, lat=lat, lon=lon)
    print(f'grid: nearest distance max {d[np.arange(len(near)), near].max():.2f} km; '
          f'neighbourhood points per cell {nb.sum(1).min()}-{nb.sum(1).max()}', flush=True)


def nb_index(mask):
    """Turn a [cell, point] mask into a [cell, k] index array padded with -1."""
    k = mask.sum(1).max()
    idx = np.full((mask.shape[0], k), -1, np.int32)
    for c in range(mask.shape[0]):
        w = np.where(mask[c])[0]
        idx[c, :len(w)] = w
    return idx


def cycle_url(t, var):
    p = VARS[var]
    return f'{ZARR}/{t:%Y%m%d}/{t:%Y%m%d}_{t:%H}z_fcst.zarr/{p}/{p}/{CHUNK}'


def fetch_cycle(t, keep_fh, near, nb, pool):
    """Return (features [forecast hour, cell, 6], bytes downloaded, notes on missing data) for one cycle."""
    blobs = dict(zip(VARS, pool.map(lambda v: get(cycle_url(t, v)), VARS)))
    nbytes = sum(len(b) for b in blobs.values() if b)
    miss = [f'{v}:absent' for v, b in blobs.items() if b is None]
    flds = {}
    for v, b in blobs.items():
        if b is None:
            continue
        # float16 up to 2024-05-31, float32 after; byte 3 of the Blosc header gives the size
        a = np.frombuffer(blosc_decode(b), '<f2' if b[3] == 2 else '<f4')
        nfh = a.size // (CS * CS)
        a = a.reshape(nfh, CS * CS).astype(np.float32)
        a[(a <= -9999.0) | ~np.isfinite(a)] = np.nan
        fl = np.full((len(keep_fh), CS * CS), np.nan, np.float32)
        for j, fh in enumerate(keep_fh):
            if fh <= nfh:
                fl[j] = a[fh - 1]
        short = [fh for fh in keep_fh if fh > nfh]
        if short:
            miss.append(f'{v}:fh>{nfh}')
        flds[v] = fl
    out = features(flds, near, nb, len(keep_fh))
    nan_fh = [fh for j, fh in enumerate(keep_fh) if np.isnan(out[j, :, :3]).all()]
    if nan_fh and not miss:
        miss.append(f'all-nan fh {nan_fh}')
    return out, nbytes, miss


def features(flds, near, nb, nfh=None):
    """Per-cell features [forecast hour, cell, 6] from chunk fields {var: [forecast hour, CS*CS]}."""
    nfh = nfh or len(next(iter(flds.values())))
    out = np.full((nfh, len(near), len(FEATS)), np.nan, np.float32)
    if 'tmp' in flds:
        out[:, :, 0] = flds['tmp'][:, near] - 273.15
    if 'apcp' in flds:
        p = flds['apcp']
        out[:, :, 1] = p[:, near]
        # index with the padded [cell, k] array to keep memory small (a dense mask would need 2.8 GB)
        valid = nb >= 0
        pn = p[:, np.where(valid, nb, 0)]
        pn = np.where(valid[None], pn, np.nan)
        cnt = valid.sum(1)[None]
        anybad = (np.isnan(pn) & valid[None]).any(2)  # one missing point makes the cell NaN
        with np.errstate(invalid='ignore'):
            mx = np.nanmax(np.where(valid[None], pn, -np.inf), 2)
            s = np.nansum(pn, 2)
            w = (np.nan_to_num(pn) >= WET_MM).sum(2)
        out[:, :, 3] = np.where(anybad, np.nan, mx)
        out[:, :, 4] = np.where(anybad, np.nan, s / cnt)
        out[:, :, 5] = np.where(anybad, np.nan, w / cnt)
    if 'u' in flds and 'v' in flds:
        out[:, :, 2] = np.hypot(flds['u'][:, near], flds['v'][:, near])
    return out


GRIB_MSG = {'tmp': ('TMP', '2 m above ground', None), 'u': ('UGRD', '10 m above ground', None),
            'v': ('VGRD', '10 m above ground', None), 'apcp': ('APCP', 'surface', '{a}-{b} hour acc fcst')}


def grib_cycle_fields(t, fhs, want_vars=tuple(VARS)):
    """Read the same fields from the NOAA GRIB2 archive. Returns ({var: [len(fhs), CS*CS]}, bytes read)."""
    import xarray as xr
    flds = {v: np.full((len(fhs), CS * CS), np.nan, np.float32) for v in want_vars}
    nbytes = 0
    for j, fh in enumerate(fhs):
        url = f'{GRIB}/hrrr.{t:%Y%m%d}/conus/hrrr.t{t:%H}z.wrfsfcf{fh:02d}.grib2'
        idx = get(url + '.idx')
        if idx is None:
            continue
        lines = [l.split(':') for l in idx.decode().splitlines() if l]
        for v, (name, level, step) in GRIB_MSG.items():
            if v not in want_vars:
                continue
            want = step.format(a=fh - 1, b=fh) if step else None
            k = next((i for i, l in enumerate(lines) if l[3] == name and l[4] == level and (want is None or l[5] == want)), None)
            if k is None:
                continue
            end = int(lines[k + 1][1]) - 1 if k + 1 < len(lines) else ''
            req = urllib.request.Request(url, headers={'Range': f'bytes={lines[k][1]}-{end}'})
            with urllib.request.urlopen(req, timeout=120) as r:
                blob = r.read()
            nbytes += len(blob)
            with tempfile.NamedTemporaryFile(suffix='.grib2', delete=False) as f:
                f.write(blob)
            try:
                ds = xr.open_dataset(f.name, engine='cfgrib', backend_kwargs={'indexpath': ''})
                flds[v][j] = ds[list(ds.data_vars)[0]].values[Y0:Y0 + CS, X0:X0 + CS].ravel()
                ds.close()
            finally:
                os.unlink(f.name)
    return flds, nbytes


def grib_fill(a):
    """Fill forecast hours missing from the zarr files with NOAA GRIB2 data. The 00 UTC cycle gets all fields up
    to hour 30; other cycles get temperature and rain for hours 1 to 6 (wind is skipped to save download)."""
    g = np.load(GRID)
    near, nb = g['near'], nb_index(g['nb'])
    total = 0
    for d, _ in day_plan(a):
        p = DAYS / f'{d:%Y%m%d}.npz'
        if not p.exists():
            continue
        z = dict(np.load(p))
        changed = False
        notes = json.loads(str(z['missing']))
        for hh in range(24):
            k = f'c{hh:02d}'
            if k not in z or k + '_grib' in z or (k == 'c00' and 'grib_filled' in z):
                continue
            fh = z[k + '_fh']
            lim, vs = (30, tuple(VARS)) if hh == 0 else (6, ('tmp', 'apcp'))
            gap = [int(h) for j, h in enumerate(fh) if h <= lim and np.isnan(z[k][j, :, :3]).all()]
            if not gap:
                continue
            t = d + timedelta(hours=hh)
            flds, nbytes = grib_cycle_fields(t, gap, vs)
            total += nbytes
            sub = features(flds, near, nb, len(gap))
            for j, h in enumerate(gap):
                z[k][list(fh).index(h)] = sub[j]
            still = [h for j, h in enumerate(gap) if np.isnan(sub[j, :, :2]).all()]
            msg = f'filled fh {gap[0]}-{gap[-1]} from NOAA GRIB2 ({"+".join(vs)}); still missing {still}'
            notes.append((f'{t:%Y-%m-%d %H}', msg))
            z[k + '_grib'] = np.array(gap, np.int16)
            changed = True
            print(f'{datetime.now():%H:%M:%S} {t:%Y-%m-%d %H}Z {msg} {nbytes / 1e6:.0f} MB, total {total / 1e9:.2f} GB', flush=True)
        if changed:
            z['missing'] = np.array(json.dumps(notes))
            config.save_npz(p, compressed=True, **z)
    print(f'grib fill done, {total / 1e9:.2f} GB', flush=True)


def do_day(args):
    day, cycles, near, nb = args
    path = DAYS / f'{day:%Y%m%d}.npz'
    if path.exists():
        return day, 0, [], True
    res, notes, tot = {}, [], 0
    # separate pools for cycles and variables so a cycle never waits on its own pool
    with ThreadPoolExecutor(24) as vpool, ThreadPoolExecutor(6) as cpool:
        got = list(cpool.map(lambda c: fetch_cycle(day + timedelta(hours=c[0]), c[1], near, nb, vpool), cycles))
        for (hh, keep), (a, nbytes, miss) in zip(cycles, got):
            t = day + timedelta(hours=hh)
            tot += nbytes
            res[f'c{hh:02d}'] = a
            res[f'c{hh:02d}_fh'] = np.array(keep, np.int16)
            for m in miss:
                notes.append((f'{t:%Y-%m-%d %H}', m))
    res['missing'] = np.array(json.dumps(notes))
    config.save_npz(path, compressed=True, **res)
    return day, tot, notes, False


def day_plan(a):
    p1s, p1e = [datetime.strptime(x, '%Y-%m-%d') for x in (a.plan1_start, a.plan1_end)]
    p2s, p2e = [datetime.strptime(x, '%Y-%m-%d') for x in (a.plan2_start, a.plan2_end)]
    p2s_cyc = p2s - timedelta(days=1)  # the first hours of p2s need cycles from the day before
    first, last = min(p1s, p2s_cyc), max(p1e, p2e)
    plan = []
    d = first
    while d <= last:
        cyc = {}
        if p1s <= d <= p1e:
            cyc[0] = list(range(1, 49))
        if p2s_cyc <= d <= p2e:
            for hh in range(24):
                cyc.setdefault(hh, list(range(1, 7)))
        if cyc:
            plan.append((d, sorted(cyc.items())))
        d += timedelta(days=1)
    return plan


def parse():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--plan1-start', default='2024-01-01')
    ap.add_argument('--plan1-end', default='2026-12-04')
    ap.add_argument('--plan2-start', default='2025-01-01')
    ap.add_argument('--plan2-end', default='2026-11-30')
    ap.add_argument('--workers', type=int, default=2, help='processes (about 100 MB each)')
    ap.add_argument('--budget-gb', type=float, default=55.0, help='stop submitting new days past this many GB')
    ap.add_argument('--latest', action='store_true', help='hourly refresh: yesterday and today, then assemble')
    ap.add_argument('--limit-days', type=int, default=0, help='fetch at most this many days')
    ap.add_argument('--assemble', action='store_true')
    ap.add_argument('--grib-fill', action='store_true', help='fill 00 UTC f(n+1)..f30 missing from the zarr mirror using NOAA GRIB2')
    ap.add_argument('--dry-run', action='store_true')
    return ap.parse_args()


def unpublished(arr):
    """True for a cycle with no temperature and no rain anywhere: NOAA had not published it when the day file was
    written (the hourly refresh rewrites today's file, so it fills in later). Leaving it out of the tables keeps
    the newest issue a real forecast."""
    return bool(np.isnan(arr[:, :, :2]).all())


def assemble(a):
    import pandas as pd
    import pyarrow as pa
    import pyarrow.parquet as pq
    names = load_cells()[0]
    OUT.mkdir(parents=True, exist_ok=True)
    plan = day_plan(a)
    p1s, p1e = pd.Timestamp(a.plan1_start), pd.Timestamp(a.plan1_end)
    # Cycles of the last day reach up to 6 hours into the next one (23Z + 6 h = 05Z), and a forecast hour belongs
    # to its cycle, not to the day it is valid on. Cutting at 23:00 of the last day would drop the later leads of
    # every evening cycle, so the cut leaves room for them.
    p2s, p2e = pd.Timestamp(a.plan2_start), pd.Timestamp(a.plan2_end) + pd.Timedelta(hours=29)
    cat = pd.CategoricalDtype(names)
    gid = pd.Categorical(names, dtype=cat)

    lim = {0: (-45, 50), 1: (0, 250), 2: (0, 80), 3: (0, 250), 4: (0, 250), 5: (0, 1)}

    def frame(issue, fhs, arr):
        n = len(names)
        for k, (lo, hi) in lim.items():
            v = arr[:, :, k]
            bad = (v < lo) | (v > hi)
            if bad.any():
                raise ValueError(f'{issue} {FEATS[k]}: {int(bad.sum())} values outside [{lo}, {hi}], e.g. {v[bad][:3]}')
        df = pd.DataFrame({
            'issue_time_utc': np.repeat(np.array([issue] * len(fhs), 'datetime64[us]'), n),
            'valid_time_utc': np.repeat(np.array([issue + timedelta(hours=int(h)) for h in fhs], 'datetime64[us]'), n),
            'lead_h': np.repeat(np.asarray(fhs, np.int8), n),
            'grid_id': pd.Categorical.from_codes(np.tile(gid.codes, len(fhs)), dtype=cat)})
        for k, f in enumerate(FEATS):
            df[f] = arr[:, :, k].ravel()
        return df

    w1 = w2 = None
    rows1 = rows2 = 0
    for name in ('hrrr_issue_cycle.parquet', 'hrrr_short_lead.parquet'):
        (OUT / (name + '.tmp')).unlink(missing_ok=True)       # left over from a run that stopped half way
    buf2 = []
    for d, _ in plan:
        p = DAYS / f'{d:%Y%m%d}.npz'
        if not p.exists():
            print('no day file', p.name)
            continue
        z = np.load(p)
        if 'c00' in z and p1s <= pd.Timestamp(d) <= p1e and not unpublished(z['c00']):
            fh = z['c00_fh']
            sel = (fh >= 1) & (fh <= 30)
            df = frame(d, fh[sel], z['c00'][sel])
            t = pa.Table.from_pandas(df, preserve_index=False)
            w1 = w1 or pq.ParquetWriter(OUT / 'hrrr_issue_cycle.parquet.tmp', t.schema, compression='zstd')
            w1.write_table(t); rows1 += len(df)
        parts = []
        for hh in range(24):
            k = f'c{hh:02d}'
            if k not in z or unpublished(z[k]):
                continue
            fh = z[k + '_fh']
            sel = fh <= 6
            df = frame(d + timedelta(hours=hh), fh[sel], z[k][sel])
            df = df[(df.valid_time_utc >= p2s) & (df.valid_time_utc <= p2e)]
            if len(df):
                parts.append(df)
        if parts:
            buf2.append(pd.concat(parts, ignore_index=True))
        if sum(len(b) for b in buf2) > 3_000_000:
            df = pd.concat(buf2, ignore_index=True); buf2 = []
            t = pa.Table.from_pandas(df, preserve_index=False)
            w2 = w2 or pq.ParquetWriter(OUT / 'hrrr_short_lead.parquet.tmp', t.schema, compression='zstd')
            w2.write_table(t); rows2 += len(df)
    if buf2:
        df = pd.concat(buf2, ignore_index=True)
        t = pa.Table.from_pandas(df, preserve_index=False)
        w2 = w2 or pq.ParquetWriter(OUT / 'hrrr_short_lead.parquet.tmp', t.schema, compression='zstd')
        w2.write_table(t); rows2 += len(df)
    for w in (w1, w2):
        if w:
            w.close()
    # the tables are written under a temporary name and renamed when complete, so a job reading them at the same
    # moment (the weekly training reads both) sees the old file or the new one, never half of one
    for name in ('hrrr_issue_cycle.parquet', 'hrrr_short_lead.parquet'):
        if (OUT / (name + '.tmp')).exists():
            os.replace(OUT / (name + '.tmp'), OUT / name)
    print(f'hrrr_issue_cycle rows {rows1}; hrrr_short_lead rows {rows2}')
    notes = []
    for d, _ in plan:
        p = DAYS / f'{d:%Y%m%d}.npz'
        if p.exists():
            notes += json.loads(str(np.load(p)['missing']))
    pd.DataFrame(notes, columns=['cycle_utc', 'note']).to_csv(MISSING, index=False)
    print(f'missing notes {len(notes)} -> {MISSING}')


def main():
    a = parse()
    if a.latest:
        config.require('hrrr/hrrr_issue_cycle.parquet', 'hrrr/hrrr_short_lead.parquet', step='06_fetch_hrrr --latest')
    full_range = (a.plan1_start, a.plan2_start)
    if a.latest:
        today = datetime.now(timezone.utc).replace(tzinfo=None, hour=0, minute=0, second=0, microsecond=0)
        # The tables are rebuilt from every day file, so a cache that is missing old days would shrink them.
        first = datetime.strptime(min(full_range), '%Y-%m-%d')
        gone = [first + timedelta(days=k) for k in range((today - timedelta(days=15) - first).days + 1)]
        gone = [d for d in gone if not (DAYS / f'{d:%Y%m%d}.npz').exists()]
        if len(gone) > 3:
            raise SystemExit(f'{len(gone)} older day files are missing from {DAYS} (first: {gone[0]:%Y-%m-%d}). '
                             f'Copy the cache folder into DATA_ROOT, or fetch the history with 06_fetch_hrrr.py first; '
                             f'rebuilding from this would cut the HRRR tables down.')
        # Refetch yesterday and today, and fill any day missing from the last two weeks (a refresh that was down for a while).
        start = today - timedelta(days=1)
        for k in range(15, 1, -1):
            d = today - timedelta(days=k)
            if not (DAYS / f'{d:%Y%m%d}.npz').exists():
                start = d
                break
        for d in (today - timedelta(days=1), today):
            (DAYS / f'{d:%Y%m%d}.npz').unlink(missing_ok=True)
        a.plan1_start = a.plan2_start = f'{start:%Y-%m-%d}'
        a.plan1_end = a.plan2_end = f'{today:%Y-%m-%d}'
    if a.assemble:
        return assemble(a)
    if a.grib_fill:
        return grib_fill(a)
    plan = day_plan(a)
    DAYS.mkdir(parents=True, exist_ok=True)
    todo = [(d, c) for d, c in plan if not (DAYS / f'{d:%Y%m%d}.npz').exists()]
    if a.limit_days:
        todo = todo[:a.limit_days]
    ncyc = sum(len(c) for _, c in todo)
    print(f'{len(plan)} days planned, {len(todo)} to fetch, {ncyc} cycles', flush=True)
    if a.dry_run:
        return
    if not GRID.exists():
        build_grid()
    g = np.load(GRID)
    near, nb = g['near'], nb_index(g['nb'])
    total, done, t0 = 0, 0, time.time()
    with ProcessPoolExecutor(a.workers) as ex, open(CACHE / 'fetch_progress.log', 'w') as log:
        futs = []
        it = iter(todo)
        for _ in range(a.workers * 2):
            nxt = next(it, None)
            if nxt:
                futs.append(ex.submit(do_day, (nxt[0], nxt[1], near, nb)))
        while futs:
            f = futs.pop(0)
            day, nbytes, notes, skipped = f.result()
            total += nbytes; done += 1
            for c, m in notes:
                log.write(f'MISSING {c} {m}\n')
            if done % 10 == 0 or notes:
                msg = f'{datetime.now():%H:%M:%S} {day:%Y-%m-%d} {done}/{len(todo)} {total / 1e9:.2f} GB {time.time() - t0:.0f}s missing={len(notes)}'
                print(msg, flush=True); log.write(msg + '\n'); log.flush()
            if total / 1e9 < a.budget_gb:
                nxt = next(it, None)
                if nxt:
                    futs.append(ex.submit(do_day, (nxt[0], nxt[1], near, nb)))
            elif not getattr(main, 'warned', False):
                print(f'budget {a.budget_gb} GB reached, no new days submitted', flush=True); main.warned = True
    print(f'done {done} days, {total / 1e9:.2f} GB in {time.time() - t0:.0f}s', flush=True)
    if a.latest:
        # rebuild the tables over the full history
        a.plan1_start, a.plan2_start = full_range
        assemble(a)


if __name__ == '__main__':
    main()
