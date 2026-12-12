# Databricks notebook source
# MAGIC %md
# MAGIC # Live feed: write and verify the dashboard files (six methods)
# MAGIC This notebook only defines functions. The live interval task includes it with `%run` (after `step_07_shared_inputs`) and calls `export` at the end of each 15-minute run, so no separate job is needed. It reads the run-label tables (`*_v2`, plus `method_scores_v1` for the extra methods) and writes to `pilot/v2/` (live) or `pilot/v2_test/` (development test), never to `pilot/v1/`. Version 1 of this file is `step_07d_export_dashboard_files.py` in the branch package; this version adds one score column and one selected column per extra method at the end of each file, and limits each New York day to the daily collection window. `verify_export_day` reads a finished day back from S3 without writing.
# MAGIC
# MAGIC **Table 1. Files written under the prefix** (layout of the S3 reading guide, so the dashboard's reading code works on `runs/` or `daily/` by changing one prefix)
# MAGIC
# MAGIC | File | Written when |
# MAGIC |---|---|
# MAGIC | `runs/predictions/YYYYMMDD/predictions_<interval>.csv` | The interval is `complete` |
# MAGIC | `runs/run_health/YYYYMMDD/run_health_<interval>.json` | The interval has a final status (`complete`, `late_start`, `missed`, `stopped`) |
# MAGIC | `runs/outcomes/YYYYMMDD/outcomes_<interval>.csv` | The interval is complete and none of its outcomes is still pending |
# MAGIC | `daily/predictions/predictions_YYYYMMDD_day.csv`, `daily/outcomes/outcomes_YYYYMMDD_day.csv`, `daily/run_health/run_health_YYYYMMDD_day.json` | The New York day has ended, a later interval is recorded, no outcome of the day is pending, and 75 minutes have passed |
# MAGIC
# MAGIC Note. `YYYYMMDD` is the New York date of the interval; `<interval>` is `interval_id` written as `YYYYMMDDTHHMMZ` (UTC). Files are never overwritten: a file already listed is skipped, and each write fails if the key exists. File contents use only stored times, so writing the same interval twice gives the same bytes. Only one cadence variant is exported.

# COMMAND ----------

## Packages and constants
import io, json, hashlib  # File bodies, run health, fingerprints
from collections import Counter  # Compare daily and per-interval rows
from csv import DictReader  # Validate the published CSV columns and values as written
import numpy as np, pandas as pd  # Arrays and tables
from botocore.exceptions import ClientError  # Key already exists

EXPORT_BUCKET = 'cuny-sps-citibike-archive'  # Same class bucket as `BUCKET` in the shared inputs
FINAL = ['complete', 'late_start', 'missed', 'stopped']  # Interval statuses that no longer change
MODEL_METHOD, RULE_METHOD = 'histogram_gradient_boosting', 'low_count_rule'  # Columns kept from version 1
EXTRA_METHODS = ['logistic_regression', 'birth_death', 'hgb_july_trips', 'hgb_nearby_stations']  # One score and one selected column each
EXTRA_COLS = [c for m in EXTRA_METHODS for c in (f'{m}_probability', f'{m}_selected')]
TS = '%Y-%m-%dT%H:%M:%SZ'  # UTC times in every file, as in the reading guide
PRED_COLS = [  # Prediction file columns, in the order of the dashboard reading guide
             'data_kind', 'window_id', 'run_id', 'slot_utc', 'fetched_at_utc', 'target_at_utc', 'station_id', 'station_name', 'lat', 'lon',
             'outcome', 'model_version', 'current_count', 'capacity', 'probability', 'risk_rank', 'risk_tier', 'model_selected',
             'low_count_selected', 'interval_id', 'decision_at_utc', 'reading_fetched_at_utc', 'cadence_variant', 'poverty_group', 'no_vehicle_group'] + EXTRA_COLS
OUT_COLS = [  # Outcome file columns
            'data_kind', 'window_id', 'run_id', 'station_id', 'station_name', 'lat', 'lon', 'outcome', 'status', 'label',
            'matched_observation_utc', 'evaluated_at_utc', 'target_at_utc', 'model_selected', 'low_count_selected', 'interval_id',
            'decision_at_utc', 'reading_fetched_at_utc', 'cadence_variant', 'poverty_group', 'no_vehicle_group'] + EXTRA_COLS


def ny_day(interval_id):
    """New York date (YYYYMMDD) of a UTC interval ID."""
    return pd.Timestamp(interval_id).tz_convert('America/New_York').strftime('%Y%m%d')


def ny_day_slots(day, window=None):
    """Return the next local midnight and the day's UTC quarter-hour keys inside the daily collection window
    (`window` has New York `collect_first` and `collect_last` as HH:MM; None keeps all 96 slots), including clock changes."""
    start = pd.Timestamp(day, tz='America/New_York')
    end = start + pd.DateOffset(days=1)  # Advance by a calendar day in New York
    local = pd.date_range(start, end, freq='15min', inclusive='left')
    if window:
        clock = local.strftime('%H:%M')
        local = local[(clock >= window['collect_first']) & (clock <= window['collect_last'])]
    return end, local.tz_convert('UTC').strftime(TS).tolist()


def none(v):
    """Missing numbers as JSON null, never NaN."""
    return None if pd.isna(v) else float(v)


def stamp(s):
    """UTC times as text ending in Z; blanks stay blank."""
    return pd.to_datetime(s, utc=True).dt.strftime(TS)

# COMMAND ----------

## Station reference: name, location and neighborhood groups, saved once
def build_stations(S, cfg, s3):
    """Create `stations_v2` once: cohort station names and coordinates from the public feed (a station no longer in the feed
    keeps the name and coordinates in the dashboard's `pilot-synthetic/v1/` files), and the lower, middle and higher thirds of
    poverty share and no-vehicle share from the pinned ACS file in S3 (the rule of the pilot's station-to-group file)."""
    if spark.catalog.tableExists(f'{S}.stations_v2'):
        return spark.table(f'{S}.stations_v2').toPandas()
    from urllib.request import Request, urlopen  # Public feed fetch
    feed = json.loads(urlopen(Request('https://gbfs.citibikenyc.com/gbfs/en/station_information.json',
                                      headers={'User-Agent': 'DATA622-Team3-Pilot/2.0'}), timeout=20).read())
    info = pd.DataFrame(feed['data']['stations'])[['station_id', 'name', 'lat', 'lon']].rename(columns={'name': 'station_name'})
    keys = [o['Key'] for o in s3.list_objects_v2(Bucket=EXPORT_BUCKET, Prefix='contributions/team-3/pilot-synthetic/v1/predictions/')['Contents']]
    earlier = pd.concat([pd.read_csv(io.BytesIO(s3.get_object(Bucket=EXPORT_BUCKET, Key=k)['Body'].read()), dtype={'station_id': str},
                                     usecols=['station_id', 'station_name', 'lat', 'lon']) for k in keys]).drop_duplicates('station_id')
    info = pd.concat([info, earlier[~earlier.station_id.isin(info.station_id)]], ignore_index=True)  # Feed first, then earlier files
    cohort = spark.table(cfg['cohort_table']).toPandas()[['station_id']].sort_values('station_id')
    acs = load_acs_from_s3(s3, cfg)  # Shared inputs: checked against the pinned fingerprints
    st = cohort.merge(info, on='station_id', how='left').merge(
        acs[['station_id', 'poverty_pct_500m', 'households_no_vehicle_pct_500m']], on='station_id', how='left')
    for col, name in [('poverty_pct_500m', 'poverty_group'), ('households_no_vehicle_pct_500m', 'no_vehicle_group')]:
        v = pd.to_numeric(st[col], errors='coerce')
        st[name] = 'missing'  # A station without an estimate
        st.loc[v.notna(), name] = pd.qcut(v[v.notna()].rank(method='first'), 3, labels=['lower', 'middle', 'higher']).astype(str)
    st = st[['station_id', 'station_name', 'lat', 'lon', 'poverty_group', 'no_vehicle_group']].assign(
        lat=lambda d: d.lat.astype(float), lon=lambda d: d.lon.astype(float))
    # Confirm all 100 cohort stations have a name and coordinates.
    assert len(st) == 100 and st.station_name.notna().all() and st[['lat', 'lon']].notna().all().all()
    spark.createDataFrame(st).write.saveAsTable(f'{S}.stations_v2')
    return st

# COMMAND ----------

## File contents for a set of intervals (the same function builds run files and daily files)
def report_freshness(scores, readings, max_age_seconds):
    """Count reports by freshness for the readings kept for scoring, including ineligible stations."""
    if scores.empty:
        return {}
    keys = ['interval_id', 'station_id', 'reading_fetched_at']
    chosen = scores[keys].drop_duplicates()
    readings = readings.rename(columns={'fetched_at': 'reading_fetched_at'})
    joined = chosen.merge(readings, on=keys, how='left', validate='one_to_one')
    age = (pd.to_datetime(joined.reading_fetched_at, utc=True) - pd.to_datetime(joined.station_reported_at, utc=True)).dt.total_seconds()
    counts = joined.assign(fresh=age.between(0, max_age_seconds), missing_report_time=age.isna())
    return counts.groupby('interval_id').agg(readings=('station_id', 'size'), fresh=('fresh', 'sum'),
                                              missing_report_time=('missing_report_time', 'sum')).to_dict('index')


def build(S, run_label, variant, ids, stations, data_kind, max_age_seconds):
    """Predictions, outcomes and per-interval health rows for the given interval IDs and one cadence variant."""
    keys = ','.join(f"'{i}'" for i in ids) or "''"
    q = lambda sql: spark.sql(sql).toPandas()
    score_filter = f"variant = '{variant}' AND run_label = '{run_label}' AND interval_id IN ({keys})"
    sc = q(f"SELECT * FROM {S}.scores_v2 WHERE {score_filter}")
    readings = q(f"""SELECT interval_id, station_id, fetched_at, station_reported_at FROM {S}.readings_v2
                     WHERE run_label = '{run_label}' AND interval_id IN ({keys})""")
    freshness = report_freshness(sc, readings, max_age_seconds)
    metadata = sc.drop_duplicates('interval_id').set_index('interval_id')
    sc = sc.loc[sc.eligible.fillna(False).astype(bool)]
    sel = q(f"SELECT interval_id, outcome, station_id, method FROM {S}.selections_v2 WHERE {score_filter}")
    oc = q(f"SELECT * FROM {S}.outcomes_v2 WHERE {score_filter}")
    runs = q(f"""SELECT * FROM {S}.interval_runs_v2 WHERE run_label = '{run_label}' AND interval_id IN ({keys})""")
    extra = q(f"SELECT interval_id, outcome, station_id, method, risk_score FROM {S}.method_scores_v1 WHERE run_label = '{run_label}' AND interval_id IN ({keys})")
    for m in EXTRA_METHODS:
        got = extra[extra.method == m][['interval_id', 'outcome', 'station_id', 'risk_score']].rename(columns={'risk_score': f'{m}_probability'})
        sc = sc.merge(got, on=['interval_id', 'outcome', 'station_id'], how='left', validate='one_to_one')
        sc[f'{m}_probability'] = sc[f'{m}_probability'].round(6)
    for m, col in [(MODEL_METHOD, 'model_selected'), (RULE_METHOD, 'low_count_selected')] + [(m, f'{m}_selected') for m in EXTRA_METHODS]:
        picked = sel[sel.method == m][['interval_id', 'outcome', 'station_id']].assign(**{col: 1})
        sc = sc.merge(picked, on=['interval_id', 'outcome', 'station_id'], how='left')
        sc[col] = sc[col].fillna(0).astype(int)
    sc = sc.merge(stations, on='station_id', how='left', validate='many_to_one')
    sc = sc.sort_values(['interval_id', 'outcome', 'risk_score', 'station_id'], ascending=[True, True, False, True])
    sc['risk_rank'] = sc.groupby(['interval_id', 'outcome']).cumcount() + 1  # 1 = highest risk; ties by station ID, as in selection
    pred = sc.assign(data_kind=data_kind, window_id=sc.interval_id.map(ny_day) + '_day', run_id=sc.interval_id, slot_utc=sc.interval_id,
                     fetched_at_utc=stamp(sc.reading_fetched_at), reading_fetched_at_utc=stamp(sc.reading_fetched_at),
                     target_at_utc=stamp(sc.target_at), decision_at_utc=stamp(sc.decision_at), probability=sc.risk_score.round(6),
                     risk_tier=np.select([sc.risk_rank <= 5, sc.risk_rank <= 15], ['high', 'medium'], 'low'), cadence_variant=variant)
    out = oc.merge(pred[['interval_id', 'outcome', 'station_id', 'model_selected', 'low_count_selected',
                         'decision_at_utc', 'reading_fetched_at_utc'] + EXTRA_COLS],
                   on=['interval_id', 'outcome', 'station_id'], how='left', validate='one_to_one').merge(stations, on='station_id', how='left')
    out = out.assign(data_kind=data_kind, window_id=out.interval_id.map(ny_day) + '_day', run_id=out.interval_id, cadence_variant=variant,
                     label=out.label.astype('Int64'), matched_observation_utc=stamp(out.matched_fetched_at),
                     evaluated_at_utc=stamp(out.evaluated_at), target_at_utc=stamp(out.target_at))
    health = []
    for r in runs.itertuples():
        d = json.loads(r.details) if r.details else {}
        p, o = pred[pred.interval_id == r.interval_id], out[out.interval_id == r.interval_id]
        health.append({'data_kind': data_kind, 'window_id': ny_day(r.interval_id) + '_day', 'run_id': r.interval_id, 'interval_id': r.interval_id,
                       'cadence_variant': variant, 'status': r.status, 'start_delay_seconds': none(r.start_delay_seconds), 'fetches': none(r.fetches),
                       'finished_at_utc': pd.to_datetime(r.finished_at, utc=True).strftime(TS) if pd.notna(r.finished_at) else None,
                       'model_versions': d.get('versions'), 'freshness': freshness.get(r.interval_id),
                       'acs_version': int(metadata.at[r.interval_id, 'acs_version']) if r.interval_id in metadata.index else None,
                       'code_version': metadata.at[r.interval_id, 'code_version'] if r.interval_id in metadata.index else None,
                       'predictions': len(p), 'outcomes_known': int((o.status == 'known').sum()), 'outcomes_unknown': int((o.status == 'unknown').sum()),
                       'outcomes_pending': int((o.status == 'pending').sum())})
    return (pred.sort_values(['interval_id', 'outcome', 'risk_rank'])[PRED_COLS],
            out.sort_values(['interval_id', 'outcome', 'station_id'])[OUT_COLS],
            pd.DataFrame(health).sort_values('interval_id') if health else pd.DataFrame())

# COMMAND ----------

## Write files that are due, skipping any already written
def export(S, cfg, prefix, run_label, variant, now, data_kind='PILOT', lookback_hours=36):
    """Write every due run file and daily file for the last `lookback_hours`; return what was written or skipped."""
    # Confirm writes go only to the live prefix (live data) or the development test tree (test data).
    assert prefix.endswith('/') and ((prefix == cfg['live_prefix'] and data_kind == 'LIVE')
                                     or (prefix.startswith(cfg['test_prefix_root']) and data_kind == 'DEVELOPMENT-TEST'))
    s3 = s3_client()  # Shared inputs: keys from the secret scope
    now = pd.Timestamp(now).tz_convert('UTC') if pd.Timestamp(now).tzinfo else pd.Timestamp(now, tz='UTC')
    stations = build_stations(S, cfg, s3)
    runs = spark.sql(f"""SELECT interval_id, status FROM {S}.interval_runs_v2 WHERE run_label = '{run_label}'
                         AND interval_id >= '{(now - pd.Timedelta(hours=lookback_hours)).strftime(TS)}'""").toPandas()
    pend = set(spark.sql(f"""SELECT DISTINCT interval_id FROM {S}.outcomes_v2
                            WHERE variant = '{variant}' AND run_label = '{run_label}' AND status = 'pending'""").toPandas().interval_id)
    have = {o['Key'] for page in s3.get_paginator('list_objects_v2').paginate(Bucket=EXPORT_BUCKET, Prefix=prefix) for o in page.get('Contents', [])}
    report = {'written': [], 'skipped_existing': 0, 'differs': [], 'put_completed_utc': {}}

    def put(key, body):
        """Write one new file; an existing key is never replaced (a differing body is reported for a `_v2` correction)."""
        if key in have:
            report['skipped_existing'] += 1
            return
        try:
            s3.put_object(Bucket=EXPORT_BUCKET, Key=key, Body=body, IfNoneMatch='*')
            report['written'].append(key)
            report['put_completed_utc'][key.removeprefix(prefix)] = pd.Timestamp.now(tz='UTC').isoformat()
        except ClientError as e:
            if e.response['Error']['Code'] not in ('PreconditionFailed', 'ConditionalRequestConflict'):
                raise
            old = s3.get_object(Bucket=EXPORT_BUCKET, Key=key)['Body'].read()
            report['skipped_existing'] += 1
            if hashlib.sha256(old).hexdigest() != hashlib.sha256(body).hexdigest():
                report['differs'].append(key)

    csv = lambda df: df.to_csv(index=False, lineterminator='\n').encode()  # Same bytes on every rewrite
    js = lambda d: (json.dumps(d, indent=2, default=str) + '\n').encode()
    name = lambda i: pd.Timestamp(i).strftime('%Y%m%dT%H%MZ')  # Interval ID as used in file names
    # Write each completed interval's files once: predictions, health, and outcomes after none is pending.
    final = runs.loc[runs.status.isin(FINAL)].set_index('interval_id').status
    todo = [i for i, status in final.items() if f"{prefix}runs/run_health/{ny_day(i)}/run_health_{name(i)}.json" not in have
            or (status == 'complete' and i not in pend
                and f"{prefix}runs/outcomes/{ny_day(i)}/outcomes_{name(i)}.csv" not in have)]
    if todo:
        pred, out, health = build(S, run_label, variant, todo, stations, data_kind, cfg['report_age_limit_seconds'])
        for h in health.to_dict('records'):
            i, day = h['interval_id'], ny_day(h['interval_id'])
            if h['status'] == 'complete':
                put(f"{prefix}runs/predictions/{day}/predictions_{name(i)}.csv", csv(pred[pred.interval_id == i]))
                if i not in pend:
                    put(f"{prefix}runs/outcomes/{day}/outcomes_{name(i)}.csv", csv(out[out.interval_id == i]))
            put(f"{prefix}runs/run_health/{day}/run_health_{name(i)}.json", js(h))

    # A New York day is combined once it has ended, a later interval is recorded, none of its outcomes is pending, and 75 minutes have passed.
    for day in sorted({ny_day(i) for i in runs.interval_id}):
        end, slots = ny_day_slots(day, cfg['daily_window_new_york'])
        recorded = runs[runs.interval_id.isin(slots)]
        later = (runs.interval_id >= end.tz_convert('UTC').strftime(TS)).any()
        if (f"{prefix}daily/run_health/run_health_{day}_day.json" in have or not later or now < end + pd.Timedelta(minutes=75)
                or pend & set(recorded.interval_id) or not recorded.status.isin(FINAL).all()):
            continue
        pred, out, health = build(S, run_label, variant, recorded.interval_id.tolist(), stations, data_kind, cfg['report_age_limit_seconds'])
        put(f"{prefix}daily/predictions/predictions_{day}_day.csv", csv(pred))
        put(f"{prefix}daily/outcomes/outcomes_{day}_day.csv", csv(out))
        put(f"{prefix}daily/run_health/run_health_{day}_day.json", js({
            'data_kind': data_kind, 'window_id': f'{day}_day', 'cadence_variant': variant, 'intervals_expected': len(slots),
            'intervals_recorded': len(recorded), 'by_status': recorded.status.value_counts().to_dict(),
            'not_recorded': [s for s in slots if s not in set(recorded.interval_id)], 'predictions': len(pred),
            'outcomes_known': int((out.status == 'known').sum()), 'outcomes_unknown': int((out.status == 'unknown').sum()),
            'unknown_share': round(float((out.status == 'unknown').mean()), 4) if len(out) else None,
            'intervals': health.to_dict('records')}))
    return report


# COMMAND ----------

## Verify one published day without writing to S3
def verify_export_day(s3, prefix, day, expected_hashes=None, window=None):
    """Read a complete New York day, reconcile its files, and return SHA-256 hashes for later comparison."""
    allowed = ('contributions/team-3/pilot/v2/', 'contributions/team-3/pilot/v2_test/')
    # Confirm the verification reads only the version 2 output or its synthetic test folder.
    assert prefix.startswith(allowed) and prefix.endswith('/'), 'Use an authorized version 2 export prefix.'
    _, slots = ny_day_slots(day, window)
    hashes = {}

    def read(key):
        """Read an exported object and fingerprint its bytes."""
        body = s3.get_object(Bucket=EXPORT_BUCKET, Key=f'{prefix}{key}')['Body'].read()
        hashes[key] = hashlib.sha256(body).hexdigest()
        return body

    def csv_rows(key, columns):
        """Read rows in contract column order, keeping blank outcome labels as empty strings."""
        reader = DictReader(io.StringIO(read(key).decode('utf-8'), newline=''))
        assert reader.fieldnames == columns, f'Unexpected columns in {key}'
        return list(reader)

    summary = json.loads(read(f'daily/run_health/run_health_{day}_day.json'))
    by_interval = {entry['interval_id']: entry for entry in summary['intervals']}
    # Confirm the daily manifest covers every expected interval and has a final status for each.
    assert len(by_interval) == len(summary['intervals']) and set(by_interval) == set(slots), 'Daily interval coverage differs'
    assert summary['intervals_expected'] == summary['intervals_recorded'] == len(slots) and not summary['not_recorded']
    assert dict(Counter(entry['status'] for entry in by_interval.values())) == summary['by_status']
    per_run = {'predictions': [], 'outcomes': []}
    variant, data_kind = summary['cadence_variant'], summary['data_kind']
    for interval_id in slots:
        expected = by_interval[interval_id]
        suffix = pd.Timestamp(interval_id).strftime('%Y%m%dT%H%MZ')
        health = json.loads(read(f'runs/run_health/{day}/run_health_{suffix}.json'))
        # The health file can predate settlement. Its interval identity and final collection status are stable.
        assert expected['status'] in FINAL and health['status'] == expected['status']
        assert (health['interval_id'], health['cadence_variant'], health['data_kind']) == (interval_id, variant, data_kind)
        if expected['status'] == 'complete':
            for name, columns in [('predictions', PRED_COLS), ('outcomes', OUT_COLS)]:
                rows = csv_rows(f'runs/{name}/{day}/{name}_{suffix}.csv', columns)
                assert all((row['interval_id'], row['cadence_variant'], row['data_kind']) == (interval_id, variant, data_kind) for row in rows)
                per_run[name].extend(rows)

    for name, columns in [('predictions', PRED_COLS), ('outcomes', OUT_COLS)]:
        daily = csv_rows(f'daily/{name}/{name}_{day}_day.csv', columns)
        assert Counter(tuple(row.values()) for row in daily) == Counter(tuple(row.values()) for row in per_run[name]), f'{name} differ from run files'

    def key(row):
        """Return the dashboard join key."""
        return row['interval_id'], row['station_id'], row['outcome']

    predictions = {key(row): row for row in per_run['predictions']}
    outcomes = {key(row): row for row in per_run['outcomes']}
    # Confirm one outcome per score, preserved timestamps, and explicit known or unknown labels.
    assert len(predictions) == len(per_run['predictions']) and len(outcomes) == len(per_run['outcomes']), 'Duplicate dashboard keys'
    assert predictions.keys() == outcomes.keys(), 'Prediction/outcome join coverage differs'
    assert all((row['status'], row['label']) in {('known', '0'), ('known', '1'), ('unknown', '')}
               for row in outcomes.values()), 'Outcome label does not match status'
    stamps = ('decision_at_utc', 'reading_fetched_at_utc', 'target_at_utc')
    assert all(all(row[field] == predictions[row_key][field] for field in stamps) for row_key, row in outcomes.items()), 'Outcome timestamps differ'
    statuses = Counter(row['status'] for row in outcomes.values())
    assert (len(predictions), statuses['known'], statuses['unknown']) == (summary['predictions'], summary['outcomes_known'], summary['outcomes_unknown'])
    if expected_hashes is not None:
        assert hashes == expected_hashes, 'Published file hashes differ from the recorded manifest'
    return {'intervals': len(slots), 'by_status': summary['by_status'], 'predictions': len(predictions),
            'outcomes_known': statuses['known'], 'outcomes_unknown': statuses['unknown'], 'sha256': hashes}
