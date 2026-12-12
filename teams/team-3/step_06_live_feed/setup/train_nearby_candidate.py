# Databricks notebook source
# MAGIC %md
# MAGIC # Train the nearby-station candidate for the live comparison
# MAGIC The nearby-station experiment (Phase 8c v2) logged metrics only. The live comparison needs a fitted model, so this notebook fits
# MAGIC the `acs_and_nearby` boosting model once per outcome with the same data, inputs, settings and eligibility, trained on outcomes known
# MAGIC before September 28 (the same cut as the July trip profile models), scores the September 28 to October 4 fold with the five-alert rule,
# MAGIC and logs the model with its input signature. It prints the two logged model IDs for the live configuration.
# MAGIC
# MAGIC **Boundaries.** Reads the class station-status exports from August 24 to October 4 only; the reserved October 5–11 week is not read.
# MAGIC No alias, registry or job changes. With `run_fit = no` (default) it builds and checks the inputs without fitting.

# COMMAND ----------

## Packages and settings
import hashlib, io, json  # Fingerprints, in-memory files, printed summary
from pathlib import Path  # Workspace inputs
from urllib.request import Request, urlopen  # Public station-location feed
import boto3, mlflow, numpy as np, pandas as pd, pyarrow.parquet as pq  # S3, tracking, arrays, tables, parquet reader
from mlflow.models import infer_signature  # Shortage probability output contract
from pyspark.sql import functions as F  # Filter the development snapshot before collecting
from sklearn.ensemble import HistGradientBoostingClassifier  # Same estimator and settings as Phases 8b and 8c

dbutils.widgets.dropdown('run_fit', 'no', ['no', 'yes'])
run_fit = dbutils.widgets.get('run_fit') == 'yes'
SCOPE, BUCKET = 'citibike-team3-secrets', 'cuny-sps-citibike-archive'
home = Path('/Workspace/Users') / spark.sql('SELECT current_user() AS name').first().name
project = home / 'Citi Bike Team 3 - Refactor Development 2026-11-23'
config = json.loads((project / 'inputs/run_config_v2.json').read_text())
examples_table, examples_version = 'workspace.citibike_team3_dev.development_examples_v1', 1
first_poll = pd.Timestamp('2026-08-24T04:00:00Z')
reserved_start = pd.Timestamp('2026-10-05T04:00:00Z')  # Nothing read reaches this boundary
end = reserved_start
fold_start, fold_end = pd.Timestamp('2026-09-28T04:00:00Z'), reserved_start  # Training cut and scored fold (as for the July models)
RADIUS_M = 500  # Same radius as the ACS neighborhood inputs
station_time = ['num_bikes_available', 'num_docks_available', 'capacity', 'bike_fraction', 'dock_fraction', 'hour_sin', 'hour_cos']
acs_features = ['estimated_population_500m', 'bachelors_plus_pct_500m', 'households_no_vehicle_pct_500m', 'poverty_pct_500m',
                'bicycle_commute_pct_500m', 'school_enrollment_pct_500m']
nearby = ['nearby_stations', 'nearby_bike_share', 'nearby_dock_share', 'nearby_empty_share', 'nearby_full_share', 'nearby_bike_change_1h']
features = station_time + acs_features + nearby  # The `acs_and_nearby` set; the live task checks this exact order
hgb_settings = dict(max_iter=100, max_leaf_nodes=15, min_samples_leaf=200, learning_rate=0.1, random_state=42, early_stopping=True)
s3 = boto3.client('s3', aws_access_key_id=dbutils.secrets.get(SCOPE, 'aws_access_key_id'),  # Read at run time, never printed
                  aws_secret_access_key=dbutils.secrets.get(SCOPE, 'aws_secret_access_key'), region_name='us-west-2')

# COMMAND ----------

## Find the stations within 500 m of each cohort station
def distance_m(lat1, lon1, lat2, lon2):
    """Great-circle distance in metres."""
    p1, p2, dl = np.radians(lat1), np.radians(lat2), np.radians(lon2 - lon1)
    a = np.sin((p2 - p1) / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(dl / 2) ** 2
    return 2 * 6_371_000 * np.arcsin(np.sqrt(a))


feed = json.loads(urlopen(Request('https://gbfs.citibikenyc.com/gbfs/en/station_information.json',
                                  headers={'User-Agent': 'DATA622-Team3-Dev/1.0'}), timeout=20).read())
info = pd.DataFrame(feed['data']['stations'])[['station_id', 'lat', 'lon']].astype({'lat': float, 'lon': float})
cohort = spark.table(config['cohort_table']).toPandas()[['station_id']]
located = cohort.merge(info, on='station_id', how='left')
pairs = located.dropna().merge(info, how='cross', suffixes=('', '_n'))
pairs['metres'] = distance_m(pairs.lat, pairs.lon, pairs.lat_n, pairs.lon_n)
pairs = pairs[(pairs.station_id != pairs.station_id_n) & (pairs.metres <= RADIUS_M)][['station_id', 'station_id_n', 'metres']]
neighbors = set(pairs.station_id_n)
# Confirm most cohort stations are located and have at least one neighbor; the rest get missing nearby inputs.
assert located.lat.notna().mean() >= 0.9 and pairs.station_id.nunique() >= 0.8 * len(cohort)
print('NEIGHBORS', {'cohort': len(cohort), 'located': int(located.lat.notna().sum()), 'with_neighbors': pairs.station_id.nunique(),
                    'neighbor_stations': len(neighbors), 'median_per_station': float(pairs.groupby('station_id').size().median())})

# COMMAND ----------

## Read nearby-station polls from the class exports, August 24 to October 4 only
cols = ['station_id', 'fetched_at', 'num_bikes_available', 'num_docks_available']
parts, missing_days = [], []
for day in pd.date_range('2026-08-24', '2026-10-04', freq='D'):  # Last day read is October 4, before the reserved week
    keys = [o['Key'] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix=f'exports/station_status/nyc_date={day:%Y-%m-%d}/').get('Contents', [])
            if o['Key'].endswith('.parquet')]
    if not keys:
        missing_days.append(f'{day:%Y-%m-%d}')
        continue
    for key in keys:
        frame = pq.read_table(io.BytesIO(s3.get_object(Bucket=BUCKET, Key=key)['Body'].read()), columns=cols).to_pandas()
        parts.append(frame[frame.station_id.isin(neighbors)])
polls = pd.concat(parts, ignore_index=True)
polls['fetched_at'] = pd.to_datetime(polls.fetched_at, utc=True)
polls = polls.drop_duplicates(['station_id', 'fetched_at']).sort_values('fetched_at')
assert polls.fetched_at.max() < reserved_start  # Confirm no reading from the reserved week
print('NEARBY_POLLS', {'rows': len(polls), 'polls': polls.fetched_at.nunique(), 'missing_days': missing_days})

# COMMAND ----------

## Build the nearby inputs for each cohort station and poll
def nearby_inputs(pairs, polls, times):
    """Summarize neighbor readings at each decision time, using only readings fetched at or before it."""
    grid = pd.DataFrame({'decision_at': np.sort(times)}).merge(pd.DataFrame({'station_id_n': sorted(set(pairs.station_id_n))}), how='cross')
    readings = polls.rename(columns={'station_id': 'station_id_n'}).sort_values('fetched_at')
    now = pd.merge_asof(grid.sort_values('decision_at'), readings, left_on='decision_at', right_on='fetched_at', by='station_id_n',
                        direction='backward', tolerance=pd.Timedelta(minutes=10))
    earlier = pd.merge_asof(grid.assign(lagged_at=grid.decision_at - pd.Timedelta(hours=1)).sort_values('lagged_at'),
                            readings[['station_id_n', 'fetched_at', 'num_bikes_available']].rename(columns={'num_bikes_available': 'bikes_1h'}),
                            left_on='lagged_at', right_on='fetched_at', by='station_id_n', direction='backward', tolerance=pd.Timedelta(minutes=10))
    now = now.merge(earlier[['decision_at', 'station_id_n', 'bikes_1h']], on=['decision_at', 'station_id_n'], how='left')
    rows = pairs.merge(now, on='station_id_n').dropna(subset=['num_bikes_available', 'num_docks_available'])
    rows = rows.assign(slots=rows.num_bikes_available + rows.num_docks_available, empty=rows.num_bikes_available.eq(0),
                       full=rows.num_docks_available.eq(0), change=rows.num_bikes_available - rows.bikes_1h)
    out = rows.groupby(['station_id', 'decision_at']).agg(
        nearby_stations=('station_id_n', 'size'), bikes=('num_bikes_available', 'sum'), docks=('num_docks_available', 'sum'),
        slots=('slots', 'sum'), nearby_empty_share=('empty', 'mean'), nearby_full_share=('full', 'mean'),
        change_sum=('change', 'sum'), change_known=('change', 'count')).reset_index()
    out['nearby_bike_change_1h'] = out.change_sum.where(out.change_known > 0)  # Missing when no neighbor has an hour-earlier reading
    out['nearby_bike_share'] = out.bikes / out.slots.where(out.slots > 0)
    out['nearby_dock_share'] = out.docks / out.slots.where(out.slots > 0)
    return out[['station_id', 'decision_at'] + nearby]


columns = ['row_order', 'station_id', 'fetched_at', 'target_at', 'bike_ok', 'dock_ok', 'bike_label', 'dock_label'] + station_time
examples = (spark.read.option('versionAsOf', examples_version).table(examples_table)
            .where((F.col('fetched_at') >= F.lit(first_poll.to_pydatetime()))
                   & (F.col('target_at') < F.lit((end - pd.Timedelta(seconds=150)).to_pydatetime())))
            .select(*columns).orderBy('row_order').toPandas())
examples[['fetched_at', 'target_at']] = examples[['fetched_at', 'target_at']].apply(pd.to_datetime, utc=True)
assert examples.target_at.max() + pd.Timedelta(seconds=150) < reserved_start  # Confirm outcomes stay before the reserved week
acs = spark.read.option('versionAsOf', config['acs_version']).table(config['acs_table']).toPandas()
assert hashlib.sha256(pd.util.hash_pandas_object(acs.sort_values('station_id').reset_index(drop=True), index=False).values.tobytes()
                      ).hexdigest() == config['acs_content_sha256']  # Confirm the pinned ACS snapshot
order = examples.row_order.to_numpy(copy=True)
nearby_frame = nearby_inputs(pairs, polls, examples.fetched_at.unique())
examples = (examples.merge(acs[['station_id'] + acs_features], on='station_id', how='left', validate='many_to_one')
            .merge(nearby_frame.rename(columns={'decision_at': 'fetched_at'}), on=['station_id', 'fetched_at'], how='left', validate='one_to_one'))
assert np.array_equal(examples.row_order.to_numpy(), order)  # Confirm joins neither duplicate nor reorder observations
coverage = {'examples': len(examples), 'with_nearby': int(examples.nearby_stations.notna().sum()),
            'with_change_1h': int(examples.nearby_bike_change_1h.notna().sum())}
print('NEARBY_COVERAGE', coverage)

# COMMAND ----------

## Fit, score the September 28 fold and log one model per outcome
def evaluate(pool, outcome, scores):
    """Rank five per poll, breaking ties by station ID, and count the metric denominators."""
    label = outcome + '_label'
    picked = (pool.assign(rank_value=scores).sort_values(['fetched_at', 'rank_value', 'station_id'], ascending=[True, False, True])
              .groupby('fetched_at', sort=False).head(5))
    tp, alerts, shortages = int(picked[label].sum()), int(picked[label].notna().sum()), int(pool[label].sum())
    return {'true_positives': tp, 'actual_shortages': shortages, 'known_alerts': alerts, 'unknown_alerts': len(picked) - alerts,
            'eligible_rows': len(pool), 'recall': tp / shortages if shortages else None, 'precision': tp / alerts if alerts else None}


rows = []
if run_fit:
    mlflow.set_experiment(str(project / 'citibike_team3_modeling'))
    for outcome, count in [('bike', 'num_bikes_available'), ('dock', 'num_docks_available')]:
        label = outcome + '_label'
        eligible = examples[outcome + '_ok'].fillna(False) & (examples[count] > 0)
        train = examples[eligible & (examples.target_at + pd.Timedelta(seconds=150) < fold_start) & examples[label].notna()]
        pool = examples[eligible & (examples.fetched_at >= fold_start) & (examples.target_at + pd.Timedelta(seconds=150) < fold_end)]
        # Confirm both classes in training, a usable pool, and no training outcome at or after the cut.
        assert train[label].nunique() == 2 and not pool.empty and (train.target_at + pd.Timedelta(seconds=150)).max() < fold_start
        with mlflow.start_run(run_name=f'{outcome} hgb acs_and_nearby live candidate') as run:
            mlflow.set_tags({'project': 'citibike-team3', 'phase': 'live_nearby_candidate', 'outcome': outcome,
                             'method': 'hgb_nearby_stations', 'feature_set': 'acs_and_nearby', 'check': 'chronological',
                             'validation_fold': 'Sep28-Oct04', 'reserved_test_week_read': 'false', 'source_experiment': 'P8c v2'})
            mlflow.log_params({**hgb_settings, 'features': ','.join(features), 'train_rows': len(train), 'radius_m': RADIUS_M,
                               'trained_before_utc': fold_start.isoformat(), 'validation_end_utc': fold_end.isoformat(),
                               'examples_version': examples_version, 'pool_rows_missing_nearby': int(pool.nearby_stations.isna().sum())})
            model = HistGradientBoostingClassifier(**hgb_settings).fit(train[features], train[label].astype(int))
            # Confirm column 1 is the shortage probability and the inputs are in the live order.
            assert list(model.classes_) == [0, 1] and list(model.feature_names_in_) == features
            metrics = evaluate(pool, outcome, model.predict_proba(pool[features])[:, 1])
            mlflow.log_metrics({k: v for k, v in metrics.items() if v is not None})
            example = pool[features].head(5)
            info = mlflow.sklearn.log_model(model, name='model', input_example=example,
                                            signature=infer_signature(example, model.predict_proba(example)), pyfunc_predict_fn='predict_proba')
            rows.append({'outcome': outcome, 'run_id': run.info.run_id, 'model_id': info.model_id, **metrics})
summary = json.dumps({'run_fit': run_fit, 'coverage': coverage, 'rows': rows}, default=str)
print('NEARBY_CANDIDATE ' + summary)
dbutils.notebook.exit(summary)
