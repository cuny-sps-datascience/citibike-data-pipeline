"""Team 3 public page: one self-contained HTML page of the newest predictions (map and alert tables)."""

## Imports and constants
import html
import json

import pandas as pd

AREAS = ['Bronx', 'Brooklyn', 'Manhattan', 'Queens', 'Jersey City and Hoboken']
OUTCOMES = {'bike': ('Zero bikes', 'Bikes now'), 'dock': ('Zero open docks', 'Open docks now')}
LOCAL_TZ = 'America/New_York'
LEAFLET = 'https://cdnjs.cloudflare.com/ajax/libs/leaflet/1.9.4/leaflet.min'


## Helpers
def local_time(ts):
    """A UTC timestamp as New York time text, for example 'Tue Dec 15, 2:32 PM'."""
    t = pd.Timestamp(ts)
    t = t.tz_localize('UTC') if t.tzinfo is None else t
    return t.tz_convert(LOCAL_TZ).strftime('%a %b %-d, %-I:%M %p')


def pct(p):
    """A probability as a whole percent, or a dash when missing."""
    return '–' if pd.isna(p) else f'{p:.0%}'


def map_points(latest, stations):
    """One point per station with coordinates: bike and dock risk, and whether either is an alert."""
    wide = latest.pivot(index='station_id', columns='outcome', values=['risk_score', 'alert', 'current_count'])
    wide.columns = [f'{a}_{b}' for a, b in wide.columns]
    pts = stations.merge(wide.reset_index(), on='station_id', how='inner').dropna(subset=['lat', 'lon'])
    return [{'n': str(r.name), 'lat': round(float(r.lat), 5), 'lon': round(float(r.lon), 5),
             'b': None if pd.isna(r.current_count_bike) else int(r.current_count_bike),
             'd': None if pd.isna(r.current_count_dock) else int(r.current_count_dock),
             'pb': None if pd.isna(r.risk_score_bike) else round(float(r.risk_score_bike), 3),
             'pd': None if pd.isna(r.risk_score_dock) else round(float(r.risk_score_dock), 3),
             'a': bool(r.alert_bike == True or r.alert_dock == True)}  # noqa: E712 (missing values compare False)
            for r in pts.itertuples()]


def alert_table(latest, stations, outcome):
    """HTML rows of the current alerts for one outcome, by area and rank."""
    a = latest[(latest.outcome == outcome) & latest.alert.astype(bool)].merge(stations[['station_id', 'name']], on='station_id', how='left')
    if a.empty:
        return '<tr><td colspan=4 class=muted>No alerts at this poll.</td></tr>'
    a['area_order'] = a.area.map({x: i for i, x in enumerate(AREAS)})
    a = a.sort_values(['area_order', 'alert_rank'])
    return ''.join(f'<tr><td>{html.escape(str(r.area))}</td><td>{html.escape(str(r.name if pd.notna(r.name) else r.station_id))}</td>'
                   f'<td class=num>{int(r.current_count)}</td><td class=num>{pct(r.risk_score)}</td></tr>'
                   for r in a.itertuples())


## Page
def build_page(latest, stations, updated_utc):
    """The full HTML page for one poll.

    latest: predictions rows for one poll (columns as in team3_station_predictions).
    stations: station_id, name, lat, lon.
    """
    latest = latest.astype({'station_id': str})
    stations = stations.astype({'station_id': str})
    poll, target = latest.fetched_at.iloc[0], latest.target_at.iloc[0]
    versions = {o: str(latest.loc[latest.outcome == o, 'model_version'].iloc[0]) for o in OUTCOMES if (latest.outcome == o).any()}
    kpi = {o: (int(latest[(latest.outcome == o)].eligible.sum()), int(latest[(latest.outcome == o)].alert.astype(bool).sum()))
           for o in OUTCOMES}
    points = json.dumps(map_points(latest, stations), separators=(',', ':')).replace('</', '<\\/')
    tables = ''.join(
        f'<h2>{title}: current alerts</h2><table><thead><tr><th>Area</th><th>Station</th><th class=num>{now_col}</th>'
        f'<th class=num>Chance of zero in 60 min</th></tr></thead><tbody>{alert_table(latest, stations, o)}</tbody></table>'
        for o, (title, now_col) in OUTCOMES.items())
    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Team 3 · Citi Bike shortage alerts</title>
<link rel="stylesheet" href="{LEAFLET}.css"><script src="{LEAFLET}.js"></script>
<style>
 body{{margin:0;font:15px/1.5 Arial,Helvetica,sans-serif;color:#1d3430;background:#fbfcfb}}
 main{{max-width:1100px;margin:0 auto;padding:26px 20px 44px}} h1{{font-size:26px;margin:0 0 4px}} h2{{font-size:18px;margin:30px 0 8px;color:#0b5d58}}
 .sub,.note{{color:#455d56}} .note{{font-size:13px}} .muted{{color:#8a9893}}
 .kpis{{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px;margin-top:16px}}
 .kpi{{border:1px solid #cfdcd9;border-radius:8px;padding:10px 14px;background:#fff}} .kpi b{{display:block;font-size:24px}}
 #map{{height:500px;border:1px solid #cfdcd9;border-radius:8px}}
 table{{width:100%;border-collapse:collapse;background:#fff;font-size:14px}} th,td{{border:1px solid #cfdcd9;padding:6px 8px;text-align:left}}
 th{{background:#e6f1ef}} .num{{text-align:right}}
 .key span{{margin-right:18px}} .dot{{display:inline-block;width:10px;height:10px;border-radius:50%;margin-right:5px;vertical-align:middle}}
</style></head><body><main>
<h1>Which Citi Bike stations may run out in the next hour?</h1>
<p class="sub">DATA 622 · Team 3 · Readings at <b>{html.escape(local_time(poll))}</b>, predicting <b>{html.escape(local_time(target))}</b> (New York time) · page updated {html.escape(local_time(updated_utc))}</p>
<div class="kpis">
 <div class="kpi"><b>{kpi['bike'][0]:,}</b>stations scored for bikes</div>
 <div class="kpi"><b>{kpi['bike'][1]}</b>zero-bike alerts</div>
 <div class="kpi"><b>{kpi['dock'][0]:,}</b>stations scored for docks</div>
 <div class="kpi"><b>{kpi['dock'][1]}</b>zero-dock alerts</div>
</div>
<h2>Map</h2>
<div id="map"></div>
<p class="note key"><span><i class="dot" style="background:#c0392b"></i>Higher chance of zero bikes</span><span><i class="dot" style="background:#2a78d6"></i>Higher chance of zero open docks</span><span>Larger dot: higher chance. Black ring: alert.</span></p>
{tables}
<p class="note">Each poll, every station that is in service, has recent readings and is not already at zero is scored. Up to five of the highest-risk stations in each area are flagged, separately for bikes and open docks. Models: bikes, histogram gradient boosting with July trip profiles (version {html.escape(versions.get('bike', '–'))}); open docks, histogram gradient boosting (version {html.escape(versions.get('dock', '–'))}).</p>
</main>
<script>
const S = {points};
const map = L.map('map', {{scrollWheelZoom:false}}).setView([40.73, -73.97], 12);
L.tileLayer('https://{{s}}.tile.openstreetmap.org/{{z}}/{{x}}/{{y}}.png', {{maxZoom:18, attribution:'&copy; OpenStreetMap contributors'}}).addTo(map);
const esc = s => s.replace(/[&<>"]/g, c => ({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}}[c]));
const pc = p => p === null ? '–' : Math.round(p * 100) + '%';
for (const s of S) {{
  const pb = s.pb ?? 0, pd = s.pd ?? 0, p = Math.max(pb, pd);
  L.circleMarker([s.lat, s.lon], {{radius: 3 + 9 * p, color: '#000', weight: s.a ? 2 : 0, fillOpacity: 0.25 + 0.65 * p,
    fillColor: pb >= pd ? '#c0392b' : '#2a78d6'}})
   .bindTooltip(`<b>${{esc(s.n)}}</b><br>${{s.b ?? '–'}} bikes · ${{s.d ?? '–'}} open docks<br>Zero bikes ${{pc(s.pb)}} · zero docks ${{pc(s.pd)}}`)
   .addTo(map);
}}
</script></body></html>"""
