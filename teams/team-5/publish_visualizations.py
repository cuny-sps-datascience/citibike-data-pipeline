# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Team 5: Citi Bike Demand and Weather Forecast
# MAGIC
# MAGIC ## Public Webpage
# MAGIC
# MAGIC This notebook generates an interactive webpage displaying hourly Citi Bike demand predictions across a six-hour forecast horizon.
# MAGIC
# MAGIC The dashboard uses Folium DualMap to visualize predicted station-level demand and compare it with the existing eight-week historical demand baseline.
# MAGIC
# MAGIC A separate weather summary displays forecast temperature, historical average temperature, precipitation, and wind speed.
# MAGIC
# MAGIC Users can select forecast hours and explore individual station predictions and historical demand comparisons.

# COMMAND ----------

# Install Required Libraries
%pip install folium branca boto3

# COMMAND ----------

# Imports and Configuration

import pandas as pd
import boto3
import folium
import html
import json
import math
from pathlib import Path

from folium.plugins import DualMap
from branca.colormap import LinearColormap

dbutils.widgets.dropdown("publish_page", "false", ["false", "true"])
PUBLISH_PAGE = dbutils.widgets.get("publish_page") == "true"

dbutils.widgets.dropdown("run_mode", "dev", ["dev", "production"])
RUN_MODE = dbutils.widgets.get("run_mode")
IS_PRODUCTION = RUN_MODE == "production"

BUCKET_NAME = "cuny-sps-citibike-archive"
PAGE_KEY = "contributions/team-5/public/index.html"
SECRET_SCOPE = "team-5-aws"

DATA_ROOT = "/Volumes/citibike_project/team_5/transfer"
PREDICTIONS_PATH = f"{DATA_ROOT}/predictions/nowcast/"
WEATHER_PATH = f"{DATA_ROOT}/forecast/live/nowcast/"

PRODUCT = "nowcast"
HORIZON_HOURS = 6
LOCAL_TZ = "America/New_York"
MAX_DEMAND_SHOWN = 40

# COMMAND ----------

# AWS S3 Connection

if IS_PRODUCTION and PUBLISH_PAGE:
    s3 = boto3.client(
        "s3",
        aws_access_key_id=dbutils.secrets.get(
            scope=SECRET_SCOPE,
            key="aws-access-key-id"
        ),
        aws_secret_access_key=dbutils.secrets.get(
            scope=SECRET_SCOPE,
            key="aws-secret-access-key"
        )
    )

# COMMAND ----------

# Load Latest Demand Predictions

latest = max(Path(PREDICTIONS_PATH).glob("issue=*.parquet"))

predictions = pd.read_parquet(latest)

weather = pd.read_parquet(Path(WEATHER_PATH) / latest.name)

stations = pd.read_parquet(
    f"{DATA_ROOT}/reference/station_info.parquet"
)

historical_weather = pd.read_parquet(
    f"{DATA_ROOT}/weather/temperature_hourly.parquet",
    columns=["timestamp", "temp_c"]
)

# COMMAND ----------

# Load Weather Forecasts

display(weather.head())

# COMMAND ----------

# Load Station Information

station_lookup = (
    stations.sort_values("fetched_at", ascending=False)
    .dropna(subset=["short_name"])
    .drop_duplicates(subset=["short_name"])
    [["short_name", "name"]]
    .rename(columns={
        "short_name": "station",
        "name": "station_name"
    })
)

display(station_lookup.head())

# COMMAND ----------

# Merge and Prepare Data

weather_columns = [
    "station",
    "hour_utc",
    "issue_time_utc",
    "lat",
    "lon",
    "capacity",
    "fc_temp_c",
    "fc_precip_mm",
    "fc_wind_ms",
    "fc_missing",
    "sw_mean_8w"
]

weather_subset = weather[weather_columns].copy()

predictions["station"] = predictions["station"].astype(str)
weather_subset["station"] = weather_subset["station"].astype(str)
station_lookup["station"] = station_lookup["station"].astype(str)

for col in ["hour_utc", "issue_time_utc"]:
    predictions[col] = pd.to_datetime(
        predictions[col], utc=True
    )
    weather_subset[col] = pd.to_datetime(
        weather_subset[col], utc=True
    )

map_data = predictions.merge(
    weather_subset,
    on=["station", "hour_utc", "issue_time_utc"],
    how="left",
    validate="one_to_one"
)

map_data = map_data.merge(
    station_lookup,
    on="station",
    how="left",
    validate="many_to_one"
)

map_data["hour_local"] = (
    map_data["hour_utc"].dt.tz_convert(LOCAL_TZ)
)

display(map_data.head())

# COMMAND ----------

# Data Validation

print("Dataset shape:", map_data.shape)
print("Unique stations:", map_data["station"].nunique())
print("Forecast hours:", sorted(map_data["lead_h"].unique()))
print("Model:", map_data["model"].unique())

print("Missing latitude:", map_data["lat"].isna().sum())
print("Missing longitude:", map_data["lon"].isna().sum())
print("Missing station names:", map_data["station_name"].isna().sum())
print("Missing temperature:", map_data["fc_temp_c"].isna().sum())
print("Missing precipitation:", map_data["fc_precip_mm"].isna().sum())
print("Missing weather flags:", map_data["fc_missing"].sum())

# COMMAND ----------

# Calculating Demand Baseline

map_data["baseline_demand"] = map_data["sw_mean_8w"]

# COMMAND ----------

# Calculating Demand Ratio

map_data["month"] = map_data["hour_local"].dt.month

map_data["day_of_week"] = map_data["hour_local"].dt.dayofweek

map_data["hour"] = map_data["hour_local"].dt.hour


valid_baseline = map_data["baseline_demand"].gt(0)

map_data["demand_ratio"] = (
    map_data["pred_starts"]
    / map_data["baseline_demand"].where(valid_baseline)
)

map_data["demand_pct_change"] = (
    (map_data["demand_ratio"] - 1) * 100
)

print("Total predictions:", len(map_data))
print("Missing baselines:", map_data["baseline_demand"].isna().sum())
print("Zero baselines:", map_data["baseline_demand"].eq(0).sum())
print("Valid demand ratios:", map_data["demand_ratio"].notna().sum())

display(map_data[[
    "station",
    "station_name",
    "hour_local",
    "pred_starts",
    "baseline_demand",
    "demand_ratio",
    "demand_pct_change"
]].head(10))

# COMMAND ----------

# Calculate Historical Temperature Baseline

historical_weather["timestamp"] = pd.to_datetime(
    historical_weather["timestamp"], utc=True
)

weather_local = historical_weather["timestamp"].dt.tz_convert(
    "America/New_York"
)

issue_time = pd.to_datetime(
    map_data["issue_time_utc"], utc=True
).min()

historical_temperature = historical_weather.loc[
    historical_weather["temp_c"].notna()
    & historical_weather["timestamp"].lt(issue_time),
    ["temp_c"]
].copy()

historical_temperature["month"] = weather_local.dt.month
historical_temperature["hour"] = weather_local.dt.hour

temperature_baseline = (
    historical_temperature
    .groupby(["month", "hour"])
    .agg(
        baseline_temp_c=("temp_c", "mean"),
        weather_observations=("temp_c", "count")
    )
    .reset_index()
)

print("Earliest date:", weather_local.min())
print("Latest date:", weather_local.max())
print("Baseline shape:", temperature_baseline.shape)

display(
    temperature_baseline[
        temperature_baseline["month"] == 12
    ]
)

# COMMAND ----------

# Weather Summary 

weather_summary = (
    map_data
    .groupby(["lead_h", "hour_local", "month", "hour"])
    .agg(
        forecast_temp_c=("fc_temp_c", "mean"),
        forecast_precip_mm=("fc_precip_mm", "mean"),
        forecast_wind_ms=("fc_wind_ms", "mean")
    )
    .reset_index()
)

weather_summary = weather_summary.merge(
    temperature_baseline,
    on=["month", "hour"],
    how="left",
    validate="many_to_one"
)

weather_summary["temp_difference_c"] = (
    weather_summary["forecast_temp_c"]
    - weather_summary["baseline_temp_c"]
)

weather_summary = weather_summary.sort_values("lead_h")

display(weather_summary[[
    "lead_h",
    "hour_local",
    "forecast_temp_c",
    "baseline_temp_c",
    "temp_difference_c",
    "forecast_precip_mm",
    "forecast_wind_ms"
]].round(2))

# COMMAND ----------

# Interactive Demand and Historical Comparison Dashboard

MAX_RATIO_SHOWN = 4
forecast_hours = sorted(int(h) for h in map_data["lead_h"].unique())
issue_time = map_data["issue_time_utc"].iloc[0].tz_convert(LOCAL_TZ)

demand_colors = LinearColormap(
    ["#ffffcc", "#fd8d3c", "#bd0026"],
    vmin=0, vmax=MAX_DEMAND_SHOWN
)

ratio_colors = LinearColormap(
    ["#2166ac", "#f0f0f0", "#ef8a62", "#b2182b"],
    index=[0, 1, 2, 4], vmin=0, vmax=MAX_RATIO_SHOWN
)

prediction_page = DualMap(
    location=[map_data["lat"].mean(), map_data["lon"].mean()],
    zoom_start=12, tiles=None, prefer_canvas=True
)

for current_map in [prediction_page.m1, prediction_page.m2]:
    folium.TileLayer(
        tiles="https://server.arcgisonline.com/ArcGIS/rest/services/World_Street_Map/MapServer/tile/{z}/{y}/{x}",
        attr="Tiles &copy; Esri and contributors",
        name="Esri World Street Map",
        overlay=False, control=False
    ).add_to(current_map)


# Prepare forecast data

def safe_number(value, digits=2):
    return (
        round(float(value), digits)
        if pd.notna(value) and math.isfinite(float(value))
        else None
    )


station_data, forecast_details = {}, {}

for hour in forecast_hours:
    data = map_data[map_data["lead_h"] == hour].dropna(
        subset=["lat", "lon"]
    )
    w = weather_summary.loc[weather_summary["lead_h"] == hour].iloc[0]
    time = data["hour_local"].iloc[0]
    station_data[hour] = []

    for s in data.itertuples():
        ratio = safe_number(s.demand_ratio, 4)
        ratio_color = (
            "#777777" if ratio is None
            else ratio_colors(max(0, min(ratio, MAX_RATIO_SHOWN)))[:7]
        )

        station_data[hour].append([
            str(s.station), html.escape(str(s.station_name)),
            round(s.lat, 6), round(s.lon, 6),
            safe_number(s.pred_starts, 3),
            safe_number(s.baseline_demand, 3),
            ratio, safe_number(s.demand_pct_change),
            demand_colors(max(0, min(s.pred_starts, MAX_DEMAND_SHOWN)))[:7],
            ratio_color
        ])

    forecast_details[hour] = {
        "time": time.strftime("%B %d, %Y, %I:%M %p"),
        "label": time.strftime("%I:%M %p"),
        "month": time.strftime("%B"),
        "stations": int(data["station"].nunique()),
        "demand": safe_number(data["pred_starts"].sum()),
        "model": str(data["model"].iloc[0]),
        "temperature": safe_number(w["forecast_temp_c"]),
        "baseline_temperature": safe_number(w["baseline_temp_c"]),
        "temperature_difference": safe_number(w["temp_difference_c"]),
        "precipitation": safe_number(w["forecast_precip_mm"], 3),
        "wind": safe_number(w["forecast_wind_ms"]),
        "above": int(data["demand_ratio"].gt(1).sum()),
        "below": int(data["demand_ratio"].lt(1).sum()),
        "equal": int(data["demand_ratio"].eq(1).sum()),
        "unavailable": int(data["demand_ratio"].isna().sum())
    }


# Forecast selector and demand chart

hour_options = "".join(
    f'<option value="{h}">{d["label"]} (+{h}h)</option>'
    for h, d in forecast_details.items()
)

max_total = max(d["demand"] for d in forecast_details.values())

chart_bars = "".join(
    f'''
    <div class="chart-column" data-hour="{h}">
        <div>{d["demand"]:,.0f}</div>
        <div class="chart-bar"
             style="height:{d["demand"]/max(max_total,1)*90}px"></div>
        <div>{d["label"]}</div>
    </div>
    '''
    for h, d in forecast_details.items()
)

weather_fields = [
    ("temperature", "Forecast Temperature"),
    ("baseline_temperature", "Historical Temperature"),
    ("temperature_difference", "Temperature Difference"),
    ("precipitation", "Forecast Precipitation"),
    ("wind", "Forecast Wind Speed")
]

weather_cards = "".join(
    f'''
    <div class="weather-card">
        <div class="weather-label" id="{key}-label">{label}</div>
        <div class="weather-value" id="{key}"></div>
    </div>
    '''
    for key, label in weather_fields
)


# Dashboard layout and styling

page_layout = f"""
<style>
body {{
    font-family: Arial, sans-serif;
    color: #222; margin: 0;
}}
.folium-map {{
    height: 480px !important;
    border: 1px solid #555; box-sizing: border-box;
}}
.leaflet-tile-pane {{opacity: 0.5;}}
.map-title {{
    position: absolute; top: 10px; z-index: 9999;
    transform: translateX(-50%); background: white;
    padding: 7px 14px; border-radius: 5px;
    font-weight: bold; text-align: center;
    box-shadow: 0 1px 4px rgba(0,0,0,0.2);
    max-width: 42%; pointer-events: none;
}}
.dashboard {{
    position: absolute; top: 480px; width: 100%;
    box-sizing: border-box; padding: 16px 20px;
    background: white; font-size: 14px;
}}
.controls {{margin: 12px 0;}}
select {{
    padding: 6px 10px; border: 1px solid #aaa;
    border-radius: 4px; background: white;
}}
.legend-container {{display: flex; gap: 30px;}}
.legend {{flex: 1;}}
.legend-bar {{
    height: 12px; border-radius: 3px; margin: 5px 0;
}}
.legend-labels {{
    display: flex; justify-content: space-between;
    font-size: 12px;
}}
.ratio-labels {{
    display: grid;
    grid-template-columns: repeat(4, 1fr) auto;
    font-size: 12px;
}}
.legend-note {{
    font-size: 12px; color: #666;
    margin-top: 6px; line-height: 1.5;
}}
.weather-panel {{
    background: #f5f8fb; border: 1px solid #dce3eb;
    border-radius: 8px; padding: 14px; margin: 12px 0;
}}
.weather-grid {{
    display: grid; gap: 10px; margin-top: 10px;
    grid-template-columns: repeat(5, minmax(0, 1fr));
}}
.weather-card {{
    background: white; border: 1px solid #e0e5eb;
    border-radius: 6px; padding: 12px;
}}
.weather-label {{
    font-size: 12px; color: #555; margin-bottom: 6px;
}}
.weather-value {{font-size: 21px; font-weight: bold;}}
.comparison-summary {{
    padding: 10px; background: #f5f5f5;
    border-radius: 5px; line-height: 1.7;
    margin-bottom: 10px;
}}
.chart {{
    display: flex; align-items: flex-end;
    justify-content: space-around; gap: 12px; padding: 10px;
}}
.chart-column {{text-align: center; font-size: 12px; flex: 1;}}
.chart-bar {{
    background: #2878b5; width: 65%; margin: 4px auto;
    border-radius: 3px 3px 0 0; opacity: 0.55;
}}
.chart-column.selected {{font-weight: bold;}}
.chart-column.selected .chart-bar {{
    opacity: 1; background: #15578c;
}}
@media (max-width: 700px) {{
    .weather-grid {{grid-template-columns: repeat(2, 1fr);}}
    .map-title {{font-size: 12px;}}
    .weather-value {{font-size: 18px;}}
    .legend-container {{gap: 12px;}}
}}
</style>

<div class="map-title" style="left:25%">Predicted Citi Bike Demand</div>
<div class="map-title" style="left:75%">Demand vs. Historical Average</div>

<div class="dashboard">
    <h2 style="margin:0 0 6px">
        Team 5 | Citi Bike Demand and Weather Forecast
    </h2>

    <div>Prediction issued: {issue_time:%B %d, %Y, %I:%M %p}
        (New York time)</div>

    <div class="controls">
        <b>Forecast hour:</b>
        <select id="forecast-hour">{hour_options}</select>
    </div>

    <div class="legend-container">
        <div class="legend">
            <b>Predicted trip starts per hour</b>
            <div class="legend-bar" style="background:linear-gradient(
                to right,#ffffcc,#fd8d3c,#bd0026)"></div>
            <div class="legend-labels">
                <span>0</span><span>20</span><span>40+</span>
            </div>
        </div>

        <div class="legend">
            <b>Predicted demand / historical average</b>
            <div class="legend-bar" style="background:linear-gradient(
                to right,#2166ac 0%,#f0f0f0 25%,#ef8a62 50%,#b2182b 100%)">
            </div>
            <div class="ratio-labels">
                <span>0×</span><span>1×</span><span>2×</span>
                <span>3×</span><span>4×+</span>
            </div>
            <div class="legend-note">
                Blue: below average | Red: above average |
                Gray: zero or missing baseline
            </div>
        </div>
    </div>

    <div id="forecast-details" style="padding:10px 0;line-height:1.6"></div>
    <div class="comparison-summary" id="comparison-summary"></div>

    <div class="weather-panel">
        <b style="font-size:16px">Weather Summary</b>
        <div class="weather-grid">{weather_cards}</div>
        <div class="legend-note">
            Forecast weather is averaged across stations.
            Historical temperature is a regional grid average
            for the same month and local hour of the day.
        </div>
    </div>

    <b>Total predicted trip starts by forecast hour</b>
    <div class="chart">{chart_bars}</div>

    <div class="legend-note">
        Historical demand uses the existing eight-week
        average demand feature for each station.
        Ratios are unavailable when the historical average is zero
        or missing. Ratios above 4 are capped for map coloring only.
    </div>
</div>
"""

prediction_page.get_root().html.add_child(folium.Element(page_layout))


# Interactive map controls

def compact_json(data):
    return json.dumps(
        data, separators=(",", ":"), allow_nan=False
    ).replace("<", "\\u003c")


javascript = f"""
(function() {{
    const maps = [
        {prediction_page.m1.get_name()},
        {prediction_page.m2.get_name()}
    ];
    const stationData = {compact_json(station_data)};
    const details = {compact_json(forecast_details)};
    const markers = [new Map(), new Map()];
    const el = id => document.getElementById(id);

    function fmt(value, digits=2, unit="", signed=false) {{
        return value === null ? "Unavailable" :
            (signed && value > 0 ? "+" : "") +
            value.toFixed(digits) + unit;
    }}

    function updateMarker(i, id, location, color, tooltip) {{
        if (!markers[i].has(id)) {{
            markers[i].set(id, L.circleMarker(location, {{
                radius: 4, stroke: true, color: "#555555",
                weight: 0.4, fillColor: color, fillOpacity: 0.9
            }}).bindTooltip(tooltip).addTo(maps[i]));
        }} else {{
            markers[i].get(id).setLatLng(location)
                .setStyle({{fillColor: color}})
                .setTooltipContent(tooltip);
        }}
    }}

    function updateForecast() {{
        const hour = el("forecast-hour").value;
        const active = new Set();

        stationData[hour].forEach(s => {{
            const [id, name, lat, lon, demand, baseline, ratio,
                pct, demandColor, ratioColor] = s;

            active.add(id);

            const tooltip = "<b>" + name + "</b><br>" +
                "Predicted trip starts: " + fmt(demand);

            let comparison = tooltip +
                "<br>Historical average: " + fmt(baseline) +
                "<br>Demand ratio: " + fmt(ratio, 2, "×") +
                "<br>Demand change: " + fmt(pct, 1, "%", true);

            if (baseline === 0)
                comparison += "<br>Historical average is zero.";
            else if (baseline === null)
                comparison += "<br>No matching historical baseline.";

            updateMarker(0, id, [lat, lon], demandColor, tooltip);
            updateMarker(1, id, [lat, lon], ratioColor, comparison);
        }});

        markers.forEach((group, i) => {{
            group.forEach((marker, id) => {{
                if (!active.has(id)) {{
                    maps[i].removeLayer(marker);
                    group.delete(id);
                }}
            }});
        }});

        const d = details[hour];

        el("forecast-details").textContent =
            "Forecast for: " + d.time +
            " | Stations: " + d.stations +
            " | Model: " + d.model +
            " | Predicted starts: " + Math.round(d.demand).toLocaleString();

        el("comparison-summary").textContent =
            "Historical demand comparison: " +
            d.above + " above average | " +
            d.below + " below average | " +
            d.equal + " equal to average | " +
            d.unavailable + " unavailable";

        el("baseline_temperature-label").textContent =
            "Historical " + d.month + " Temperature";

        const units = {{
            temperature: " °C",
            baseline_temperature: " °C",
            temperature_difference: " °C",
            precipitation: " mm",
            wind: " m/s"
        }};

        Object.entries(units).forEach(([key, unit]) => {{
            el(key).textContent =
                fmt(d[key], 2, unit, key === "temperature_difference");
        }});

        el("temperature_difference").style.color =
            d.temperature_difference > 0 ? "#b2182b" :
            d.temperature_difference < 0 ? "#2166ac" : "#555555";

        document.querySelectorAll(".chart-column").forEach(column =>
            column.classList.toggle("selected", column.dataset.hour === hour)
        );
    }}

    el("forecast-hour").addEventListener("change", updateForecast);
    updateForecast();
}})();
"""


# Generate and preview webpage

prediction_page_html = prediction_page.get_root().render()

prediction_page_html = prediction_page_html.replace(
    "</html>", f"<script>{javascript}</script></html>"
)

print(f"HTML size: {len(prediction_page_html.encode('utf-8')) / 1024**2:.2f} MB")

displayHTML(
    f'<iframe srcdoc="{html.escape(prediction_page_html)}" '
    f'style="width:100%; height:1150px; border:none;"></iframe>'
)

# COMMAND ----------

# Publish Webpage


if IS_PRODUCTION and PUBLISH_PAGE:

    s3.put_object(
        Bucket=BUCKET_NAME,
        Key=PAGE_KEY,
        Body=prediction_page_html.encode("utf-8"),
        ContentType="text/html; charset=utf-8",
        CacheControl="max-age=60"
    )

    print("Webpage published successfully.")
    print(f"s3://{BUCKET_NAME}/{PAGE_KEY}")
