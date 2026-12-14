import os
import time

import pandas as pd
import streamlit as st
import folium
from streamlit_folium import st_folium
from databricks import sql
from databricks.sdk import WorkspaceClient
from databricks.sdk.core import Config

# Setup
st.set_page_config(page_title="Team 8 Citi Bike station planner", layout="wide")

SCHEMA = os.environ.get("TEAM_SCHEMA", "workspace.team_8")
WAREHOUSE_ID = os.environ["DATABRICKS_WAREHOUSE_ID"]
JOB_ID = int(os.environ["SCORING_JOB_ID"])
cfg = Config()         
w = WorkspaceClient() 


def run_query(query, params=None):
    """Run a SQL query on the warehouse and return the result as a pandas DataFrame."""
    with sql.connect(server_hostname=cfg.host,
                     http_path=f"/sql/1.0/warehouses/{WAREHOUSE_ID}",
                     credentials_provider=lambda: cfg.authenticate) as conn:
        with conn.cursor() as cur:
            cur.execute(query, params or {})
            return cur.fetchall_arrow().to_pandas()


st.title("Team 8 Citi Bike: new station planner")

# existing stations
@st.cache_data(ttl=3600)
def load_stations():
    """All current NYC stations from our feature table"""
    return run_query(f"SELECT * FROM {SCHEMA}.gold_location_features")


stations = load_stations()
name_col = "name" if "name" in stations.columns else "station_id"

m = folium.Map(location=[40.73, -73.97], zoom_start=12, tiles="OpenStreetMap")

for r in stations.itertuples():
    docks = getattr(r, "typical_capacity", None)
    docks_text = f"{int(docks)} docks" if pd.notna(docks) else "docks unknown"
    folium.CircleMarker(
        location=[r.lat, r.lon],
        radius=3,
        color="#2563eb",
        weight=0,
        fill=True,
        fill_opacity=0.6,
        tooltip=f"{getattr(r, name_col)} · {docks_text}",
    ).add_to(m)

st.caption(f"{len(stations):,} existing stations shown in blue. Hover for the station name and dock count.")


# previously scored sites
@st.cache_data(ttl=60)
def load_candidates():
    """Every location already scored by the Job, with its latest ride demand result."""
    query = f"""
        SELECT c.request_id, c.site_name, c.lat, c.lon, c.pred_docks,
               r.pred_monthly_trips
        FROM {SCHEMA}.gold_candidate_predictions AS c
        LEFT JOIN (
            SELECT request_id, pred_monthly_trips
            FROM {SCHEMA}.gold_candidate_ride_demand
            QUALIFY row_number() OVER (PARTITION BY request_id ORDER BY scored_at DESC) = 1
        ) AS r
          ON c.request_id = r.request_id
    """
    try:
        return run_query(query)
    except Exception as e:
        st.warning(f"Could not load previously scored sites: {e}")
        return pd.DataFrame()


candidates = load_candidates()

for r in candidates.itertuples():
    trips = (f"{r.pred_monthly_trips:,.0f} trips/month"
             if pd.notna(r.pred_monthly_trips) else "ride demand not scored")
    label = r.site_name if isinstance(r.site_name, str) and r.site_name else "Scored site"
    folium.Marker(
        location=[r.lat, r.lon],
        icon=folium.Icon(color="orange", icon="star"),
        tooltip=f"{label} · {int(r.pred_docks)} docks · {trips}",
    ).add_to(m)



# select a location and score it
from datetime import timedelta


def score_location(lat, lon, site_name):
    """Start the scoring Job for one location, wait for it, and return the request_id.
    Returns (request_id, errors). Errors lists any task that failed."""
    try:
        waiter = w.jobs.run_now(
            job_id=JOB_ID,
            job_parameters={"lat": str(lat), "lon": str(lon), "site_name": site_name},
        )
    except Exception as e:
        return None, [f"Could not start the scoring job: {e}"]
    run_id = waiter.response.run_id
    try:
        waiter.result(timeout=timedelta(minutes=15))
    except Exception:
        pass                                   

    run = w.jobs.get_run(run_id)
    request_id, errors = None, []
    for task in run.tasks:
        output = w.jobs.get_run_output(task.run_id)
        if output.error:
            errors.append(f"{task.task_key}: {output.error}")
        elif task.task_key == "score_location" and output.notebook_output:
            request_id = output.notebook_output.result
    return request_id, errors


left, right = st.columns([3, 2])

with left:
    clicked = st.session_state.get("clicked")
    if clicked:
        folium.Marker(clicked, icon=folium.Icon(color="red"), tooltip="Selected location").add_to(m)
    map_state = st_folium(m, height=650, use_container_width=True, returned_objects=["last_clicked"])

if map_state and map_state.get("last_clicked"):
    new_point = [round(map_state["last_clicked"]["lat"], 4), round(map_state["last_clicked"]["lng"], 4)]
    if new_point != st.session_state.get("clicked"):
        st.session_state["clicked"] = new_point
        st.rerun()

with right:
    st.subheader("Score a new location")
    clicked = st.session_state.get("clicked")
    if not clicked:
        st.info("Click anywhere on the map to choose a location.")
    else:
        st.write(f"Selected location: **{clicked[0]}, {clicked[1]}**")
        site_name = st.text_input("Site name (optional)")
        if st.button("Score this location", type="primary"):
            with st.status("Scoring... a new location usually takes 1 to 3 minutes.", expanded=True) as status:
                request_id, errors = score_location(clicked[0], clicked[1], site_name)
                for message in errors:
                    st.error(message)
                if request_id:
                    st.session_state["request_id"] = request_id
                    st.session_state.setdefault("site_names", {})[request_id] = site_name
                    load_candidates.clear()     
                    status.update(label=f"Scored: {request_id}",
                                  state="complete" if not errors else "error")
                else:
                    status.update(label="This location could not be scored.", state="error")

# results for a scored location
def load_results(request_id):
    """Read the dock, rebalancing and ride demand results saved for one request_id."""
    params = {"rid": request_id}
    queries = {
        "docks": f"""SELECT site_name, lat, lon, pred_docks, pred_low, pred_high, model_version
                     FROM {SCHEMA}.gold_candidate_predictions
                     WHERE request_id = :rid""",
        "rebalancing": f"""SELECT behavior_label, rebalancing_advice, vote_share, rebalancing_model_version
                           FROM {SCHEMA}.gold_candidate_rebalancing
                           WHERE request_id = :rid
                           ORDER BY scored_at DESC LIMIT 1""",
        "rides": f"""SELECT capacity_used, pred_monthly_trips, pred_low, pred_high,
                            pred_first_year_trips, ride_model_version
                     FROM {SCHEMA}.gold_candidate_ride_demand
                     WHERE request_id = :rid
                     ORDER BY scored_at DESC LIMIT 1""",
    }
    results = {}
    for key, query in queries.items():
        try:
            results[key] = run_query(query, params)
        except Exception:
            results[key] = pd.DataFrame()
    return results


with right:
    st.divider()
    st.subheader("Results")

    choices = list(candidates["request_id"]) if not candidates.empty else []
    current = st.session_state.get("request_id")
    if current and current not in choices:
        choices.insert(0, current)
    names = dict(zip(candidates.get("request_id", []), candidates.get("site_name", [])))
    coords = dict(zip(candidates.get("request_id", []),
                      zip(candidates.get("lat", []), candidates.get("lon", []))))

    def site_label(rid):
        """What the user sees in the dropdown: the site name, with coordinates only when needed."""
        name = names.get(rid) or st.session_state.get("site_names", {}).get(rid) or ""
        lat, lon = coords.get(rid, (None, None))
        if lat is not None:
            where = f"{lat:.4f}, {lon:.4f}"
        else:                                  # just scored, not in the list yet
            where = rid.rsplit("_v", 1)[0].replace("_", ", ")
        if not name:
            return f"Unnamed site ({where})"
        if list(names.values()).count(name) > 1:
            return f"{name} ({where})"
        return name

    if not choices:
        st.info("Score a location to see its results here.")
    else:
        pick = st.selectbox(
            "Show results for",
            choices,
            index=choices.index(current) if current in choices else 0,
            format_func=site_label,
        )
        res = load_results(pick)

        docks = res["docks"]
        if not docks.empty:
            d = docks.iloc[0]
            st.metric("Suggested docks", f"{int(d.pred_docks)}")
            st.caption(f"Likely range {d.pred_low:.0f} to {d.pred_high:.0f} docks")
        else:
            st.warning("No dock result for this location.")

        rides = res["rides"]
        if not rides.empty:
            r = rides.iloc[0]
            st.metric("Predicted trips per month", f"{r.pred_monthly_trips:,.0f}")
            st.caption(f"Likely range {r.pred_low:,.0f} to {r.pred_high:,.0f} · about "
                       f"{r.pred_first_year_trips:,.0f} trips in the first year · "
                       f"based on {int(r.capacity_used)} docks. New stations often start below the estimate.")
        else:
            st.warning("No ride demand result for this location.")

        rebal = res["rebalancing"]
        if not rebal.empty:
            b = rebal.iloc[0]
            st.metric("Rebalancing type", b.behavior_label)
            st.write(b.rebalancing_advice)
            st.caption(f"{b.vote_share:.0%} of similar stations share this type")
        else:
            st.warning("No rebalancing result for this location.")

        st.caption(f"Model versions: docks {docks.iloc[0].model_version if not docks.empty else '-'}, "
                   f"rebalancing {rebal.iloc[0].rebalancing_model_version if not rebal.empty else '-'}, "
                   f"ride demand {rides.iloc[0].ride_model_version if not rides.empty else '-'}")