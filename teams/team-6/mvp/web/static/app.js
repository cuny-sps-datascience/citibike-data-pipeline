"use strict";
/* Station Demand frontend. Talks to the same four endpoints as before:
   /api/stations, /api/live, /api/weather, /api/forecast.
   If the server also has /api/scheduled (the saved hourly batch), its latest forecast is shown;
   if it does not, that card stays hidden.
   Station coordinates come from /assets/stations-geo.json (built from the model bundle's
   stations.parquet). Live counts for the map come straight from the Citi Bike GBFS feed,
   matched by short station ID the same way scripts/live_bike.py does on the server.
   The selected station refreshes every few minutes and rolls forward when the hour changes. */

const $ = (id) => document.getElementById(id);
const NY = "America/New_York";
const HOURS = 8;
const GBFS_STATUS = "https://gbfs.lyft.com/gbfs/1.1/bkn/en/station_status.json";
const GBFS_INFO = "https://gbfs.lyft.com/gbfs/1.1/bkn/en/station_information.json";
const LIVE_REFRESH_MS = 5 * 60_000;     // next-hour estimate and the station's bikes and docks
const FEED_IDS_MAX_AGE_MS = 15 * 60_000; // station_information changes rarely
const SVG_NS = "http://www.w3.org/2000/svg";
const one = new Intl.NumberFormat("en-US", { minimumFractionDigits: 1, maximumFractionDigits: 1 });
const signed = new Intl.NumberFormat("en-US", { minimumFractionDigits: 1, maximumFractionDigits: 1, signDisplay: "exceptZero" });
const clockFmt = new Intl.DateTimeFormat("en-US", { timeZone: NY, hour: "numeric", minute: "2-digit" });
const topFmt = new Intl.DateTimeFormat("en-US", { timeZone: NY, weekday: "short", hour: "numeric", minute: "2-digit", timeZoneName: "short" });
const dayFmt = new Intl.DateTimeFormat("en-US", { timeZone: "UTC", weekday: "short", month: "short", day: "numeric" });
const stampFmt = new Intl.DateTimeFormat("en-US", { timeZone: NY, month: "short", day: "numeric", hour: "numeric", minute: "2-digit" });
const wallFmt = new Intl.DateTimeFormat("en-CA", { timeZone: NY, year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", hourCycle: "h23" });

const state = {
  stations: [], byId: new Map(), hours: [], selected: null, hour: 0, version: 0,
  live: null, outlook: [], weather: new Map(), scenario: null, scenarioTimer: null,
  gbfs: new Map(), feedIds: new Map(), feedIdsAt: 0, notInFeed: new Set(),
  map: null, markers: new Map(), scheduledOff: false, loadedHour: 0,
};

/* ------------------------------------------------------------------ helpers */
function el(tag, cls, text) {
  const node = document.createElement(tag);
  if (cls) node.className = cls;
  if (text != null) node.textContent = text;
  return node;
}
function icon(name) {
  const svg = document.createElementNS(SVG_NS, "svg");
  svg.setAttribute("class", "ic");
  svg.setAttribute("aria-hidden", "true");
  const use = document.createElementNS(SVG_NS, "use");
  use.setAttribute("href", "#i-" + name);
  svg.append(use);
  return svg;
}
async function api(path, options) {
  const response = await fetch(path, options);
  if (!response.headers.get("content-type")?.includes("application/json")) {
    throw new Error("The forecast service returned an unexpected response.");
  }
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || "The forecast request failed.");
  return data;
}
const post = (body) => ({ method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });

/* A New York wall-clock hour is usable only if it happens exactly once. The spring-forward
   hour never happens and the fall-back hour happens twice; the server rejects both. */
function wallKey(date) {
  const p = Object.fromEntries(wallFmt.formatToParts(date).map((x) => [x.type, x.value]));
  return `${p.year}-${p.month}-${p.day}T${p.hour}:00`;
}
function happensOnce(target) {
  const [y, m, d] = target.slice(0, 10).split("-").map(Number);
  const naive = Date.UTC(y, m - 1, d, Number(target.slice(11, 13)));
  // New York is UTC-4 or UTC-5, so those are the only two instants that can carry this label.
  return [4, 5].filter((offset) => wallKey(new Date(naive + offset * 3_600_000)) === target).length === 1;
}

/* New York wall-clock hours, starting from the server's suggested next hour,
   skipping any hour that daylight-saving time removes or repeats. */
function buildHours(first, count) {
  const [y, m, d] = first.slice(0, 10).split("-").map(Number);
  const h0 = Number(first.slice(11, 13));
  const hours = [];
  for (let i = 0; hours.length < count && i < count + 4; i++) {
    const t = new Date(Date.UTC(y, m - 1, d, h0 + i));
    const target = t.toISOString().slice(0, 13) + ":00";
    if (!happensOnce(target)) continue;
    const hour = t.getUTCHours();
    hours.push({
      target,
      hour,
      label: (hour % 12 || 12) + (hour < 12 ? " AM" : " PM"),
      day: dayFmt.format(t),
      isDay: hour >= 7 && hour < 17,
    });
  }
  return hours;
}
function hourRange(hour) {
  const a = hour % 12 || 12, b = (hour + 1) % 12 || 12;
  const pa = hour < 12 ? "AM" : "PM", pb = (hour + 1) % 24 < 12 ? "AM" : "PM";
  return pa === pb ? `${a}–${b} ${pb}` : `${a} ${pa}–${b} ${pb}`;
}
function weatherKind(w, isDay) {
  if (!w) return { icon: null, text: "No forecast" };
  if (w.forecast_snowfall_in >= 0.02) return { icon: "snow", text: "Snow" };
  if (w.forecast_precipitation_in >= 0.1) return { icon: "rain", text: "Rain" };
  if (w.forecast_precipitation_in >= 0.005) return { icon: "drizzle", text: "Light rain" };
  if (w.forecast_wind_speed_mph >= 20) return { icon: "wind", text: "Windy" };
  return { icon: isDay ? "sun" : "moon", text: "Dry" };
}
const estimateOf = (h) => (h.estimates ? (h.estimates.forecast ?? h.estimates.calendar) : null);

/* ---------------------------------------------------------------------- map */
/* Circles shrink when zoomed out so a tight cluster of stations stays readable. */
function markerScale() {
  const zoom = state.map ? state.map.getZoom() : 15;
  return Math.max(0.5, Math.min(1.3, 0.55 + (zoom - 13) * 0.25));
}
function markerStyle(s) {
  const live = state.gbfs.get(s.id);
  const selected = s.id === state.selected;
  const missing = state.notInFeed.has(s.id);
  const bikes = live ? live.bikes : null;
  return {
    radius: Math.max(4, (bikes == null ? 7 : Math.max(6, Math.min(17, 5 + Math.sqrt(bikes) * 1.9))) * markerScale()),
    color: selected ? "#ffffff" : missing ? "#c58b3c" : bikes === 0 ? "#8191a5" : bikes == null ? "#5c6c81" : "#0b1017",
    weight: selected ? 3 : 2,
    dashArray: missing ? "3 3" : null,
    fillColor: bikes == null ? "#5c6c81" : "#338ced",
    fillOpacity: missing || bikes === 0 ? 0 : bikes == null ? 0.6 : 0.92,
  };
}
function tooltipFor(s) {
  const box = el("div");
  box.append(el("b", null, s.name));
  const live = state.gbfs.get(s.id);
  box.append(el("span", null, live ? `${live.bikes} bikes · ${live.docks} open docks`
    : state.notInFeed.has(s.id) ? "Not in the live Citi Bike feed right now" : "Live count unavailable"));
  return box;
}
function initMap() {
  const points = state.stations.filter((s) => Number.isFinite(s.lat) && Number.isFinite(s.lon));
  if (!window.L || !points.length) {
    $("map-updated").textContent = "The map could not load. Use the station list on the right.";
    return;
  }
  const map = L.map("map", { zoomSnap: 0.25 });
  // Standard OpenStreetMap tiles (no API key), darkened with a CSS filter on the tile pane.
  L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
    maxZoom: 19,
    attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors',
  }).addTo(map);
  map.fitBounds(L.latLngBounds(points.map((s) => [s.lat, s.lon])), { padding: [28, 28] });
  state.map = map;
  map.on("zoomend", refreshMarkers);
  for (const s of points) {
    const marker = L.circleMarker([s.lat, s.lon], markerStyle(s)).addTo(map);
    marker.bindTooltip(() => tooltipFor(s), { className: "tt", direction: "top", offset: [0, -6] });
    marker.on("click", () => selectStation(s.id));
    state.markers.set(s.id, marker);
  }
  state.map = map;
}
function refreshMarkers() {
  for (const s of state.stations) {
    const marker = state.markers.get(s.id);
    if (!marker) continue;
    const style = markerStyle(s);
    marker.setStyle(style);
    marker.setRadius(style.radius);
  }
  state.markers.get(state.selected)?.bringToFront();
}
/* Short station ID (the trip-file ID the model uses) -> live feed station_id.
   Same rule as station_ids() in scripts/live_bike.py: keep a pair only when both are unique. */
async function refreshFeedIds() {
  if (state.feedIds.size && Date.now() - state.feedIdsAt < FEED_IDS_MAX_AGE_MS) return;
  const info = await fetch(GBFS_INFO, { cache: "no-store" }).then((r) => r.json());
  const stations = info.data.stations.filter((x) => x.short_name);
  const tally = (key) => stations.reduce((m, x) => m.set(key(x), (m.get(key(x)) || 0) + 1), new Map());
  const shorts = tally((x) => String(x.short_name)), ids = tally((x) => x.station_id);
  state.feedIds = new Map(stations
    .filter((x) => shorts.get(String(x.short_name)) === 1 && ids.get(x.station_id) === 1)
    .map((x) => [String(x.short_name), x.station_id]));
  state.feedIdsAt = Date.now();
}
async function refreshGbfs() {
  try {
    // If station_information can't load, fall back to the IDs stored in the bundle.
    await refreshFeedIds().catch(() => {});
    const feed = await fetch(GBFS_STATUS, { cache: "no-store" }).then((r) => r.json());
    const rows = new Map(feed.data.stations.map((x) => [x.station_id, x]));
    const gbfs = new Map(), notInFeed = new Set();
    for (const s of state.stations) {
      const feedId = state.feedIds.size ? state.feedIds.get(s.id) : s.uuid;
      const x = feedId && rows.get(feedId);
      if (x) gbfs.set(s.id, { bikes: x.num_bikes_available, ebikes: x.num_ebikes_available ?? 0, docks: x.num_docks_available });
      else notInFeed.add(s.id);
    }
    state.gbfs = gbfs;
    state.notInFeed = notInFeed;
    const missing = notInFeed.size ? ` · ${notInFeed.size} ${notInFeed.size === 1 ? "station is" : "stations are"} not in the live feed` : "";
    $("map-updated").textContent = "Live counts updated " + clockFmt.format(new Date(feed.last_updated * 1000)) + missing;
  } catch {
    $("map-updated").textContent = "Live map counts are unavailable right now.";
  }
  $("legend-missing").hidden = !state.notInFeed.size;
  refreshMarkers();
  renderChips();
}

/* ------------------------------------------------------------------- render */
function chip(iconName, strong, text, cls) {
  const node = el("span", "chip" + (cls ? " " + cls : ""));
  if (iconName) node.append(icon(iconName));
  if (strong != null) node.append(el("b", null, strong));
  if (text) node.append(document.createTextNode(text));
  return node;
}
function renderChips() {
  const box = $("chips");
  const s = state.byId.get(state.selected);
  if (!s) return;
  const status = state.live?.station_status;
  const feed = state.gbfs.get(s.id);
  box.replaceChildren();
  if (status && (status.state === "open" || status.state === "closed")) {
    box.append(chip("bike", status.bikes, status.bikes === 1 ? "bike" : "bikes"));
    if (feed && feed.ebikes > 0) box.append(chip("bolt", feed.ebikes, feed.ebikes === 1 ? "e-bike" : "e-bikes"));
    box.append(chip("dock", status.docks, status.docks === 1 ? "open dock" : "open docks"));
    if (status.state === "closed") box.append(chip(null, null, "Rentals closed", "warn"));
    box.append(chip(null, null, "Reported " + clockFmt.format(new Date(status.reported_at)), "quiet"));
  } else if (status) {
    box.append(chip(null, null, status.state === "stale" ? "Live station status is stale"
      : state.notInFeed.has(s.id) ? "Not in the live Citi Bike feed right now" : "Live station status is unavailable", "warn"));
  } else if (feed) {
    box.append(chip("bike", feed.bikes, feed.bikes === 1 ? "bike" : "bikes"));
    box.append(chip("dock", feed.docks, feed.docks === 1 ? "open dock" : "open docks"));
  } else {
    box.append(chip(null, null, "Loading live status…", "quiet"));
  }
}
function renderNow() {
  const live = state.live, msg = $("now-msg");
  msg.hidden = true;
  $("now-label").textContent = "Next hour";
  if (!live) {
    $("now-value").textContent = "–"; $("now-typical").textContent = "–"; $("now-basis").textContent = "Loading…";
    return;
  }
  if (live.error || !live.estimates || Object.keys(live.estimates).length === 0) {
    $("now-value").textContent = "–"; $("now-typical").textContent = "–"; $("now-basis").textContent = "–";
    msg.textContent = live.error || "Rentals are closed at this station right now, so there is no forecast.";
    msg.hidden = false;
    return;
  }
  const value = live.estimates.forecast ?? live.estimates.calendar;
  const hour = Number(live.target.slice(11, 13));
  $("now-label").textContent = "Next hour · " + hourRange(hour);
  $("now-value").textContent = one.format(value);
  $("now-typical").textContent = one.format(live.typical);
  $("now-basis").textContent = live.model_used === "both" ? "Calendar + forecast weather" : "Calendar only";
  if (live.model_used !== "both") {
    msg.textContent = "No fresh weather forecast was available, so this estimate uses the calendar model.";
    msg.hidden = false;
  }
  if (live.model_version) $("model-line").textContent = `Model: ${live.model === "lightgbm" ? "LightGBM" : live.model} · release ${live.model_version}`;
}
function renderStrip() {
  const strip = $("strip");
  const hadFocus = strip.contains(document.activeElement);
  const ready = state.outlook.filter((h) => h.status === "ready");
  const max = Math.max(1, ...ready.map((h) => Math.max(estimateOf(h) ?? 0, h.typical ?? 0)));
  const peak = ready.reduce((best, h) => ((estimateOf(h) ?? -1) > (estimateOf(best) ?? -1) ? h : best), ready[0]);
  strip.replaceChildren(...state.outlook.map((h, i) => {
    const button = el("button", "hr" + (h.status === "ready" ? "" : " " + h.status));
    button.type = "button";
    button.setAttribute("aria-pressed", String(i === state.hour));
    const wxBox = el("span", "wx-ic");
    const kind = weatherKind(h.weather, h.isDay);
    if (h.status === "ready" && kind.icon) wxBox.append(icon(kind.icon));
    button.append(wxBox);
    button.append(el("span", "t", h.status === "ready" && h.weather ? Math.round(h.weather.forecast_temperature_f) + "°" : " "));
    const col = el("span", "col");
    const bar = el("span", "bar");
    const value = estimateOf(h);
    if (h.status === "ready" && value != null) {
      bar.style.height = Math.max(2, (value / max) * 100) + "%";
      const tick = el("span", "tick");
      tick.style.bottom = `calc(${(h.typical / max) * 100}% - 1px)`;
      col.append(bar, tick);
    } else {
      col.append(bar);
    }
    button.append(col);
    button.append(el("span", "v", h.status === "ready" && value != null && (i === state.hour || h === peak) ? one.format(value) : " "));
    button.append(el("span", "h", h.label));
    button.setAttribute("aria-label", h.status === "ready"
      ? `${h.label}: ${value == null ? "no estimate" : one.format(value) + " departures"}, typical ${one.format(h.typical)}, ${kind.text}`
      : `${h.label}: ${h.status === "failed" ? "unavailable" : "loading"}`);
    button.title = h.status === "ready" && value != null
      ? `${h.label} · ${one.format(value)} departures · typical ${one.format(h.typical)} · ${kind.text}` : h.label;
    button.addEventListener("click", () => selectHour(i));
    return button;
  }));
  if (hadFocus) strip.children[state.hour]?.focus();
}
function barRow(kind, label, value, max) {
  const row = el("div", "brow");
  const head = el("div", "blabel");
  head.append(el("span", null, label), el("b", null, one.format(value)));
  const track = el("div", "btrack");
  const fill = el("div", "bfill " + kind);
  fill.style.width = Math.max(0.5, (value / max) * 100) + "%";
  track.append(fill);
  row.append(head, track);
  return row;
}
function renderDetail() {
  const h = state.outlook[state.hour];
  const wx = $("detail-wx"), bars = $("detail-bars");
  wx.replaceChildren(); bars.replaceChildren();
  if (!h) return;
  $("detail-title").textContent = `${h.day} · ${hourRange(h.hour)}`;
  $("whatif-hint").textContent = "for " + h.label;
  if (h.status === "loading") { wx.append(chip(null, null, "Loading this hour…", "quiet")); return; }
  if (h.status === "failed") { wx.append(chip(null, null, h.error || "This hour is unavailable.", "warn")); return; }
  const w = h.weather;
  if (w) {
    const kind = weatherKind(w, h.isDay);
    wx.append(chip(kind.icon, null, kind.text));
    wx.append(chip(null, Math.round(w.forecast_temperature_f) + "°F"));
    wx.append(chip("wind", Math.round(w.forecast_wind_speed_mph), "mph wind"));
    if (w.forecast_snowfall_in >= 0.005) wx.append(chip("snow", w.forecast_snowfall_in.toFixed(2), "in snow"));
    wx.append(chip("drizzle", w.forecast_precipitation_in.toFixed(2), "in precipitation"));
  } else {
    wx.append(chip(null, null, "No weather forecast for this hour. Showing the calendar estimate.", "warn"));
  }
  const e = h.estimates;
  const scenario = state.scenario && state.scenario.value != null ? state.scenario.value : null;
  const max = Math.max(1, h.typical, e.calendar ?? 0, e.forecast ?? 0, scenario ?? 0);
  if (e.forecast != null) bars.append(barRow("forecast", "With forecast weather", e.forecast, max));
  if (scenario != null) bars.append(barRow("scenario", "With your weather", scenario, max));
  bars.append(barRow("calendar", "Calendar only", e.calendar, max));
  bars.append(barRow("typical", h.typicalStationOnly ? "Typical for this station" : "Typical for this station, weekday and hour", h.typical, max));
  if (scenario != null) {
    const base = e.forecast ?? e.calendar;
    const line = el("p", "delta");
    line.append(el("b", null, signed.format(scenario - base)), document.createTextNode(` departures vs ${e.forecast != null ? "the forecast weather" : "the calendar estimate"}`));
    bars.append(line);
  } else if (state.scenario?.error) {
    bars.append(el("p", "delta", state.scenario.error));
  }
}

/* ------------------------------------------------------------------ scenario */
function showSliderValues() {
  $("o-temp").textContent = $("s-temp").value + "°F";
  $("o-wind").textContent = $("s-wind").value + " mph";
  $("o-rain").textContent = Number($("s-rain").value).toFixed(2) + " in";
  $("o-snow").textContent = Number($("s-snow").value).toFixed(2) + " in";
}
function syncSliders() {
  const w = state.outlook[state.hour]?.weather;
  const clamp = (v, lo, hi) => Math.max(lo, Math.min(hi, v));
  $("s-temp").value = w ? clamp(Math.round(w.forecast_temperature_f), 0, 100) : 60;
  $("s-wind").value = w ? clamp(Math.round(w.forecast_wind_speed_mph), 0, 40) : 8;
  $("s-rain").value = w ? clamp(w.forecast_rain_in, 0, 0.5) : 0;
  $("s-snow").value = w ? clamp(w.forecast_snowfall_in, 0, 2) : 0;
  state.scenario = null;
  showSliderValues();
}
async function runScenario() {
  const version = state.version, index = state.hour, h = state.outlook[index];
  if (!h || h.status !== "ready") return;
  const rain = Number($("s-rain").value), snow = Number($("s-snow").value);
  const scenario = {
    forecast_temperature_f: Number($("s-temp").value),
    forecast_wind_speed_mph: Number($("s-wind").value),
    forecast_rain_in: rain,
    forecast_snowfall_in: snow,
    forecast_precipitation_in: Number((rain + snow / 7).toFixed(3)),
  };
  let result;
  try {
    const data = await api("/api/forecast", post({ station: state.selected, target: h.target, forecast: h.weather, scenario }));
    result = { value: data.estimates.scenario };
  } catch (error) {
    result = { error: error.message };
  }
  if (version !== state.version || index !== state.hour) return;
  state.scenario = result;
  renderDetail();
}
for (const id of ["s-temp", "s-wind", "s-rain", "s-snow"]) {
  $(id).addEventListener("input", () => {
    showSliderValues();
    clearTimeout(state.scenarioTimer);
    state.scenarioTimer = setTimeout(runScenario, 220);
  });
}
$("reset").addEventListener("click", () => { clearTimeout(state.scenarioTimer); syncSliders(); renderDetail(); });

/* ------------------------------------------------------------------- loading */
async function loadLive(version, { background = false } = {}) {
  let live;
  try {
    live = await api("/api/live?" + new URLSearchParams({ station: state.selected }));
  } catch (error) {
    live = { error: error.message };
  }
  if (version !== state.version) return;
  if (background && live.error && state.live && !state.live.error) return;  // keep the last good estimate
  state.live = live;
  renderNow();
  renderChips();
}
async function loadOutlook(version) {
  const s = state.byId.get(state.selected);
  const outlook = state.outlook;
  const run = async (i) => {
    const h = outlook[i];
    try {
      const key = (s.cls ?? s.id) + "|" + h.target;
      let pending = state.weather.get(key);
      if (!pending) {
        pending = api("/api/weather?" + new URLSearchParams({ station: s.id, target: h.target })).then((r) => r.weather);
        state.weather.set(key, pending);
        pending.catch(() => state.weather.delete(key));
      }
      let weather = null;
      try { weather = await pending; } catch { weather = null; }
      const data = await api("/api/forecast", post({ station: s.id, target: h.target, forecast: weather }));
      Object.assign(h, { status: "ready", weather, estimates: data.estimates, typical: data.typical, typicalStationOnly: data.typical_by_station_only });
    } catch (error) {
      Object.assign(h, { status: "failed", error: error.message });
    }
    if (version !== state.version) return;
    renderStrip();
    if (i === state.hour) { syncSliders(); renderDetail(); }
  };
  let next = 0;
  const worker = async () => { while (next < outlook.length && version === state.version) await run(next++); };
  await Promise.all([worker(), worker(), worker()]);
}
/* The saved forecast from the scheduled hourly run, when the server publishes one. */
function renderScheduled(result) {
  const forecast = result?.forecast;
  $("sched").hidden = !forecast;
  if (!forecast) return;
  const stale = result.status === "stale";
  const flag = $("sched-flag");
  flag.textContent = stale ? "Stale · target hour ended" : "";
  flag.classList.toggle("stale", stale);
  $("sched-value").textContent = one.format(forecast.predicted_departures);
  $("sched-target").textContent = "Departures, hour starting " + stampFmt.format(new Date(result.target_hour_utc));
  $("sched-meta").textContent = "Issued " + stampFmt.format(new Date(result.issued_at_utc)) +
    " · release " + result.model_version + (forecast.model_used === "calendar" ? " · calendar fallback" : "");
}
async function loadScheduled(version) {
  if (state.scheduledOff || !state.selected) return;
  let result = null;
  try {
    const response = await fetch("/api/scheduled?" + new URLSearchParams({ station: state.selected }), { cache: "no-store" });
    if (response.status === 404) state.scheduledOff = true;   // this server has no saved-forecast feed
    else if (response.ok) result = await response.json();
  } catch {
    result = null;
  }
  if (version === state.version) renderScheduled(result);
}
/* When the hour changes, ask the server for the new next hour and rebuild the outlook
   for the selected station, keeping the selected hour if it is still in range. */
async function rollHours() {
  const hourNow = Math.floor(Date.now() / 3_600_000);
  let data;
  try { data = await api("/api/stations"); } catch { return; }  // try again next minute
  state.loadedHour = hourNow;
  if (!state.selected || data.suggested_target === state.hours[0]?.target) return;
  const kept = state.outlook[state.hour]?.target;
  state.hours = buildHours(data.suggested_target, HOURS);
  state.weather.clear();
  state.version += 1;
  state.outlook = state.hours.map((h) => ({ ...h, status: "loading" }));
  state.hour = Math.max(0, state.outlook.findIndex((h) => h.target === kept));
  state.scenario = null;
  clearTimeout(state.scenarioTimer);
  syncSliders();
  renderStrip(); renderDetail();
  loadLive(state.version, { background: true });
  loadOutlook(state.version);
  loadScheduled(state.version);
}
function refreshSelected() {
  if (document.hidden || !state.selected) return;
  if (Math.floor(Date.now() / 3_600_000) !== state.loadedHour) rollHours();
  else loadLive(state.version, { background: true });
}
function selectHour(i) {
  if (i === state.hour) return;
  state.hour = i;
  clearTimeout(state.scenarioTimer);
  syncSliders();
  renderStrip();
  renderDetail();
}
function selectStation(id) {
  const s = state.byId.get(id);
  if (!s || id === state.selected) return;
  state.selected = id;
  state.version += 1;
  state.live = null;
  state.hour = 0;
  state.scenario = null;
  clearTimeout(state.scenarioTimer);
  state.outlook = state.hours.map((h) => ({ ...h, status: "loading" }));
  $("station").value = id;
  history.replaceState(null, "", "#" + encodeURIComponent(id));
  document.title = s.name + " · Station Demand";
  refreshMarkers();
  if (state.map && Number.isFinite(s.lat) && !state.map.getBounds().pad(-0.12).contains([s.lat, s.lon])) {
    state.map.panTo([s.lat, s.lon]);
  }
  syncSliders();
  renderChips(); renderNow(); renderStrip(); renderDetail();
  renderScheduled(null);
  loadLive(state.version);
  loadOutlook(state.version);
  loadScheduled(state.version);
}

/* ---------------------------------------------------------------------- init */
function tickClock() { $("clock").textContent = topFmt.format(new Date()); }
async function init() {
  tickClock();
  setInterval(tickClock, 30000);
  let data, geo;
  try {
    [data, geo] = await Promise.all([
      api("/api/stations"),
      fetch("/assets/stations-geo.json?v=5").then((r) => (r.ok ? r.json() : [])).catch(() => []),
    ]);
  } catch (error) {
    $("station").replaceChildren(new Option("Stations could not load"));
    $("now-msg").textContent = error.message;
    $("now-msg").hidden = false;
    return;
  }
  const places = new Map(geo.map((g) => [g.id, g]));
  state.stations = data.stations.map((s) => ({ ...(places.get(s.station_id) || {}), id: s.station_id, name: s.station_name }));
  state.byId = new Map(state.stations.map((s) => [s.id, s]));
  state.hours = buildHours(data.suggested_target, HOURS);
  const select = $("station");
  select.replaceChildren(...state.stations.map((s) => new Option(s.name, s.id)));
  select.disabled = false;
  select.addEventListener("change", () => selectStation(select.value));
  initMap();
  refreshGbfs();
  setInterval(refreshGbfs, 60000);
  setInterval(() => { if (!document.hidden) loadScheduled(state.version); }, 60000);
  state.loadedHour = Math.floor(Date.now() / 3_600_000);
  let lastLive = Date.now();
  setInterval(() => {
    // Every minute: roll forward at the top of the hour, otherwise refresh every few minutes.
    if (Math.floor(Date.now() / 3_600_000) !== state.loadedHour || Date.now() - lastLive >= LIVE_REFRESH_MS) {
      lastLive = Date.now();
      refreshSelected();
    }
  }, 60_000);
  document.addEventListener("visibilitychange", () => {
    if (!document.hidden) { lastLive = Date.now(); refreshSelected(); refreshGbfs(); }
  });
  const fromHash = () => decodeURIComponent(location.hash.slice(1));
  const preferred = state.stations.find((s) => s.name === "Fulton St & William St") || state.stations[0];
  selectStation(state.byId.has(fromHash()) ? fromHash() : preferred.id);
  window.addEventListener("hashchange", () => selectStation(fromHash()));
}
init();
