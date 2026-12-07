const element = (id) => document.getElementById(id);
const form = element("inputs");
const output = element("output");
const caption = element("result-caption");
const weatherButton = element("load-weather");
const liveButton = element("live");
const weatherReceipt = element("weather-receipt");
const estimateButton = element("estimate");
const weatherInputs = [...element("conditions").querySelectorAll("input")];
const labels = {
  calendar: "Calendar only",
  forecast: "With Open-Meteo forecast",
  scenario: "With weather scenario",
};
const number = new Intl.NumberFormat("en-US", { maximumFractionDigits: 1 });
const signedNumber = new Intl.NumberFormat("en-US", { maximumFractionDigits: 1, signDisplay: "exceptZero" });
const localHour = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/New_York", weekday: "short", month: "short", day: "numeric",
  year: "numeric", hour: "numeric", minute: "2-digit", timeZoneName: "short",
});
const scheduledHour = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/New_York", month: "short", day: "numeric",
  hour: "numeric", minute: "2-digit", timeZoneName: "short",
});
let loadedForecast = null;
let selectionVersion = 0;
let scheduledRequest = 0;

function selection() {
  return { station: element("station").value, target: element("date").value + "T" + element("hour").value + ":00" };
}

function message(text, error = false) {
  const status = element("message");
  status.textContent = text;
  status.toggleAttribute("data-error", error);
}

function busy(active) {
  for (const control of [liveButton, weatherButton, estimateButton]) control.disabled = active;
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

function showResults(data) {
  const { estimates } = data;
  const scenario = estimates.scenario ?? estimates.forecast ?? estimates.calendar;
  const reference = estimates.forecast ?? estimates.calendar;
  const difference = scenario - reference;
  const comparison = element("comparison");
  const max = Math.max(...Object.values(estimates));
  caption.textContent = data.station + " · " + localHour.format(new Date(data.target));
  element("estimate-value").textContent = number.format(scenario);
  element("difference").textContent = estimates.scenario === undefined ? "" :
    signedNumber.format(difference) + " departures vs. " +
    (estimates.forecast === undefined ? "the calendar estimate" : "the loaded weather estimate");
  const typicalLabel = data.typical_by_station_only ? "Typical departures for this station" :
    "Typical departures for this station, weekday and hour";
  element("typical").textContent = typicalLabel + " · " + number.format(data.typical);
  comparison.replaceChildren();
  for (const [kind, label] of Object.entries(labels)) {
    if (estimates[kind] === undefined) continue;
    const row = element("comparison-row").content.firstElementChild.cloneNode(true);
    row.dataset.kind = kind;
    row.querySelector("span").textContent = label;
    row.querySelector("strong").textContent = number.format(estimates[kind]);
    row.querySelector(".bar").style.width = (100 * estimates[kind] / max) + "%";
    comparison.append(row);
  }
  output.hidden = false;
}

function showInventory(status) {
  element("inventory").hidden = !status;
  if (!status) return;
  const fresh = status.state === "open" || status.state === "closed";
  element("inventory-counts").textContent = fresh
    ? status.bikes + " bikes available · " + status.docks + " open docks"
    : "Live station status " + (status.state === "stale" ? "is stale" : "is unavailable");
  element("inventory-time").textContent = fresh
    ? (status.state === "closed" ? "Rentals closed · " : "") +
      "Station reported " + localHour.format(new Date(status.reported_at))
    : "";
}

function showScheduled(result, messageText = "No scheduled forecast is available for this station.") {
  const status = element("scheduled-status");
  const stale = result?.status === "stale";
  const forecast = result?.forecast;
  const text = stale ? "Stale · target hour ended" : forecast ? "" : messageText;
  status.textContent = text;
  status.hidden = !text;
  status.toggleAttribute("data-stale", stale);
  element("scheduled-output").hidden = !forecast;
  if (!forecast) return;
  element("scheduled-estimate").textContent = number.format(forecast.predicted_departures);
  element("scheduled-target").textContent = "Target " + scheduledHour.format(new Date(result.target_hour_utc));
  element("scheduled-issue").textContent = "Issued " + scheduledHour.format(new Date(result.issued_at_utc));
  element("scheduled-model").textContent = "Model " + result.model_version +
    (forecast.model_used === "calendar" ? " · Calendar fallback" : "");
}

async function refreshScheduled() {
  const station = element("station").value;
  if (!station) return;
  const request = ++scheduledRequest;
  try {
    const result = await api("/api/scheduled?" + new URLSearchParams({ station }));
    if (request === scheduledRequest) showScheduled(result);
  } catch {
    if (request === scheduledRequest) showScheduled(null);
  }
}

async function refreshLive() {
  refreshScheduled();
  const version = selectionVersion;
  busy(true);
  message("Loading live Citi Bike status and the next-hour forecast…");
  try {
    const result = await api("/api/live?" + new URLSearchParams({ station: element("station").value }));
    if (version !== selectionVersion) return;
    loadedForecast = null;
    weatherReceipt.hidden = true;
    showInventory(result.station_status);
    if (result.station_status.state === "closed") {
      caption.textContent = result.station + " · rentals currently closed";
      output.hidden = true;
    } else {
      element("date").value = result.target.slice(0, 10);
      element("hour").value = result.target.slice(11, 13);
      showResults(result);
    }
    message("");
  } catch (error) {
    if (version === selectionVersion) message(error.message, true);
  } finally {
    busy(false);
  }
}

async function estimate(scenario = null) {
  const version = selectionVersion;
  busy(true);
  message("Calculating departure estimates…");
  try {
    const result = await api("/api/forecast", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ ...selection(), forecast: loadedForecast, scenario }),
    });
    if (version !== selectionVersion) return;
    showInventory(null);
    showResults(result);
    message("");
  } catch (error) {
    if (version === selectionVersion) message(error.message, true);
  } finally {
    busy(false);
  }
}

form.addEventListener("submit", (event) => {
  event.preventDefault();
  estimate(Object.fromEntries(weatherInputs.map((input) => [input.id, input.valueAsNumber])));
});

for (const id of ["station", "date", "hour"]) {
  element(id).addEventListener("change", () => {
    selectionVersion += 1;
    loadedForecast = null;
    weatherReceipt.hidden = true;
    showInventory(null);
    output.hidden = true;
    caption.textContent = "Ready to estimate your selected hour.";
    message("");
    if (id === "station") {
      showScheduled(null, "Loading the saved forecast…");
      refreshScheduled();
    }
  });
}

liveButton.addEventListener("click", refreshLive);

weatherButton.addEventListener("click", async () => {
  if (!element("date").reportValidity()) return;
  const version = selectionVersion;
  const query = new URLSearchParams(selection());
  busy(true);
  message("Loading the weather forecast…");
  try {
    const weather = await api("/api/weather?" + query);
    if (version !== selectionVersion) return;
    loadedForecast = weather.weather;
    for (const input of weatherInputs) input.value = loadedForecast[input.id];
    weatherReceipt.textContent = "Received " + localHour.format(new Date(weather.received_at));
    weatherReceipt.hidden = false;
    await estimate();
  } catch (error) {
    if (version === selectionVersion) message(error.message, true);
  } finally {
    busy(false);
  }
});

async function initialize() {
  try {
    const data = await api("/api/stations");
    for (const station of data.stations) {
      element("station").add(new Option(station.station_name, station.station_id));
    }
    for (let hour = 0; hour < 24; hour += 1) {
      element("hour").add(new Option((hour % 12 || 12) + ":00 " + (hour < 12 ? "AM" : "PM"),
        String(hour).padStart(2, "0")));
    }
    element("date").value = data.suggested_target.slice(0, 10);
    element("hour").value = data.suggested_target.slice(11, 13);
    element("selection").disabled = false;
    element("conditions").disabled = false;
    await refreshLive();
  } catch (error) {
    message(error.message, true);
    showScheduled(null);
  }
}

initialize();
window.setInterval(() => {
  if (!document.hidden) refreshScheduled();
}, 60_000);
