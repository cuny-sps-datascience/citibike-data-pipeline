"""Normalize live MTA alerts with the capstone notebook's alert classification rules."""

import re
from datetime import datetime, timezone

# Rules from notebooks/03_mta_disruptions_measured_v3_1.ipynb in nyc-mobility-digital-twin.
STATUS_TO_EFFECT = {
    "severe-delays": "severe_delay", "part-suspended": "partial_suspension", "suspended": "full_suspension",
    "cancellations": "cancellation", "stops-skipped": "stop_skipping", "reroute": "reroute",
    "express-to-local": "express_to_local", "boarding-change": "boarding_change",
}
KNOWN_STATUS_COMPONENTS = set(STATUS_TO_EFFECT) | {"delays", "information-outage", "special-notice", "station-notice"}
# Ordered by severity: used to pick one primary effect
EFFECT_ORDER = ["full_suspension", "partial_suspension", "reroute", "stop_skipping", "severe_delay",
                "express_to_local", "boarding_change", "cancellation"]
EPISODE_EFFECTS = {"severe_delay", "partial_suspension", "full_suspension", "stop_skipping", "reroute"}

ALTERNATIVE_SERVICE_SENTENCE = re.compile(
    r"^\s*(?:for service|consider|take |use |transfer|travel alternatives?|see a station agent|view trains)", re.I)


def incident_text(header, description):
    """Alert text without standing reminders or travel advice."""
    text = "\n".join(v for v in (header, description) if v is not None)
    text = re.split(r"\breminders?\s*:", text, flags=re.I)[0]
    pieces = [p.strip() for p in re.split(r"\n+|(?<=[.!?])\s+", text)]
    return " ".join(p for p in pieces if p and not ALTERNATIVE_SERVICE_SENTENCE.match(p))

def detect_effects(status_label, header, description):
    """Structured status effects, plus severe delays stated in the incident's own text."""
    found = {STATUS_TO_EFFECT[c.strip()] for c in str(status_label).split("|") if c.strip() in STATUS_TO_EFFECT}
    if re.search(r"\bsevere delays?\b", incident_text(header, description), re.I):
        found.add("severe_delay")
    return tuple(e for e in EFFECT_ORDER if e in found)

CAUSE_ELIGIBILITY = {
    "signal_problem": "main", "switch_problem": "main", "power_problem": "main", "track_condition": "main",
    "train_mechanical_problem": "main", "door_problem": "main", "debris_or_obstruction": "main",
    "work_equipment": "main", "staffing_or_crew": "main", "cleaning": "main",
    "medical_emergency": "main", "urgent_track_work": "main",
    "police_activity": "robustness", "person_on_tracks": "robustness", "tree_or_vegetation": "robustness",
    "fire_or_smoke": "robustness", "water_condition": "robustness", "unknown": "robustness",
    "weather": "excluded", "planned_maintenance": "excluded", "track_work": "excluded", "special_event": "excluded",
}

# Ordered by priority: specific causes before broad ones. All matches are recorded.
CAUSE_PATTERNS = [
    ("signal_problem", r"\bsignal (?:problem|malfunction|issue)|\bsignal(?:ing)? system\b"),
    ("switch_problem", r"\bswitch (?:problem|malfunction|issue)|\bunable to move (?:a |the )?switch(?:es)?\b"),
    ("power_problem", r"\b(?:power|electrical) (?:problem|issue|outage)|\bloss (?:of|a) (?:third[- ]rail )?power\b|\bthird[- ]rail power\b|\blighting\b"),
    ("track_condition", r"\b(?:track|rail) (?:condition|problem|defect|repair)|\bbroken rail"),
    ("special_event", r"\bparade\b|\bmarathon\b|\bcelebration\b|\bspecial event\b|\bchampionship\b"
                      r"|\bceremony\b|\bdemonstration\b|\bprotest\b"),
    ("urgent_track_work", r"\b(?:urgent|emergency) (?:track |rail |station )?(?:maintenance|repairs?|work)\b"),
    ("water_condition", r"\bwater main\b|\bwater condition\b|\bwater (?:from|on) the tracks\b"),
    ("fire_or_smoke", r"\bFDNY\b|\bfire\b|\bsmoke\b"),
    ("medical_emergency", r"\bEMS\b|\bmedical\b|\bsick (?:customer|person)"),
    ("person_on_tracks", r"\b(?:person|someone|customer)\b[^.]*\btracks?\b|\bunauthorized person"
                         r"|\bstruck by a train\b|\b(?:person|someone|customer) (?:was |who was )?struck\b"),
    ("police_activity", r"\bNYPD\b|\bpolice\b|\binvestigation\b|\bdisruptive\b|\bdisorderly\b|\bunruly\b"),
    ("train_mechanical_problem", r"\bmechanical\b|\bbrakes?\b|\bbraking\b|\bunable to move (?:a |the )?trains?\b"
                                 r"|\bremov(?:e|ing) (?:a|the) train (?:from service|car)\b"
                                 r"|\bstalled train\b|\btrain (?:that|which) (?:needs|needed) (?:maintenance|repairs?)\b"),
    ("door_problem", r"\bdoor (?:problem|malfunction|issue)"),
    ("debris_or_obstruction", r"\bdebris\b|\bobstruction\b"),
    ("weather", r"\b(?:weather|flooding|snow|ice|storm|heat)\b"),
    ("tree_or_vegetation", r"\btrees?\b|\bbranch(?:es)?\b"),
    ("work_equipment", r"\bwork (?:train|equipment)\b"),
    ("staffing_or_crew", r"\b(?:crew|staffing|operator availability)\b"),
    ("cleaning", r"\bclean(?:ed|ing)?\b"),
    ("planned_maintenance", r"\bplanned work\b|\bscheduled (?:work|maintenance)\b"),
    ("track_work", r"\brail replacements?\b|\breplac(?:e|es|ing) (?:a |the )?rails?\b|\btrack (?:maintenance|work)\b"
                   r"|\bconstruction\b|\bperform(?:ing)? (?:track|rail)\b|\b(?:signal|switch) maintenance\b|\bdrop(?:ping)? rails?\b"),
]

SUBWAY_ALERTS_URL = (
    "https://api-endpoint.mta.info/Dataservice/"
    "mtagtfsfeeds/camsys%2Fsubway-alerts.json"
)


def _english_text(alert, field):
    translations = alert.get(field, {}).get("translation", [])
    return next(
        (item["text"] for item in translations if item.get("language") in (None, "", "en")),
        None,
    )


def _live_status_label(raw_type):
    if not raw_type:
        return None
    components = []
    for value in raw_type.split("|"):
        value = value.strip().lower()
        # Keep the original type on the row, including any planned-work prefix.
        value = re.sub(r"^planned\s*-\s*", "", value)
        if value:
            components.append(re.sub(r"\s+", "-", value))
    return "|".join(components) or None


def normalize_live_alerts(payload, fetched_at_utc):
    """Return one row per published alert, with capstone effect labels."""
    if fetched_at_utc.utcoffset() is None:
        raise ValueError("fetched_at_utc must include a timezone")
    fetched_at_utc = fetched_at_utc.astimezone(timezone.utc)
    snapshot_seconds = fetched_at_utc.timestamp()
    header = payload["header"]
    if header["gtfs_realtime_version"] not in {"1.0", "2.0"}:
        raise ValueError("Unexpected GTFS-Realtime version")
    if header.get("incrementality", "FULL_DATASET") != "FULL_DATASET":
        raise ValueError("Expected a full MTA alert snapshot")
    feed_timestamp = header.get("timestamp")
    feed_timestamp_utc = (
        datetime.fromtimestamp(int(feed_timestamp), timezone.utc)
        if feed_timestamp is not None else None
    )

    rows = []
    for entity in payload.get("entity", []):
        alert = entity.get("alert")
        if alert is None or entity.get("is_deleted"):
            continue
        mercury = alert.get("transit_realtime.mercury_alert", {})
        raw_type = mercury.get("alert_type")
        status_label = _live_status_label(raw_type)
        unknown_components = (
            sorted(set(status_label.split("|")) - KNOWN_STATUS_COMPONENTS) if status_label else []
        )
        headline = _english_text(alert, "header_text")
        description = _english_text(alert, "description_text")
        effects = detect_effects(status_label, headline, description)
        episode_effects = [effect for effect in effects if effect in EPISODE_EFFECTS]

        periods = [
            {key: int(period[key]) if key in period else None for key in ("start", "end")}
            for period in alert.get("active_period", [])
        ]
        active = not periods or any(
            (period["start"] is None or period["start"] <= snapshot_seconds)
            and (period["end"] is None or snapshot_seconds < period["end"])
            for period in periods
        )
        selectors = [
            {"route_id": item.get("route_id"), "stop_id": item.get("stop_id"),
             "direction_id": item.get("direction_id")}
            for item in alert.get("informed_entity", []) + mercury.get("affected_stations", [])
        ]
        text = incident_text(headline, description)
        causes = [name for name, pattern in CAUSE_PATTERNS if re.search(pattern, text, re.I)]
        cause = causes[0] if causes else "unknown"

        rows.append({
            "alert_id": entity["id"],
            "alert_type": raw_type,
            "status_label": status_label,
            "unknown_status_components": unknown_components,
            "header": headline,
            "description": description,
            "explicit_effects": list(effects),
            "episode_effects": episode_effects,
            "primary_effect": effects[0] if effects else None,
            "severe_alert": (
                True if episode_effects else False if status_label and not unknown_components else None
            ),
            "snapshot_causes_matched": causes,
            "snapshot_cause": cause,
            "snapshot_cause_eligibility": CAUSE_ELIGIBILITY[cause],
            "active_periods": periods,
            "active_at_snapshot": active,
            "informed_entities": selectors,
            "feed_timestamp_utc": feed_timestamp_utc,
            "fetched_at_utc": fetched_at_utc,
        })
    return rows


def fetch_live_alerts(session, timeout=20):
    """Download a snapshot, returning its timestamp and normalized alerts.

    HTTP and decoding errors propagate so the caller can record a failed feed fetch.
    """
    response = session.get(SUBWAY_ALERTS_URL, timeout=timeout)
    response.raise_for_status()
    fetched_at_utc = datetime.now(timezone.utc)
    return fetched_at_utc, normalize_live_alerts(response.json(), fetched_at_utc)
