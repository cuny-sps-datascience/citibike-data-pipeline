"""Local checks of the Team 3 public page builder (no Databricks needed)."""

## Imports and paths
import json
import re
import sys
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(HERE))
import team3_page as P  # noqa: E402

POLL = pd.Timestamp('2026-12-15 19:32', tz='UTC')


## Helpers
def poll_rows(alerts=True):
    """Predictions for three stations and both outcomes at one poll, shaped like team3_station_predictions."""
    rows = []
    for outcome, scores in {'bike': [0.81, 0.10, None], 'dock': [0.05, 0.62, None]}.items():
        for i, (sid, area, score) in enumerate(zip(['s1', 's2', 's3'], ['Manhattan', 'Brooklyn', 'Queens'], scores)):
            alert = alerts and score is not None and score > 0.5
            rows.append({'fetched_at': POLL, 'target_at': POLL + pd.Timedelta(minutes=60), 'station_id': sid, 'area': area,
                         'outcome': outcome, 'current_count': 3 + i, 'eligible': score is not None,
                         'risk_score': score, 'alert': alert, 'alert_rank': 1.0 if alert else None, 'model_version': '1'})
    return pd.DataFrame(rows)


def stations():
    """Names and locations; one name needs escaping and one station has no location."""
    return pd.DataFrame({'station_id': ['s1', 's2', 's3'], 'name': ['W 4 St & <Mercer>', 'Atlantic Ave', 'Queens Plaza'],
                         'lat': [40.73, 40.68, None], 'lon': [-74.0, -73.97, None]})


def map_data(page):
    """The station points embedded in the page's map script."""
    return json.loads(re.search(r'const S = (\[.*?\]);', page).group(1).replace('<\\/', '</'))


## Page content
def test_page_lists_alerts_by_outcome_and_escapes_names():
    """Each outcome's alert table shows its alert stations; station names are escaped."""
    page = P.build_page(poll_rows(), stations(), POLL)
    # Confirm a complete page.
    assert page.startswith('<!DOCTYPE html>') and page.rstrip().endswith('</html>')
    # Confirm both alert tables are present.
    assert 'Zero bikes: current alerts' in page and 'Zero open docks: current alerts' in page
    # Confirm the station name is escaped outside the map data.
    assert 'W 4 St &amp; &lt;Mercer&gt;' in page and '<Mercer>' not in page.split('<script>')[0]
    # Confirm the right risks are shown as percents.
    assert '81%' in page and '62%' in page


def test_map_has_every_station_with_a_location():
    """The map gets one point per located station, with both risks and the alert flag."""
    points = map_data(P.build_page(poll_rows(), stations(), POLL))
    # Confirm the station without a location is left off.
    assert [p['n'] for p in points] == ['W 4 St & <Mercer>', 'Atlantic Ave']
    # Confirm the risks and alert flags on each point.
    assert points[0]['pb'] == 0.81 and points[0]['a'] is True and points[1]['pd'] == 0.62 and points[1]['a'] is True


def test_page_without_alerts_says_so():
    """A poll with no alerts (for example during warm-up) still builds a page."""
    page = P.build_page(poll_rows(alerts=False), stations(), POLL)
    # Confirm both tables say there are no alerts.
    assert page.count('No alerts at this poll.') == 2


def test_times_are_new_york():
    """Poll and target times are shown in New York time."""
    page = P.build_page(poll_rows(), stations(), POLL)
    # Confirm 19:32 UTC shows as 2:32 PM and the target an hour later.
    assert 'Tue Dec 15, 2:32 PM' in page and 'Tue Dec 15, 3:32 PM' in page

