# Weather and subway dataset release

Farhod Ibragimov prepared this weather and subway feature archive before the Manhattan forecast was built. The original notebook shows how the five tables were assembled. The release is included here as supporting data for the forecast project. [Archive-building notebook and original README](https://github.com/cuny-sps-datascience/citibike-data-pipeline/commit/e42f6e92928370264c67ac362bf6f0be6eb3592e)

## What's in the download?

| Table | Rows | What it contains |
|---|---:|---|
| Archived weather classes | 3,031,560 | Forecast weather by request class, origin, and horizon |
| Station-to-weather mapping | 2,519 | The weather request class assigned to each station |
| Subway-to-dock bridge | 331 | Subway complex and Citi Bike dock pairs within 200 meters for this handoff |
| Archived dock alert features | 5,995,296 | Recent published subway alerts by dock and forecast origin |
| Retrospective disruption features | 5,995,296 | Measured retrospective disruption exposure by dock and hour |

The archive has six weather horizons. The Manhattan project needed the first three, joined to rental counts by dock and target hour. The [project report](PROJECT_REPORT.md) describes that join.

## Download and verify

- Asset name `citibike_weather_subway_handoff_20261023T174914038037Z.zip`
- Size **72,443,437 bytes (69.09 MiB)**
- SHA-256 `d750b7cc991d28c638a5bbfd44c4435d3de1666dec6ca92ad826ecffdb47ff41`
- [Download the original ZIP](https://github.com/cuny-sps-datascience/citibike-data-pipeline/releases/download/team-6-weather-subway-2026-10-23/citibike_weather_subway_handoff_20261023T174914038037Z.zip)

The local copy can be verified in PowerShell before attaching it to a project release.

```powershell
Get-FileHash -Algorithm SHA256 -LiteralPath 'citibike_weather_subway_handoff_20261023T174914038037Z.zip'
```

## Using this archive from the project branch

These notes travel with the project branch. Readers can use the download above directly. A project-specific GitHub Release can also point to the project commit and attach the same checksum-verified ZIP separately.
