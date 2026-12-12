"""Feature lists of the models and the table each product reads.

dayahead: issued daily from the 00 UTC HRRR cycle for the next local day, leads 4 to 28,
forecast/issue_time_table.parquet. nowcast: issued hourly, leads 1 to 6, forecast/nowcast_table.parquet joined
to features/features_sample.parquet.

M3 uses calendar, station and demand-history features plus rain and temperature (observed up to the issue time,
HRRR forecast after it). M0 is the same without weather and is used only where the forecast, or an observed rain or temperature value, is missing.
"""
import features as fv

FB = fv.FEATURE_BLOCKS

# Demand-history features that use only trip hours before the issue time.
LAGS_IT = ["lag24", "lag24_src_days", "lag168", "lag336", "lag504", "lag672", "lag24_ex", "lag168_ex",
           "mean_last7d_same_hour", "mean_last7d_same_hour_trim", "sw_mean_2w", "sw_mean_4w", "sw_mean_8w",
           "sw_mean_4w_ex", "sw_mean_8w_ex", "sw_median_4w_ex", "sw_median_8w_ex",
           "station_mean_to_t24", "station_mean_to_t24_ex", "zero_run_t24"]
# Demand in the hours just before a nowcast issue.
RECENT = ["starts_issue_l1", "starts_issue_sum3", "starts_issue_sum3_lag24"]
WEATHER = FB["RAIN"] + FB["TEMP"]          # 12 columns: observed up to the issue time, forecast after it
OBS_WEATHER = ["obs_" + c for c in WEATHER]  # observed values at the same hours

ISSUE_BLOCKS = {
    "BASE_TIME": FB["BASE_TIME"],
    "STATION": FB["STATION"],
    "DAYLIGHT": FB["DAYLIGHT"],
    "LAGS_IT": LAGS_IT,
    "WEATHER_LAG": FB["WEATHER_LAG"],
    "RAIN": FB["RAIN"],
    "TEMP": FB["TEMP"],
    "FC_RAW": ["fc_temp_c", "fc_precip_mm", "fc_wind_ms", "fc_nb10_precip_max", "fc_nb10_precip_mean",
               "fc_nb10_wet_share"],
    "FC_IN_HOUR": ["fc_precip_in_hour"],
    "LEAD": ["lead_h"],
    "OBS_CEILING": OBS_WEATHER + ["obs_rain_in_hour"],
    "NETFLOW": FB["NETFLOW"],
    "LABELS": ["outage_hour", "outage_day", "dock_oos"],
}
NOWCAST_BLOCKS = {"RECENT": RECENT, "RAIN": FB["RAIN"], "TEMP": FB["TEMP"], "FC_RAW": ISSUE_BLOCKS["FC_RAW"],
                  "FC_IN_HOUR": ["fc_precip_in_hour"], "LEAD": ["lead_h"]}

DAYAHEAD_BASE = FB["BASE_TIME"] + FB["STATION"] + LAGS_IT
NOWCAST_BASE = FB["BASE_TIME"] + FB["STATION"] + FB["LAGS_LOCAL"] + RECENT + ["lead_h"]

PRODUCTS = {
    "dayahead": dict(table=("forecast", "issue_time_table.parquet"), base=DAYAHEAD_BASE),
    "nowcast": dict(table=("forecast", "nowcast_table.parquet"), base=NOWCAST_BASE),
}
MODELS = ("M0", "M3")


def features(product: str, model: str) -> list:
    base = PRODUCTS[product]["base"]
    if model == "M0":
        return list(base)
    if model == "M3":
        return list(dict.fromkeys(base + WEATHER))
    raise KeyError(f"unknown model {model!r}")


# Hash key (16 characters) for picking one lead per station-hour in nowcast training. Changing it changes the
# training rows.
LEAD_KEY = "citibike-v2-lead"
