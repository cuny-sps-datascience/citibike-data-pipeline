# Databricks notebook source
# MAGIC %run ./forecast_publication

# COMMAND ----------

import json
from uuid import uuid4

spark.sql("SET TIME ZONE 'UTC'")
shadow = spark.table("workspace.manhattan_citibike.station_hour_forecast_shadows").where(
    F.col("candidate_id") == "tweedie-databricks-benchmark-dec03"
)
columns = ["forecast_origin_utc", "target_hour_utc", "station_code", "forecast_horizon",
           "model_id", "predicted_rentals"]
origins = [row.forecast_origin_utc for row in shadow.select("forecast_origin_utc").distinct()
           .orderBy(F.desc("forecast_origin_utc")).limit(3).collect()][::-1]
if len(origins) != 3:
    raise ValueError("Three paired shadow origins are needed for the rehearsal.")

rehearsal = f"workspace.manhattan_citibike.tweedie_cutover_rehearsal_{uuid4().hex[:12]}"
spark.sql(f"""
    CREATE TABLE {rehearsal} (
        forecast_origin_utc TIMESTAMP, target_hour_utc TIMESTAMP, station_code STRING,
        forecast_horizon INT, model_id STRING, predicted_rentals DOUBLE
    ) USING DELTA
""")


def selected(origin, model):
    return select_forecast_model(shadow.where(F.col("forecast_origin_utc") == origin), model).select(*columns)


def verify(expected):
    actual = spark.table(rehearsal).select(*columns)
    if actual.exceptAll(expected).limit(1).count() or expected.exceptAll(actual).limit(1).count():
        raise ValueError("The rehearsal table differs from the expected published history.")


poisson_before = selected(origins[0], "poisson")
publish_fresh_origin(spark, rehearsal, poisson_before)
publish_fresh_origin(spark, rehearsal, selected(origins[0], "tweedie"))
verify(poisson_before)

tweedie_live = selected(origins[1], "tweedie")
publish_fresh_origin(spark, rehearsal, tweedie_live)
verify(poisson_before.unionByName(tweedie_live))

poisson_after = selected(origins[2], "poisson")
publish_fresh_origin(spark, rehearsal, poisson_after)
# A retry after rollback must preserve the already published Tweedie origin too.
publish_fresh_origin(spark, rehearsal, selected(origins[1], "poisson"))
verify(poisson_before.unionByName(tweedie_live).unionByName(poisson_after))

summary = (spark.table(rehearsal).groupBy("forecast_origin_utc", "model_id").count()
           .orderBy("forecast_origin_utc").toPandas())
display(summary)
dbutils.notebook.exit(json.dumps({"table": rehearsal, "history_preserved": True,
                                 "rollback_routing_verified": True,
                                 "origins": json.loads(summary.to_json(orient="records", date_format="iso"))}))
