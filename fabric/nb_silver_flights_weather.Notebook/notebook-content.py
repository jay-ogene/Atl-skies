# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "17582f21-21f6-4a56-9618-29d72add7dab",
# META       "default_lakehouse_name": "lh_silver",
# META       "default_lakehouse_workspace_id": "d7ae072e-dae4-4923-911f-1f31133c53b7",
# META       "known_lakehouses": [
# META         {
# META           "id": "17582f21-21f6-4a56-9618-29d72add7dab"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_silver_flights_weather
# **ATL Skies, Step 3.3: join each flight to the weather at ATL**
# 
# Output: **`flights_weather`** in `lh_silver`, with **one row per flight** (same as `flights`) plus the weather at its hour.
# 
# **Lakehouse:** default = **`lh_silver`** only. Both input tables live there, so no cross-lakehouse naming is needed.
# 
# ### Three design decisions
# 1. **Join on the *scheduled* hour, not the actual hour.** The actual departure time is itself caused by the delay. A flight delayed by a 3 p.m. storm might leave at 7 p.m. in clear skies. Using the actual hour would hide the storm that caused the delay. The scheduled hour asks: *what was the weather when this flight was supposed to operate?*
# 2. **Also look back 3 hours.** Weather delays build up. Thunderstorms can trigger ground stops, and the backlog lasts after the rain ends. So each flight also gets *"was there bad weather in the 3 hours before?"*, computed with a **window function**.
# 3. **LEFT JOIN, so no flight is ever dropped.** If weather is missing for a flight's hour, the flight stays, labelled `weather_status = 'unknown'`.


# MARKDOWN ********************

# ## 1. Weather with a 3-hour look-back
# `MAX(...) OVER (ORDER BY hour_utc ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING)` looks at the **3 rows before** each hour.
# Because `weather_hourly` is a **time spine** (exactly one row per hour, no gaps), *3 rows* really does mean *3 hours*. Without the spine, a missing hour would make the window silently reach further back in time. That's the spine paying off.

# CELL ********************

spark.sql("""
    CREATE OR REPLACE TEMP VIEW weather_lookback AS
    SELECT
        *,
        MAX(CASE WHEN is_bad_weather  THEN 1 ELSE 0 END) OVER (
            ORDER BY hour_utc ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING) = 1 AS bad_weather_prev_3h,
        MAX(CASE WHEN is_thunderstorm THEN 1 ELSE 0 END) OVER (
            ORDER BY hour_utc ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING) = 1 AS thunderstorm_prev_3h
    FROM weather_hourly
""")
print("weather_lookback ready")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. The join
# `weather_condition` is a single label that's easy to group by: **bad** (bad weather in the flight's hour), **after_bad** (clear now, but bad in the previous 3 hours), **normal**, or **unknown** (no observation).

# CELL ********************

flights_weather = spark.sql("""
    SELECT
        f.*,
        w.is_missing            AS weather_is_missing,
        w.is_bad_weather,
        w.is_thunderstorm,
        w.is_low_visibility,
        w.is_heavy_rain,
        w.is_strong_gust,
        w.min_visibility_km,
        w.max_gust_ms,
        w.precip_mm,
        w.bad_weather_prev_3h,
        w.thunderstorm_prev_3h,
        CASE
            WHEN w.hour_utc IS NULL OR w.is_missing THEN 'unknown'
            WHEN w.is_bad_weather                   THEN 'bad'
            WHEN w.bad_weather_prev_3h              THEN 'after_bad'
            ELSE 'normal'
        END                     AS weather_condition
    FROM flights f
    LEFT JOIN weather_lookback w
           ON f.atl_sched_hour_utc = w.hour_utc
""")

(flights_weather.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable("flights_weather"))
print(f"flights_weather: {spark.table('flights_weather').count():,} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Checks
# **A** is the most important check in this notebook: a join must not create or lose rows. `flights` and `flights_weather` must have **exactly** the same count.

# CELL ********************

# MAGIC %%sql
# MAGIC -- A. The join neither duplicated nor dropped flights
# MAGIC SELECT
# MAGIC     (SELECT COUNT(*) FROM flights)          AS flights,
# MAGIC     (SELECT COUNT(*) FROM flights_weather)  AS flights_weather

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- B. How many flights got weather?
# MAGIC SELECT weather_condition, COUNT(*) AS flights,
# MAGIC        ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 1) AS pct_of_flights
# MAGIC FROM flights_weather
# MAGIC GROUP BY weather_condition
# MAGIC ORDER BY flights DESC

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. First answer: do delays rise with bad weather? (Question 1 preview)
# Delay percentages are computed over **completed** flights (cancelled flights have no delay), and cancellation rate over **all** flights.
# The **median** is shown alongside the average, because a handful of 20-hour delays drag the average up.

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT
# MAGIC     weather_condition,
# MAGIC     COUNT(*)                                                                      AS flights,
# MAGIC     ROUND(AVG(CASE WHEN is_cancelled THEN 1.0 ELSE 0 END) * 100, 2)               AS pct_cancelled,
# MAGIC     ROUND(AVG(CASE WHEN atl_is_delayed_15 THEN 1.0 ELSE 0 END)
# MAGIC           FILTER (WHERE NOT is_cancelled) * 100, 1)                               AS pct_delayed_15,
# MAGIC     ROUND(PERCENTILE_APPROX(atl_delay_min, 0.5), 0)                               AS median_delay_min,
# MAGIC     ROUND(AVG(atl_delay_min), 1)                                                  AS avg_delay_min
# MAGIC FROM flights_weather
# MAGIC GROUP BY weather_condition
# MAGIC ORDER BY CASE weather_condition
# MAGIC              WHEN 'normal' THEN 1 WHEN 'after_bad' THEN 2 WHEN 'bad' THEN 3 ELSE 4 END

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- Which kind of bad weather hurts most? (a flight can count under more than one type)
# MAGIC SELECT 'thunderstorm' AS condition, COUNT(*) AS flights,
# MAGIC        ROUND(AVG(CASE WHEN atl_is_delayed_15 THEN 1.0 ELSE 0 END) FILTER (WHERE NOT is_cancelled) * 100, 1) AS pct_delayed_15,
# MAGIC        ROUND(AVG(CASE WHEN is_cancelled THEN 1.0 ELSE 0 END) * 100, 2) AS pct_cancelled
# MAGIC FROM flights_weather WHERE is_thunderstorm
# MAGIC UNION ALL
# MAGIC SELECT 'low_visibility', COUNT(*),
# MAGIC        ROUND(AVG(CASE WHEN atl_is_delayed_15 THEN 1.0 ELSE 0 END) FILTER (WHERE NOT is_cancelled) * 100, 1),
# MAGIC        ROUND(AVG(CASE WHEN is_cancelled THEN 1.0 ELSE 0 END) * 100, 2)
# MAGIC FROM flights_weather WHERE is_low_visibility
# MAGIC UNION ALL
# MAGIC SELECT 'heavy_rain', COUNT(*),
# MAGIC        ROUND(AVG(CASE WHEN atl_is_delayed_15 THEN 1.0 ELSE 0 END) FILTER (WHERE NOT is_cancelled) * 100, 1),
# MAGIC        ROUND(AVG(CASE WHEN is_cancelled THEN 1.0 ELSE 0 END) * 100, 2)
# MAGIC FROM flights_weather WHERE is_heavy_rain
# MAGIC UNION ALL
# MAGIC SELECT 'strong_gust', COUNT(*),
# MAGIC        ROUND(AVG(CASE WHEN atl_is_delayed_15 THEN 1.0 ELSE 0 END) FILTER (WHERE NOT is_cancelled) * 100, 1),
# MAGIC        ROUND(AVG(CASE WHEN is_cancelled THEN 1.0 ELSE 0 END) * 100, 2)
# MAGIC FROM flights_weather WHERE is_strong_gust
# MAGIC ORDER BY pct_delayed_15 DESC

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
