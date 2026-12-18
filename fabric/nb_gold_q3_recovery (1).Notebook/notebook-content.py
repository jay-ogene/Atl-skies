# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "3d1815b9-9bc6-428c-8afc-731345cfdc4d",
# META       "default_lakehouse_name": "lh_gold",
# META       "default_lakehouse_workspace_id": "d7ae072e-dae4-4923-911f-1f31133c53b7",
# META       "known_lakehouses": [
# META         {
# META           "id": "3d1815b9-9bc6-428c-8afc-731345cfdc4d"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_gold_q3_recovery
# **ATL Skies, Step 4.3: weather events and the recovery curve (question 3)**
# 
# | Table | Grain | Answers |
# |---|---|---|
# | `weather_events` | one row per weather **event** (a run of back-to-back bad-weather hours) | When did bad weather happen, how long did it last, what kind was it |
# | `weather_event_impact` | one row per event | How many flights each event delayed and cancelled, during the event and in the 3 hours after |
# | `agg_recovery_curve` | hours after an event ends × event length | **How many hours until delays return to normal** |
# 
# **Lakehouse:** default = **`lh_gold`**. Run **after `nb_gold_q1_q2`**: the normal-weather baseline comes from `agg_weather_by_hour`.

# MARKDOWN ********************

# ## 1. Parameters

# PARAMETERS CELL ********************

MAX_HOURS_AFTER = 12   # how far after an event to follow the recovery
RECOVERED_LIFT  = 1.10 # "recovered" = delay rate within 10% of normal for that hour of day
MIN_FLIGHTS     = 300  # minimum flights for a point on the curve to count
EXCLUDE_DISRUPTIONS = True  # leave out known non-weather disruption days

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def save(df, name):
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true").saveAsTable(name))
    print(f"{name}: {spark.table(name).count():,} rows")

# Every real hour, numbered in order. The time spine has no gaps,
# so hour_idx differences are exact hour differences.
spark.sql("""
    CREATE OR REPLACE TEMP VIEW hours AS
    SELECT weather_hour_key, hour_utc, hour_local, local_hour_of_day,
           COALESCE(is_bad_weather, FALSE) AS is_bad,
           is_thunderstorm, is_heavy_rain, is_strong_gust, is_low_visibility, is_snow_ice,
           min_visibility_km, max_gust_ms, precip_mm,
           ROW_NUMBER() OVER (ORDER BY hour_utc) AS hour_idx
    FROM dim_weather_hour
    WHERE weather_hour_key <> -1
""")
print("hours view ready")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Find the events: **gaps and islands**
# The problem: in a long list of hours, find each **run** of consecutive bad hours (an "island") separated by good hours (the "gaps").
# 
# The trick, in two numbers per bad hour:
# - `hour_idx`: its position among **all** hours (e.g. 101, 102, 103, 110, 111),
# - `ROW_NUMBER()`: its position among **bad** hours only (1, 2, 3, 4, 5).
# 
# Within one run, both go up by 1 each hour, so **their difference stays constant** (100, 100, 100). After a gap it jumps (106, 106). That difference is the island's ID, and `GROUP BY` it gives one row per event.
# 
# This is a classic interview problem: consecutive login days, unbroken sales streaks, outages from monitoring pings. It's the same trick each time.
# 
# Missing hours count as *not bad*, so a gap in the observations ends an event rather than silently joining two.

# CELL ********************

weather_events = spark.sql("""
    WITH bad_hours AS (
        SELECT *,
               hour_idx - ROW_NUMBER() OVER (ORDER BY hour_utc) AS island
        FROM hours
        WHERE is_bad
    ),
    events AS (
        SELECT
            island,
            MIN(hour_utc)    AS start_utc,
            MAX(hour_utc)    AS end_utc,
            MIN(hour_local)  AS start_local,
            MAX(hour_local)  AS end_local,
            MIN(hour_idx)    AS start_idx,
            MAX(hour_idx)    AS end_idx,
            COUNT(*)         AS duration_hours,
            MAX(CASE WHEN is_thunderstorm   THEN 1 ELSE 0 END) = 1 AS had_thunderstorm,
            MAX(CASE WHEN is_heavy_rain     THEN 1 ELSE 0 END) = 1 AS had_heavy_rain,
            MAX(CASE WHEN is_strong_gust    THEN 1 ELSE 0 END) = 1 AS had_strong_gust,
            MAX(CASE WHEN is_low_visibility THEN 1 ELSE 0 END) = 1 AS had_low_visibility,
            MAX(CASE WHEN is_snow_ice       THEN 1 ELSE 0 END) = 1 AS had_snow_ice,
            MIN(min_visibility_km) AS min_visibility_km,
            MAX(max_gust_ms)       AS max_gust_ms,
            SUM(precip_mm)         AS total_precip_mm
        FROM bad_hours
        GROUP BY island
    )
    SELECT
        ROW_NUMBER() OVER (ORDER BY start_utc)                  AS event_id,
        start_utc, end_utc, start_local, end_local, start_idx, end_idx, duration_hours,
        CASE WHEN duration_hours = 1 THEN '1 hour'
             WHEN duration_hours <= 3 THEN '2-3 hours'
             ELSE '4+ hours' END                                AS duration_bucket,
        CASE WHEN MONTH(start_local) IN (12, 1, 2) THEN 'Winter'
             WHEN MONTH(start_local) IN (3, 4, 5)  THEN 'Spring'
             WHEN MONTH(start_local) IN (6, 7, 8)  THEN 'Summer'
             ELSE 'Fall' END                                    AS season,
        had_thunderstorm, had_heavy_rain, had_strong_gust, had_low_visibility, had_snow_ice,
        min_visibility_km, max_gust_ms, total_precip_mm,
        LEAD(start_idx) OVER (ORDER BY start_utc)               AS next_event_start_idx
    FROM events
""")
save(weather_events, "weather_events")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Link flights to events
# Each event gets an hour offset `k`:
# - **k = 0:** flights scheduled **during** the event,
# - **k = 1 … 12:** flights scheduled 1 to 12 hours **after its last bad hour**.
# 
# The follow-up **stops when the next event starts**. Otherwise, hours after a second storm would be credited to the first one. Real data rarely sits still long enough for a clean experiment, and this guard keeps the curve honest.
# 
# Every flight is compared with the **normal-weather delay rate at its own hour of day** (from `agg_weather_by_hour`), so the 9 p.m. delay build-up isn't mistaken for slow recovery.

# CELL ********************

spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW event_flights AS
    WITH offsets AS (
        SELECT EXPLODE(SEQUENCE(1, {MAX_HOURS_AFTER})) AS k
    ),
    event_hours AS (
        -- during the event (k = 0)
        SELECT e.event_id, e.duration_bucket, 0 AS k, h.weather_hour_key, h.local_hour_of_day
        FROM weather_events e
        JOIN hours h ON h.hour_idx BETWEEN e.start_idx AND e.end_idx
        UNION ALL
        -- after the event, stopping where the next event begins
        SELECT e.event_id, e.duration_bucket, o.k, h.weather_hour_key, h.local_hour_of_day
        FROM weather_events e
        CROSS JOIN offsets o
        JOIN hours h ON h.hour_idx = e.end_idx + o.k
        WHERE e.next_event_start_idx IS NULL OR e.end_idx + o.k < e.next_event_start_idx
    ),
    baseline AS (
        SELECT local_hour_of_day, pct_delayed_15 AS normal_pct_delayed
        FROM agg_weather_by_hour
        WHERE weather_condition = 'normal'
    )
    SELECT eh.event_id, eh.duration_bucket, eh.k,
           f.flight_id, f.delayed_15_flag, f.cancelled_flag, f.atl_delay_min,
           b.normal_pct_delayed
    FROM event_hours eh
    JOIN fact_flight f ON f.weather_hour_key = eh.weather_hour_key
    JOIN dim_date d    ON f.date_key = d.date_key
    LEFT JOIN baseline b ON b.local_hour_of_day = eh.local_hour_of_day
    WHERE {'NOT d.is_disruption_day' if EXCLUDE_DISRUPTIONS else 'TRUE'}
""")
print("event_flights view ready")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. `weather_event_impact`: what each event cost
# Flights delayed and cancelled **during** each event and in the **3 hours after**. Ranking events by impact shows whether a handful of big storms drive the seasonal numbers from 4.2.

# CELL ********************

impact = spark.sql("""
    SELECT
        e.event_id, e.start_local, e.end_local, e.duration_hours, e.season,
        e.had_thunderstorm, e.had_heavy_rain, e.had_strong_gust, e.had_low_visibility, e.had_snow_ice,
        e.max_gust_ms, e.total_precip_mm,
        COUNT(ef.flight_id)                                     AS flights_during_and_3h_after,
        SUM(ef.delayed_15_flag)                                 AS delayed_15_flights,
        SUM(ef.cancelled_flag)                                  AS cancelled_flights,
        ROUND(AVG(ef.delayed_15_flag) * 100, 1)                 AS pct_delayed_15,
        ROUND(SUM(ef.delayed_15_flag)
              - SUM(CASE WHEN ef.delayed_15_flag IS NOT NULL THEN ef.normal_pct_delayed / 100 END)) AS excess_delayed
    FROM weather_events e
    LEFT JOIN event_flights ef ON ef.event_id = e.event_id AND ef.k <= 3
    GROUP BY e.event_id, e.start_local, e.end_local, e.duration_hours, e.season,
             e.had_thunderstorm, e.had_heavy_rain, e.had_strong_gust, e.had_low_visibility, e.had_snow_ice,
             e.max_gust_ms, e.total_precip_mm
""")
save(impact, "weather_event_impact")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. `agg_recovery_curve`: Q3
# For each hour after events end (k), across all events: the actual delay rate, the **expected** rate in normal weather at those same hours of day, and their ratio (`delay_lift`).
# **Recovered** = the first hour where the lift falls to **1.10 or below** (within 10% of normal).
# `GROUPING SETS` builds the curve for **all events** and **by event length** in one pass.

# CELL ********************

curve = spark.sql(f"""
    SELECT
        COALESCE(duration_bucket, 'All events')                                  AS event_length,
        k                                                                        AS hours_after_event_end,
        COUNT(DISTINCT event_id)                                                 AS events,
        COUNT(*)                                                                 AS flights,
        ROUND(AVG(delayed_15_flag) * 100, 2)                                     AS pct_delayed_15,
        ROUND(AVG(CASE WHEN delayed_15_flag IS NOT NULL THEN normal_pct_delayed END), 2) AS expected_pct_if_normal,
        ROUND(AVG(delayed_15_flag) * 100
              / AVG(CASE WHEN delayed_15_flag IS NOT NULL THEN normal_pct_delayed END), 2) AS delay_lift,
        ROUND(AVG(cancelled_flag) * 100, 2)                                      AS pct_cancelled,
        COUNT(*) >= {MIN_FLIGHTS}                                                AS is_reliable
    FROM event_flights
    GROUP BY GROUPING SETS ((duration_bucket, k), (k))
""")
save(curve, "agg_recovery_curve")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. Results

# CELL ********************

# MAGIC %%sql
# MAGIC -- A. How many events, and how long do they last?
# MAGIC SELECT duration_bucket, COUNT(*) AS events, ROUND(AVG(duration_hours), 1) AS avg_hours, MAX(duration_hours) AS longest
# MAGIC FROM weather_events
# MAGIC GROUP BY duration_bucket
# MAGIC ORDER BY duration_bucket

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- B. THE ANSWER TO Q3: hours until recovery, by event length
# MAGIC SELECT event_length,
# MAGIC        MIN(CASE WHEN hours_after_event_end >= 1 AND delay_lift <= 1.10 AND is_reliable
# MAGIC                 THEN hours_after_event_end END) AS hours_to_recover
# MAGIC FROM agg_recovery_curve
# MAGIC GROUP BY event_length
# MAGIC ORDER BY event_length

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- C. The recovery curve for all events (k = 0 is during the event)
# MAGIC SELECT hours_after_event_end, events, flights, pct_delayed_15, expected_pct_if_normal, delay_lift, pct_cancelled
# MAGIC FROM agg_recovery_curve
# MAGIC WHERE event_length = 'All events'
# MAGIC ORDER BY hours_after_event_end

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- D. The 10 most disruptive events (by cancellations): do a few storms drive the fall numbers?
# MAGIC SELECT event_id, start_local, duration_hours, season,
# MAGIC        had_thunderstorm AS ts, had_heavy_rain AS rain, had_strong_gust AS gust, had_low_visibility AS low_vis,
# MAGIC        had_snow_ice AS snow_ice, max_gust_ms, total_precip_mm, flights_during_and_3h_after AS flights,
# MAGIC        cancelled_flights, pct_delayed_15
# MAGIC FROM weather_event_impact
# MAGIC ORDER BY cancelled_flights DESC
# MAGIC LIMIT 10

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
