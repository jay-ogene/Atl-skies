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

# # nb_gold_q1_q2
# **ATL Skies, Step 4.2: summary tables for questions 1 and 2**
# 
# | Table | Answers | Grain |
# |---|---|---|
# | `agg_weather_by_hour` | **Q1:** how much worse are delays in bad weather, comparing like with like (same hour of day) | local hour of day × weather condition |
# | `agg_weather_impact` | **Q1, in one number:** how many *extra* delayed flights bad weather caused | weather condition |
# | `agg_weather_type_season` | **Q2:** which weather hurts most, and does it depend on the season | weather type × season |
# 
# **Lakehouse:** default = **`lh_gold`** only (reads the star schema built in 4.1).
# **Strategy:** full rebuild (`overwrite`).

# MARKDOWN ********************

# ## 1. Parameters

# PARAMETERS CELL ********************

MIN_FLIGHTS = 300            # groups smaller than this are flagged as unreliable
EXCLUDE_DISRUPTIONS = True   # leave out known non-weather disruption days (dim_date.is_disruption_day)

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

# One flat view of the star: each flight with its weather hour and date attributes
spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW flight_facts AS
    SELECT f.*, w.weather_condition, w.local_hour_of_day, w.part_of_day,
           w.is_thunderstorm, w.is_heavy_rain, w.is_strong_gust, w.is_low_visibility, w.is_snow_ice,
           d.season, d.year, d.month
    FROM fact_flight f
    JOIN dim_weather_hour w ON f.weather_hour_key = w.weather_hour_key
    JOIN dim_date d         ON f.date_key = d.date_key
    WHERE {'NOT d.is_disruption_day' if EXCLUDE_DISRUPTIONS else 'TRUE'}
""")
print("flight_facts view ready")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. `agg_weather_by_hour`: Q1, like with like
# For every **hour of the day**, it compares bad and after-bad weather with **normal weather at that same hour**.
# 
# The new SQL idea is a **window with `PARTITION BY`**:
# `MAX(CASE WHEN weather_condition = 'normal' THEN pct_delayed_15 END) OVER (PARTITION BY local_hour_of_day)`
# puts the *normal* rate for that hour on **every** row of that hour, so each row can be divided by its own baseline.
# `delay_lift` = 2.0 means "twice as likely to be delayed as a normal-weather flight at the same hour".

# CELL ********************

agg_by_hour = spark.sql(f"""
    WITH base AS (
        SELECT
            local_hour_of_day,
            weather_condition,
            COUNT(*)                                        AS flights,
            COUNT(delayed_15_flag)                          AS completed_flights,
            SUM(delayed_15_flag)                            AS delayed_15_flights,
            ROUND(AVG(delayed_15_flag) * 100, 2)            AS pct_delayed_15,
            ROUND(AVG(cancelled_flag)  * 100, 2)            AS pct_cancelled,
            PERCENTILE_APPROX(atl_delay_min, 0.5)           AS median_delay_min,
            ROUND(AVG(atl_delay_min), 1)                    AS avg_delay_min
        FROM flight_facts
        WHERE weather_condition <> 'unknown'
        GROUP BY local_hour_of_day, weather_condition
    )
    SELECT
        *,
        MAX(CASE WHEN weather_condition = 'normal' THEN pct_delayed_15 END)
            OVER (PARTITION BY local_hour_of_day)            AS normal_pct_delayed_same_hour,
        ROUND(pct_delayed_15 / MAX(CASE WHEN weather_condition = 'normal' THEN pct_delayed_15 END)
            OVER (PARTITION BY local_hour_of_day), 2)        AS delay_lift,
        ROUND(pct_cancelled / NULLIF(MAX(CASE WHEN weather_condition = 'normal' THEN pct_cancelled END)
            OVER (PARTITION BY local_hour_of_day), 0), 2)    AS cancel_lift,
        flights >= {MIN_FLIGHTS}                             AS is_reliable
    FROM base
""")
agg_by_hour.createOrReplaceTempView("by_hour")
save(agg_by_hour, "agg_weather_by_hour")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. `agg_weather_impact`: Q1 in one number
# **How many extra delayed flights did bad weather cause?** For each hour of the day:
# - **expected** delays = completed flights in that weather × the **normal** delay rate at that hour (what would have happened in normal weather),
# - **excess** delays = actual − expected.
# 
# Summing over the hours gives the total excess. Comparing against the same hour's baseline removes the time-of-day effect. Analysts call this **standardization**, and it turns a percentage into something an operations manager can plan staff around.

# CELL ********************

agg_impact = spark.sql("""
    SELECT
        weather_condition,
        SUM(flights)                                                       AS flights,
        SUM(delayed_15_flights)                                            AS actual_delayed,
        ROUND(SUM(completed_flights * normal_pct_delayed_same_hour / 100)) AS expected_delayed_if_normal,
        ROUND(SUM(delayed_15_flights)
              - SUM(completed_flights * normal_pct_delayed_same_hour / 100)) AS excess_delayed,
        ROUND(SUM(delayed_15_flights)
              / SUM(completed_flights * normal_pct_delayed_same_hour / 100), 2) AS controlled_delay_lift
    FROM by_hour
    WHERE weather_condition IN ('bad', 'after_bad')
      AND normal_pct_delayed_same_hour IS NOT NULL   -- only hours that have a normal-weather baseline
    GROUP BY weather_condition
""")
save(agg_impact, "agg_weather_impact")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. `agg_weather_type_season`: Q2
# A flight can fall under several weather types at once (a thunderstorm with heavy rain). To count it under **each** type, the flights are joined to a small list of types with a **conditional join**: each type matches the rows where its own flag is true. This **unpivots** four flag columns into one `weather_type` column.
# 
# It's split by **season** to test the hunch that strong gusts cause cancellations mostly in winter. Each row is compared with **normal weather in the same season**.

# CELL ********************

agg_type = spark.sql(f"""
    WITH types AS (
        SELECT * FROM VALUES ('thunderstorm'), ('heavy_rain'), ('strong_gust'), ('low_visibility'), ('snow_ice'), ('normal')
            AS t(weather_type)
    ),
    by_type AS (
        SELECT
            t.weather_type,
            COALESCE(f.season, 'All seasons')                AS season,
            COUNT(*)                                         AS flights,
            ROUND(AVG(f.delayed_15_flag) * 100, 2)           AS pct_delayed_15,
            ROUND(AVG(f.cancelled_flag)  * 100, 2)           AS pct_cancelled,
            PERCENTILE_APPROX(f.atl_delay_min, 0.5)          AS median_delay_min
        FROM flight_facts f
        JOIN types t ON CASE t.weather_type
                            WHEN 'thunderstorm'   THEN f.is_thunderstorm
                            WHEN 'heavy_rain'     THEN f.is_heavy_rain
                            WHEN 'strong_gust'    THEN f.is_strong_gust
                            WHEN 'low_visibility' THEN f.is_low_visibility
                            WHEN 'snow_ice'       THEN f.is_snow_ice
                            WHEN 'normal'         THEN f.weather_condition = 'normal'
                        END
        GROUP BY GROUPING SETS ((t.weather_type, f.season), (t.weather_type))
    )
    SELECT
        *,
        ROUND(pct_delayed_15 / MAX(CASE WHEN weather_type = 'normal' THEN pct_delayed_15 END)
              OVER (PARTITION BY season), 2)                 AS delay_lift_vs_normal,
        ROUND(pct_cancelled / NULLIF(MAX(CASE WHEN weather_type = 'normal' THEN pct_cancelled END)
              OVER (PARTITION BY season), 0), 2)             AS cancel_lift_vs_normal,
        flights >= {MIN_FLIGHTS}                              AS is_reliable
    FROM by_type
""")
save(agg_type, "agg_weather_type_season")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Results
# `GROUPING SETS` (above) computed **both** the per-season rows **and** an "All seasons" row per type in one pass. It's a compact alternative to writing two queries and a `UNION ALL`.

# CELL ********************

# MAGIC %%sql
# MAGIC -- Q1 in one number: extra delayed flights caused by bad weather (time of day controlled)
# MAGIC SELECT * FROM agg_weather_impact ORDER BY weather_condition DESC

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- Q1 by hour of day: how the weather effect changes through the day (reliable rows only)
# MAGIC SELECT local_hour_of_day, weather_condition, flights, pct_delayed_15,
# MAGIC        normal_pct_delayed_same_hour, delay_lift
# MAGIC FROM agg_weather_by_hour
# MAGIC WHERE is_reliable AND weather_condition <> 'normal'
# MAGIC ORDER BY local_hour_of_day, weather_condition

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- Q2: weather types by season, compared with normal weather in the same season
# MAGIC SELECT weather_type, season, flights, pct_delayed_15, delay_lift_vs_normal,
# MAGIC        pct_cancelled, cancel_lift_vs_normal, is_reliable
# MAGIC FROM agg_weather_type_season
# MAGIC ORDER BY CASE season WHEN 'All seasons' THEN 0 WHEN 'Winter' THEN 1 WHEN 'Spring' THEN 2
# MAGIC                      WHEN 'Summer' THEN 3 ELSE 4 END,
# MAGIC          weather_type

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
