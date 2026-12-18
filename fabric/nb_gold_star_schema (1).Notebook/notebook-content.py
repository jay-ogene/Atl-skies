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

# # nb_gold_star_schema
# **ATL Skies, Step 4.1: the Gold star schema**
# 
# ```
#                  dim_date
#                      │
#  dim_airline ── fact_flight ── dim_weather_hour
#                      │
#                 dim_airport
# ```
# 
# | Table | One row per | Key |
# |---|---|---|
# | `fact_flight` | flight at ATL | `flight_id` + one key per dimension |
# | `dim_date` | calendar day | `date_key` (yyyymmdd) |
# | `dim_airline` | airline | `airline_code` |
# | `dim_airport` | the *other* airport of an ATL flight | `airport_code` |
# | `dim_weather_hour` | hour (UTC) | `weather_hour_key` (yyyymmddHH, UTC) |
# 
# **Lakehouses:** default = **`lh_gold`** (tables are written here). Also add **`lh_silver`** (read from).
# **Seed files:** upload `airlines.csv` and `disruptions.csv` to `lh_gold` → `Files/reference/` before running.
# **Strategy:** full rebuild (`overwrite`), the same as Silver.

# MARKDOWN ********************

# ## 1. Parameters and reading Silver

# PARAMETERS CELL ********************

SILVER   = "lh_silver"
TIMEZONE = "America/New_York"
AIRLINES_SEED = "Files/reference/airlines.csv"
DISRUPTIONS_SEED = "Files/reference/disruptions.csv"
UNKNOWN_KEY = -1

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.conf.set("spark.sql.session.timeZone", "UTC")

def read_silver(table):
    """Read a Silver table whether or not the lakehouse uses schemas."""
    for name in (f"{SILVER}.{table}", f"{SILVER}.dbo.{table}"):
        try:
            return spark.table(name)
        except Exception:
            pass
    raise ValueError(f"Can't find {table} in {SILVER}. Is {SILVER} added to this notebook?")

for t in ("flights", "weather_hourly"):
    read_silver(t).createOrReplaceTempView(f"s_{t}")
print("Silver tables registered as s_flights, s_weather_hourly")

def save(df, name):
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true").saveAsTable(name))
    print(f"{name}: {spark.table(name).count():,} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. `dim_date`
# Generated from a date **range** (like the weather time spine), not from the flights. A day with zero flights still exists in the calendar, which matters for reports.
# `season` uses meteorological seasons (Dec–Feb = winter).
# `is_disruption_day` marks days of known **non-weather** disruptions from `disruptions.csv` (such as the July 2024 CrowdStrike IT outage), so the analysis can exclude them. Analysts call comparing results with and without them a **sensitivity check**.

# CELL ********************

(spark.read.option("header", True).csv(DISRUPTIONS_SEED)
      .createOrReplaceTempView("seed_disruptions"))

dim_date = spark.sql("""
    WITH bounds AS (
        SELECT MIN(CAST(atl_sched_local AS DATE)) AS d0,
               MAX(CAST(atl_sched_local AS DATE)) AS d1
        FROM s_flights
    ),
    days AS (
        SELECT EXPLODE(SEQUENCE(d0, d1, INTERVAL 1 DAY)) AS date FROM bounds
    )
    SELECT
        CAST(DATE_FORMAT(date, 'yyyyMMdd') AS INT)   AS date_key,
        date,
        YEAR(date)                                   AS year,
        QUARTER(date)                                AS quarter,
        MONTH(date)                                  AS month,
        DATE_FORMAT(date, 'MMMM')                    AS month_name,
        DATE_FORMAT(date, 'yyyy-MM')                 AS year_month,
        DAY(date)                                    AS day_of_month,
        WEEKDAY(date) + 1                            AS day_of_week,   -- 1 = Monday
        DATE_FORMAT(date, 'EEEE')                    AS day_name,
        WEEKDAY(date) >= 5                           AS is_weekend,
        CASE WHEN MONTH(date) IN (12, 1, 2) THEN 'Winter'
             WHEN MONTH(date) IN (3, 4, 5)  THEN 'Spring'
             WHEN MONTH(date) IN (6, 7, 8)  THEN 'Summer'
             ELSE 'Fall' END                         AS season,
        x.disruption_name IS NOT NULL                AS is_disruption_day,
        x.disruption_name
    FROM days
    LEFT JOIN seed_disruptions x
           ON days.date BETWEEN CAST(x.start_date AS DATE) AND CAST(x.end_date AS DATE)
""")
save(dim_date, "dim_date")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. `dim_airline` (from the seed file)
# Built from the airlines that **actually appear** in the flights, LEFT JOINed to the seed. If a new airline code shows up that isn't in the seed, it isn't lost: it gets the name `Unknown (XX)`, and check D below lists it so you can add it to the seed.

# CELL ********************

seed = (spark.read.option("header", True).csv(AIRLINES_SEED))
seed.createOrReplaceTempView("seed_airlines")

dim_airline = spark.sql("""
    SELECT
        f.airline_code,
        COALESCE(s.airline_name, CONCAT('Unknown (', f.airline_code, ')')) AS airline_name,
        COALESCE(s.carrier_type, 'unknown')                                AS carrier_type
    FROM (SELECT DISTINCT airline AS airline_code FROM s_flights) f
    LEFT JOIN seed_airlines s ON f.airline_code = s.airline_code
""")
save(dim_airline, "dim_airline")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. `dim_airport`
# The airport at the **other end** of each ATL flight: the destination for departures, the origin for arrivals. For now it holds just the code; city and state can be added later from a reference file, without changing the fact table.

# CELL ********************

dim_airport = spark.sql("""
    SELECT DISTINCT
        CASE WHEN direction = 'departure' THEN dest ELSE origin END AS airport_code
    FROM s_flights
""")
save(dim_airport, "dim_airport")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. `dim_weather_hour`
# One row per hour, with every weather attribute **plus**:
# - `local_hour_of_day` and `part_of_day`, for comparing flights within the same time of day (the confounder we flagged),
# - the 3-hour look-back and `weather_condition` (the same rules as in Silver),
# - an **unknown member** row with key **−1**. Any flight whose hour has no weather row points here instead of to nothing. Reports then show "Unknown" rather than a blank, and every fact row joins to a real dimension row.

# CELL ********************

dim_weather_hour = spark.sql(f"""
    WITH lookback AS (
        SELECT *,
            MAX(CASE WHEN is_bad_weather  THEN 1 ELSE 0 END) OVER (
                ORDER BY hour_utc ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING) = 1 AS bad_weather_prev_3h,
            MAX(CASE WHEN is_thunderstorm THEN 1 ELSE 0 END) OVER (
                ORDER BY hour_utc ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING) = 1 AS thunderstorm_prev_3h
        FROM s_weather_hourly
    )
    SELECT
        CAST(DATE_FORMAT(hour_utc, 'yyyyMMddHH') AS INT)  AS weather_hour_key,
        hour_utc,
        hour_local,
        CAST(hour_local AS DATE)                          AS local_date,
        HOUR(hour_local)                                  AS local_hour_of_day,
        CASE WHEN HOUR(hour_local) < 6  THEN 'Night (0-5)'
             WHEN HOUR(hour_local) < 12 THEN 'Morning (6-11)'
             WHEN HOUR(hour_local) < 18 THEN 'Afternoon (12-17)'
             ELSE 'Evening (18-23)' END                   AS part_of_day,
        is_missing, n_reports, n_special_reports,
        min_visibility_km, max_wind_ms, max_gust_ms, precip_mm,
        is_thunderstorm, is_low_visibility, is_heavy_rain, is_strong_gust, is_snow_ice, is_bad_weather,
        bad_weather_prev_3h, thunderstorm_prev_3h,
        CASE WHEN is_missing          THEN 'unknown'
             WHEN is_bad_weather      THEN 'bad'
             WHEN bad_weather_prev_3h THEN 'after_bad'
             ELSE 'normal' END                            AS weather_condition
    FROM lookback
""")

unknown_row = spark.sql(f"""
    SELECT {UNKNOWN_KEY} AS weather_hour_key, CAST(NULL AS TIMESTAMP) AS hour_utc,
           CAST(NULL AS TIMESTAMP) AS hour_local, CAST(NULL AS DATE) AS local_date,
           CAST(NULL AS INT) AS local_hour_of_day, 'Unknown' AS part_of_day,
           TRUE AS is_missing, 0 AS n_reports, 0 AS n_special_reports,
           CAST(NULL AS DOUBLE) AS min_visibility_km, CAST(NULL AS DOUBLE) AS max_wind_ms,
           CAST(NULL AS DOUBLE) AS max_gust_ms, CAST(NULL AS DOUBLE) AS precip_mm,
           CAST(NULL AS BOOLEAN) AS is_thunderstorm, CAST(NULL AS BOOLEAN) AS is_low_visibility,
           CAST(NULL AS BOOLEAN) AS is_heavy_rain, CAST(NULL AS BOOLEAN) AS is_strong_gust,
           CAST(NULL AS BOOLEAN) AS is_snow_ice,
           CAST(NULL AS BOOLEAN) AS is_bad_weather, CAST(NULL AS BOOLEAN) AS bad_weather_prev_3h,
           CAST(NULL AS BOOLEAN) AS thunderstorm_prev_3h, 'unknown' AS weather_condition
""")
save(dim_weather_hour.unionByName(unknown_row), "dim_weather_hour")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. `fact_flight`
# One row per ATL flight, with:
# - **keys** to every dimension. `date_key` is the **ATL-side** local date: for a red-eye arriving at 6 a.m., that's the arrival date, consistent with the ATL perspective of the whole model,
# - **measures** as numbers *and* as 0/1 flags (`delayed_15_flag`, `cancelled_flag`), because averaging a 0/1 column gives a percentage directly in Power BI,
# - descriptive columns that belong to the flight itself (flight number, tail number, direction). These are called **degenerate dimensions**.

# CELL ********************

fact_flight = spark.sql(f"""
    SELECT
        CONCAT_WS('|', CAST(f.flight_date AS STRING), f.airline,
                  CAST(f.flight_number AS STRING), f.origin)          AS flight_id,
        CAST(DATE_FORMAT(f.atl_sched_local, 'yyyyMMdd') AS INT)        AS date_key,
        f.airline                                                      AS airline_code,
        CASE WHEN f.direction = 'departure' THEN f.dest ELSE f.origin END AS airport_code,
        COALESCE(w.weather_hour_key, {UNKNOWN_KEY})                    AS weather_hour_key,

        f.direction, f.flight_date, f.flight_number, f.tail_number, f.origin, f.dest,
        f.atl_sched_local, f.atl_actual_local, f.atl_sched_utc,
        HOUR(f.atl_sched_local)                                        AS sched_local_hour,

        f.atl_delay_min,
        CASE WHEN f.is_cancelled OR f.atl_is_delayed_15 IS NULL THEN NULL   -- unknown, not "on time"
             WHEN f.atl_is_delayed_15 THEN 1 ELSE 0 END                AS delayed_15_flag,
        CASE WHEN f.is_cancelled THEN 1 ELSE 0 END                     AS cancelled_flag,
        CASE WHEN f.is_diverted  THEN 1 ELSE 0 END                     AS diverted_flag,
        f.cancellation_code,
        f.dep_delay_min, f.arr_delay_min,
        f.carrier_delay_min, f.weather_delay_min, f.nas_delay_min,
        f.security_delay_min, f.late_aircraft_delay_min,
        f.taxi_out_min, f.taxi_in_min, f.distance_miles
    FROM s_flights f
    LEFT JOIN dim_weather_hour w
           ON CAST(DATE_FORMAT(f.atl_sched_hour_utc, 'yyyyMMddHH') AS INT) = w.weather_hour_key
""")
save(fact_flight, "fact_flight")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Checks
# **B** is **referential integrity**: every key in the fact must exist in its dimension. An "orphan" key means a flight that silently vanishes from any report filtered by that dimension. All four counts must be **0**.

# CELL ********************

# MAGIC %%sql
# MAGIC -- A. The fact has exactly one row per Silver flight, and flight_id is unique
# MAGIC SELECT
# MAGIC     (SELECT COUNT(*) FROM s_flights)                 AS silver_flights,
# MAGIC     (SELECT COUNT(*) FROM fact_flight)               AS fact_rows,
# MAGIC     (SELECT COUNT(DISTINCT flight_id) FROM fact_flight) AS distinct_flight_ids

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- B. Referential integrity: orphan keys (all must be 0)
# MAGIC SELECT
# MAGIC     (SELECT COUNT(*) FROM fact_flight f LEFT ANTI JOIN dim_date d         ON f.date_key = d.date_key)                 AS orphan_date,
# MAGIC     (SELECT COUNT(*) FROM fact_flight f LEFT ANTI JOIN dim_airline a      ON f.airline_code = a.airline_code)         AS orphan_airline,
# MAGIC     (SELECT COUNT(*) FROM fact_flight f LEFT ANTI JOIN dim_airport p      ON f.airport_code = p.airport_code)         AS orphan_airport,
# MAGIC     (SELECT COUNT(*) FROM fact_flight f LEFT ANTI JOIN dim_weather_hour w ON f.weather_hour_key = w.weather_hour_key) AS orphan_weather

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- C. Dimension keys are unique (each pair must match)
# MAGIC SELECT 'dim_date' AS dim, COUNT(*) AS rows_, COUNT(DISTINCT date_key) AS keys_ FROM dim_date
# MAGIC UNION ALL SELECT 'dim_airline', COUNT(*), COUNT(DISTINCT airline_code) FROM dim_airline
# MAGIC UNION ALL SELECT 'dim_airport', COUNT(*), COUNT(DISTINCT airport_code) FROM dim_airport
# MAGIC UNION ALL SELECT 'dim_weather_hour', COUNT(*), COUNT(DISTINCT weather_hour_key) FROM dim_weather_hour

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- D. Airlines at ATL, and any codes missing from the seed file
# MAGIC SELECT a.airline_code, a.airline_name, a.carrier_type, COUNT(*) AS flights
# MAGIC FROM fact_flight f JOIN dim_airline a ON f.airline_code = a.airline_code
# MAGIC GROUP BY a.airline_code, a.airline_name, a.carrier_type
# MAGIC ORDER BY flights DESC

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- E. The star in action: delay rate by part of day and weather (the confounder check)
# MAGIC SELECT w.part_of_day, w.weather_condition,
# MAGIC        COUNT(*) AS flights,
# MAGIC        ROUND(AVG(f.delayed_15_flag) * 100, 1) AS pct_delayed_15
# MAGIC FROM fact_flight f
# MAGIC JOIN dim_weather_hour w ON f.weather_hour_key = w.weather_hour_key
# MAGIC GROUP BY w.part_of_day, w.weather_condition
# MAGIC ORDER BY w.part_of_day, w.weather_condition

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
