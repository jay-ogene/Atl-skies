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
# META         },
# META         {
# META           "id": "e93aa2a0-d0c6-498f-a321-497d1ad79553"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_silver_weather
# **ATL Skies, Step 3.1: Silver weather**
# 
# Turns raw NOAA text (`lh_bronze.noaa_lcd_raw`) into two clean tables in `lh_silver`:
# 
# | Table | Grain | Purpose |
# |---|---|---|
# | `weather_obs` | one row per routine (FM-15) or special (FM-16) report | Typed, cleaned observations, times in UTC |
# | `weather_hourly` | **exactly one row per hour** | Worst conditions in each hour, plus bad-weather flags. Safe to join to flights |
# 
# **Strategy: full rebuild.** Weather is small (about 13,000 relevant rows per year), so each run rebuilds both tables from Bronze with `overwrite`. That's simple, and idempotent by design.
# 
# **Lakehouses:** default = **`lh_silver`**. Also add **`lh_bronze`** in the Explorer so this notebook can read it.

# MARKDOWN ********************

# ## 1. Parameters
# The bad-weather thresholds from the README, converted to the file's metric units (see `docs/data-notes.md`).
# The notebook finds the Bronze table whether or not `lh_bronze` uses schemas.

# PARAMETERS CELL ********************

BRONZE   = "lh_bronze"      # where the raw tables live
TIMEZONE = "America/New_York"

VIS_KM    = 4.828   # low visibility: under 3 miles
PRECIP_MM = 7.62    # heavy rain: 0.30 inches or more in the hour
GUST_MS   = 15.65   # strong gusts: 35 mph or more

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Make Spark's own clock UTC, so timestamp conversions behave the same everywhere
spark.conf.set("spark.sql.session.timeZone", "UTC")

def read_bronze(table):
    """Read a Bronze table whether or not the lakehouse uses schemas."""
    for name in (f"{BRONZE}.{table}", f"{BRONZE}.dbo.{table}"):
        try:
            return spark.table(name)
        except Exception:
            pass
    raise ValueError(f"Can't find {table} in {BRONZE}. Is {BRONZE} added to this notebook?")

# Give SQL a simple one-part name for the Bronze table
read_bronze("noaa_lcd_raw").createOrReplaceTempView("noaa_raw")
print("Bronze weather registered as noaa_raw")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. `weather_obs`: typed, cleaned observations
# Decisions from the data checks (see `docs/data-notes.md`):
# - **Keep only FM-15 and FM-16.** FM-12 overlaps with them, and SOD/SOM aren't hourly.
# - **Precipitation `T` = trace** (too little to measure) → stored as `0.0`, with `precip_is_trace = true` so the information isn't lost.
# - **Visibility suffixes:** `s` (suspect) and `V` (variable) are stripped to get the number, and kept in `visibility_flag`. These rows are mostly **low** visibility, exactly the fog events we care about, so they're kept, not dropped.
# - **Snow and ice:** any report whose present-weather codes include snow (`SN`), snow grains (`SG`), ice pellets (`PL`), freezing rain (`FZRA`) or freezing drizzle (`FZDZ`) flags the hour as `is_snow_ice`, which also counts as bad weather. Added in the refinement pass, after winter storms were found hiding under "low visibility".
# - **Times:** `DATE` is local Atlanta time (follows daylight saving), so it's converted to **UTC**. The repeated 01:52 hour on Nov 3 maps to a single UTC hour (a documented, accepted limitation).


# CELL ********************

weather_obs = spark.sql(f"""
    SELECT
        STATION                                                     AS station,
        TO_TIMESTAMP(DATE)                                          AS obs_time_local,
        TO_UTC_TIMESTAMP(TO_TIMESTAMP(DATE), '{TIMEZONE}')          AS obs_time_utc,
        TRIM(REPORT_TYPE)                                           AS report_type,
        HourlyPresentWeatherType                                    AS present_weather,

        CASE WHEN TRIM(HourlyPrecipitation) = 'T' THEN 0.0
             ELSE TRY_CAST(REGEXP_REPLACE(HourlyPrecipitation, '[^0-9.]', '') AS DOUBLE)
        END                                                         AS precip_mm,
        COALESCE(TRIM(HourlyPrecipitation) = 'T', FALSE)            AS precip_is_trace,

        TRY_CAST(REGEXP_REPLACE(HourlyVisibility, '[^0-9.]', '') AS DOUBLE) AS visibility_km,
        NULLIF(REGEXP_EXTRACT(HourlyVisibility, '([sV])$', 1), '')  AS visibility_flag,

        TRY_CAST(HourlyWindSpeed     AS DOUBLE)                     AS wind_speed_ms,
        TRY_CAST(HourlyWindGustSpeed AS DOUBLE)                     AS wind_gust_ms,
        TRY_CAST(HourlyWindDirection AS INT)                        AS wind_direction_deg,

        _source_file,
        _load_id
    FROM noaa_raw
    WHERE TRIM(REPORT_TYPE) IN ('FM-15', 'FM-16')
""")

(weather_obs.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable("weather_obs"))
print(f"weather_obs: {spark.table('weather_obs').count():,} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. `weather_hourly`: exactly one row per hour
# Three CTEs, read them top to bottom:
# 1. **`bounds`**: the first and last hour of data.
# 2. **`spine`**: every hour between them, generated with `SEQUENCE` + `EXPLODE`. This is the time spine, so missing hours can't disappear.
# 3. **`hourly`**: each hour's reports collapsed into one row, keeping the **worst** conditions.
# 
# Then the spine is **LEFT JOINed** to `hourly`: every hour stays, and hours with no reports get `is_missing = true`.
# For missing hours, the weather flags are **null (unknown)**, not false. We don't know the weather was fine, so we don't claim it was.

# CELL ********************

weather_hourly = spark.sql(f"""
    WITH bounds AS (
        SELECT DATE_TRUNC('HOUR', MIN(obs_time_utc)) AS start_hour,
               DATE_TRUNC('HOUR', MAX(obs_time_utc)) AS end_hour
        FROM weather_obs
    ),
    spine AS (
        SELECT EXPLODE(SEQUENCE(start_hour, end_hour, INTERVAL 1 HOUR)) AS hour_utc
        FROM bounds
    ),
    hourly AS (
        SELECT
            DATE_TRUNC('HOUR', obs_time_utc)                               AS hour_utc,
            COUNT(*)                                                       AS n_reports,
            SUM(CASE WHEN report_type = 'FM-16' THEN 1 ELSE 0 END)         AS n_special_reports,
            MAX(CASE WHEN present_weather LIKE '%TS%' THEN 1 ELSE 0 END)   AS any_thunderstorm,
            MAX(CASE WHEN present_weather RLIKE '(SN|SG|PL|FZRA|FZDZ)' THEN 1 ELSE 0 END) AS any_snow_ice,
            MIN(visibility_km)                                             AS min_visibility_km,
            MAX(wind_speed_ms)                                             AS max_wind_ms,
            MAX(wind_gust_ms)                                              AS max_gust_ms,
            MAX(CASE WHEN report_type = 'FM-15' THEN precip_mm END)        AS precip_mm
        FROM weather_obs
        GROUP BY DATE_TRUNC('HOUR', obs_time_utc)
    )
    SELECT
        s.hour_utc,
        FROM_UTC_TIMESTAMP(s.hour_utc, '{TIMEZONE}')                       AS hour_local,
        h.hour_utc IS NULL                                                 AS is_missing,
        COALESCE(h.n_reports, 0)                                           AS n_reports,
        COALESCE(h.n_special_reports, 0)                                   AS n_special_reports,
        h.min_visibility_km,
        h.max_wind_ms,
        h.max_gust_ms,
        h.precip_mm,

        CASE WHEN h.hour_utc IS NULL THEN NULL ELSE h.any_thunderstorm = 1 END  AS is_thunderstorm,
        CASE WHEN h.hour_utc IS NULL THEN NULL ELSE h.any_snow_ice = 1 END      AS is_snow_ice,
        CASE WHEN h.hour_utc IS NULL THEN NULL
             ELSE COALESCE(h.min_visibility_km < {VIS_KM}, FALSE) END     AS is_low_visibility,
        CASE WHEN h.hour_utc IS NULL THEN NULL
             ELSE COALESCE(h.precip_mm >= {PRECIP_MM}, FALSE) END         AS is_heavy_rain,
        CASE WHEN h.hour_utc IS NULL THEN NULL
             ELSE COALESCE(h.max_gust_ms >= {GUST_MS}, FALSE) END         AS is_strong_gust
    FROM spine s
    LEFT JOIN hourly h ON s.hour_utc = h.hour_utc
""")

# The overall flag: bad weather if ANY condition is true (null if the hour is missing)
weather_hourly = weather_hourly.selectExpr(
    "*",
    """CASE WHEN is_missing THEN NULL
            ELSE is_thunderstorm OR is_low_visibility OR is_heavy_rain OR is_strong_gust OR is_snow_ice
       END AS is_bad_weather"""
)

(weather_hourly.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable("weather_hourly"))
print(f"weather_hourly: {spark.table('weather_hourly').count():,} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Quality checks
# **Check A is the one that matters most:** if `total_rows` ≠ `distinct_hours`, some hour appears twice, and joining flights to it would duplicate them.

# CELL ********************

# MAGIC %%sql
# MAGIC -- A. Exactly one row per hour?
# MAGIC SELECT COUNT(*) AS total_rows, COUNT(DISTINCT hour_utc) AS distinct_hours,
# MAGIC        MIN(hour_local) AS first_hour, MAX(hour_local) AS last_hour
# MAGIC FROM weather_hourly

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- B. Which hours have no weather reports at all?
# MAGIC SELECT hour_local, hour_utc
# MAGIC FROM weather_hourly
# MAGIC WHERE is_missing
# MAGIC ORDER BY hour_utc

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- C. Bad-weather hours per month, by type
# MAGIC SELECT DATE_FORMAT(hour_local, 'yyyy-MM')                   AS month,
# MAGIC        SUM(CASE WHEN is_bad_weather    THEN 1 ELSE 0 END)   AS bad_hours,
# MAGIC        SUM(CASE WHEN is_thunderstorm   THEN 1 ELSE 0 END)   AS thunderstorm,
# MAGIC        SUM(CASE WHEN is_low_visibility THEN 1 ELSE 0 END)   AS low_visibility,
# MAGIC        SUM(CASE WHEN is_heavy_rain     THEN 1 ELSE 0 END)   AS heavy_rain,
# MAGIC        SUM(CASE WHEN is_strong_gust    THEN 1 ELSE 0 END)   AS strong_gust,
# MAGIC        SUM(CASE WHEN is_snow_ice       THEN 1 ELSE 0 END)   AS snow_ice
# MAGIC FROM weather_hourly
# MAGIC GROUP BY DATE_FORMAT(hour_local, 'yyyy-MM')
# MAGIC ORDER BY month

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- D. Spot check: the stormiest day you found with DuckDB (Jan 9, 2024)
# MAGIC SELECT hour_local, n_reports, n_special_reports, is_thunderstorm,
# MAGIC        min_visibility_km, max_gust_ms, precip_mm, is_bad_weather
# MAGIC FROM weather_hourly
# MAGIC WHERE CAST(hour_local AS DATE) = '2024-01-09'
# MAGIC ORDER BY hour_local

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- E. Which snow and ice codes did the flag catch? (check the pattern matched real codes)
# MAGIC SELECT present_weather, COUNT(*) AS reports
# MAGIC FROM weather_obs
# MAGIC WHERE present_weather RLIKE '(SN|SG|PL|FZRA|FZDZ)'
# MAGIC GROUP BY present_weather
# MAGIC ORDER BY reports DESC
# MAGIC LIMIT 20

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
