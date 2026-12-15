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

# # nb_silver_flights
# **ATL Skies, Step 3.2: Silver flights**
# 
# Turns raw BTS text (`bts_flights_raw`, all U.S. flights) into clean ATL flights in `lh_silver`:
# 
# | Table | Contents |
# |---|---|
# | `flights` | One row per ATL flight (departing **or** arriving), typed, with real timestamps and an "ATL side" view |
# | `flights_quarantine` | Rows that failed a quality rule, **with the reason**, kept for inspection rather than silently dropped |
# 
# **Strategy: full rebuild** from Bronze on each run (`overwrite`). It's idempotent by design; incremental processing can come later if it gets slow.
# 
# **Lakehouses:** default = **`lh_silver`**, plus **`lh_bronze`** added in the Explorer.

# MARKDOWN ********************

# ## 1. Parameters

# PARAMETERS CELL ********************

BRONZE   = "lh_bronze.dbo"     # lakehouses use schemas (see data notes)
AIRPORT  = "ATL"
TIMEZONE = "America/New_York"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.conf.set("spark.sql.session.timeZone", "UTC")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Type and enrich
# Read the CTEs top to bottom:
# 1. **`src`**: only flights touching ATL. Filtering is a business rule, so it happens here in Silver, not in Bronze.
# 2. **`typed`**: text → numbers, booleans and dates. `hhmm` times padded to 4 digits (`856` → `0856`) and converted to **minutes after midnight**.
# 3. **`timed`**: real timestamps:
#    - **Scheduled departure** = flight date + scheduled minutes.
#    - **Scheduled arrival:** if the arrival clock time is *earlier* than the departure clock time, the flight landed the **next day** (a red-eye). This rule is safe for flights **into ATL**: BTS covers U.S. domestic flights, and none arrive in Atlanta "before" they left.
#    - **Actual times = scheduled time + delay minutes.** We deliberately **don't** use `DepTime`/`ArrTime`. A flight scheduled for 23:30 that leaves 70 minutes late has `DepTime = 0040`, which naively looks like 00:40 on the *same* day, **before** it was scheduled. Adding the delay crosses midnight correctly.
# 4. **`atl_side`**: one consistent view of what happened **at ATL**, whichever direction the flight went: the departure time for departures, the arrival time for arrivals. Both are in Atlanta time, so they convert to UTC cleanly. This is what joins to weather in Step 3.3.


# CELL ********************

# Read Bronze through the DataFrame API (handles schema-enabled lakehouses),
# then expose it to SQL under a simple one-part name
spark.table(f"{BRONZE}.bts_flights_raw").createOrReplaceTempView("bts_raw")
spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW flights_enriched AS
    WITH src AS (
        SELECT *
        FROM bts_raw
        WHERE Origin = '{AIRPORT}' OR Dest = '{AIRPORT}'
    ),
    typed AS (
        SELECT
            TRY_CAST(FlightDate AS DATE)                                      AS flight_date,
            NULLIF(TRIM(Reporting_Airline), '')                               AS airline,
            TRY_CAST(TRY_CAST(Flight_Number_Reporting_Airline AS DOUBLE) AS INT) AS flight_number,
            NULLIF(TRIM(Tail_Number), '')                                     AS tail_number,
            Origin                                                            AS origin,
            Dest                                                              AS dest,
            CASE WHEN Origin = '{AIRPORT}' THEN 'departure' ELSE 'arrival' END AS direction,

            LPAD(TRIM(CRSDepTime), 4, '0')                                    AS crs_dep_hhmm,
            LPAD(TRIM(CRSArrTime), 4, '0')                                    AS crs_arr_hhmm,

            TRY_CAST(DepDelay AS DOUBLE)                                      AS dep_delay_min,
            TRY_CAST(ArrDelay AS DOUBLE)                                      AS arr_delay_min,
            TRY_CAST(DepDel15 AS DOUBLE) = 1                                  AS dep_del15,
            TRY_CAST(ArrDel15 AS DOUBLE) = 1                                  AS arr_del15,
            COALESCE(TRY_CAST(Cancelled AS DOUBLE) = 1, FALSE)                AS is_cancelled,
            NULLIF(TRIM(CancellationCode), '')                                AS cancellation_code,
            COALESCE(TRY_CAST(Diverted AS DOUBLE) = 1, FALSE)                 AS is_diverted,

            TRY_CAST(CarrierDelay      AS DOUBLE)                             AS carrier_delay_min,
            TRY_CAST(WeatherDelay      AS DOUBLE)                             AS weather_delay_min,
            TRY_CAST(NASDelay          AS DOUBLE)                             AS nas_delay_min,
            TRY_CAST(SecurityDelay     AS DOUBLE)                             AS security_delay_min,
            TRY_CAST(LateAircraftDelay AS DOUBLE)                             AS late_aircraft_delay_min,

            TRY_CAST(TaxiOut  AS DOUBLE)                                      AS taxi_out_min,
            TRY_CAST(TaxiIn   AS DOUBLE)                                      AS taxi_in_min,
            TRY_CAST(Distance AS DOUBLE)                                      AS distance_miles,

            _source_file, _load_id, _ingested_at
        FROM src
    ),
    minutes AS (
        SELECT *,
            CASE WHEN crs_dep_hhmm RLIKE '^[0-9]{{4}}$'
                  AND CAST(SUBSTR(crs_dep_hhmm, 1, 2) AS INT) <= 24
                  AND CAST(SUBSTR(crs_dep_hhmm, 3, 2) AS INT) <= 59
                 THEN CAST(SUBSTR(crs_dep_hhmm, 1, 2) AS INT) * 60 + CAST(SUBSTR(crs_dep_hhmm, 3, 2) AS INT)
            END AS crs_dep_min,
            CASE WHEN crs_arr_hhmm RLIKE '^[0-9]{{4}}$'
                  AND CAST(SUBSTR(crs_arr_hhmm, 1, 2) AS INT) <= 24
                  AND CAST(SUBSTR(crs_arr_hhmm, 3, 2) AS INT) <= 59
                 THEN CAST(SUBSTR(crs_arr_hhmm, 1, 2) AS INT) * 60 + CAST(SUBSTR(crs_arr_hhmm, 3, 2) AS INT)
            END AS crs_arr_min
        FROM typed
    ),
    timed AS (
        SELECT *,
            TIMESTAMPADD(MINUTE, crs_dep_min, CAST(flight_date AS TIMESTAMP))                AS sched_dep_local,
            TIMESTAMPADD(MINUTE,
                crs_arr_min + CASE WHEN crs_arr_min < crs_dep_min THEN 1440 ELSE 0 END,
                CAST(flight_date AS TIMESTAMP))                                            AS sched_arr_local
        FROM minutes
    ),
    actuals AS (
        SELECT *,
            TIMESTAMPADD(MINUTE, CAST(dep_delay_min AS INT), sched_dep_local)              AS actual_dep_local,
            TIMESTAMPADD(MINUTE, CAST(arr_delay_min AS INT), sched_arr_local)              AS actual_arr_local
        FROM timed
    ),
    atl_side AS (
        SELECT *,
            CASE direction WHEN 'departure' THEN sched_dep_local  ELSE sched_arr_local  END AS atl_sched_local,
            CASE direction WHEN 'departure' THEN actual_dep_local ELSE actual_arr_local END AS atl_actual_local,
            CASE direction WHEN 'departure' THEN dep_delay_min    ELSE arr_delay_min    END AS atl_delay_min,
            CASE direction WHEN 'departure' THEN dep_del15        ELSE arr_del15        END AS atl_is_delayed_15
        FROM actuals
    )
    SELECT *,
        TO_UTC_TIMESTAMP(atl_sched_local,  '{TIMEZONE}')                    AS atl_sched_utc,
        TO_UTC_TIMESTAMP(atl_actual_local, '{TIMEZONE}')                    AS atl_actual_utc,
        DATE_TRUNC('HOUR', TO_UTC_TIMESTAMP(atl_sched_local, '{TIMEZONE}')) AS atl_sched_hour_utc
    FROM atl_side
""")
print(f"ATL flight rows from Bronze: {spark.table('flights_enriched').count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Quality rules and duplicates
# Every row gets a `dq_issue`: **null = passed**, otherwise the reason it failed.
# Duplicates are found with **`ROW_NUMBER()` over the natural key** (date + airline + flight number + origin). If the same flight appears more than once, the most recently loaded copy wins, and the others go to quarantine as `duplicate`.
# 
# *Why quarantine instead of delete:* a deleted row is gone without a trace. A quarantined row can be counted, inspected and, if a rule was wrong, fixed and released.

# CELL ********************


spark.sql("""
    CREATE OR REPLACE TEMP VIEW flights_checked AS
    WITH ranked AS (
        SELECT *,
            ROW_NUMBER() OVER (
                PARTITION BY flight_date, airline, flight_number, origin
                ORDER BY _ingested_at DESC
            ) AS dup_rank
        FROM flights_enriched
    )
    SELECT *,
        CASE
            WHEN flight_date IS NULL                          THEN 'invalid flight_date'
            WHEN airline IS NULL OR flight_number IS NULL     THEN 'missing airline or flight number'
            WHEN crs_dep_min IS NULL OR crs_arr_min IS NULL   THEN 'invalid scheduled time'
            WHEN NOT is_cancelled AND NOT is_diverted
                 AND atl_delay_min IS NULL                    THEN 'missing delay on a completed flight'
            WHEN dup_rank > 1                                 THEN 'duplicate'
        END AS dq_issue
    FROM ranked
""")

flights = spark.sql("SELECT * FROM flights_checked WHERE dq_issue IS NULL").drop("dup_rank", "dq_issue")
quarantine = spark.sql("""
    SELECT dq_issue, flight_date, airline, flight_number, origin, dest,
           crs_dep_hhmm, crs_arr_hhmm, atl_delay_min, is_cancelled, is_diverted,
           _source_file, _load_id, CURRENT_TIMESTAMP() AS _quarantined_at
    FROM flights_checked
    WHERE dq_issue IS NOT NULL
""")

for df, name in [(flights, "flights"), (quarantine, "flights_quarantine")]:
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true").saveAsTable(name))
    print(f"{name}: {spark.table(name).count():,} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Checks
# **A** is reconciliation: every ATL row in Bronze must end up in exactly one place, so `bronze_atl_rows = flights + quarantine`.

# CELL ********************

# MAGIC %%sql
# MAGIC -- A. Reconciliation: nothing lost, nothing invented
# MAGIC SELECT
# MAGIC     (SELECT COUNT(*) FROM flights_enriched)    AS bronze_atl_rows,
# MAGIC     (SELECT COUNT(*) FROM flights)             AS flights,
# MAGIC     (SELECT COUNT(*) FROM flights_quarantine)  AS quarantined

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- B. Natural key is unique in flights
# MAGIC SELECT COUNT(*) AS total_rows,
# MAGIC        COUNT(DISTINCT flight_date, airline, flight_number, origin) AS distinct_keys
# MAGIC FROM flights

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- C. Why were rows quarantined?
# MAGIC SELECT dq_issue, COUNT(*) AS n
# MAGIC FROM flights_quarantine
# MAGIC GROUP BY dq_issue
# MAGIC ORDER BY n DESC

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- D. Sanity: one month of ATL in numbers
# MAGIC SELECT direction,
# MAGIC        COUNT(*)                                                         AS flights,
# MAGIC        ROUND(COUNT(*) / COUNT(DISTINCT flight_date), 0)                 AS per_day,
# MAGIC        ROUND(AVG(CASE WHEN is_cancelled THEN 1.0 ELSE 0 END) * 100, 2)  AS pct_cancelled,
# MAGIC        ROUND(AVG(CASE WHEN atl_is_delayed_15 THEN 1.0 ELSE 0 END) * 100, 1) AS pct_delayed_15,
# MAGIC        ROUND(AVG(atl_delay_min), 1)                                     AS avg_delay_min
# MAGIC FROM flights
# MAGIC GROUP BY direction

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- E. Data note F4: are delay causes filled ONLY for flights 15+ minutes late (on arrival)?
# MAGIC SELECT
# MAGIC     CASE WHEN arr_delay_min >= 15 THEN 'arrived 15+ late' ELSE 'not 15+ late' END AS arrival_group,
# MAGIC     COUNT(*)                                                              AS flights,
# MAGIC     SUM(CASE WHEN weather_delay_min IS NOT NULL THEN 1 ELSE 0 END)        AS cause_filled
# MAGIC FROM flights
# MAGIC WHERE NOT is_cancelled AND NOT is_diverted
# MAGIC GROUP BY 1

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- F. Midnight check: delayed departures that actually left the NEXT day
# MAGIC SELECT flight_date, airline, flight_number, crs_dep_hhmm, dep_delay_min,
# MAGIC        sched_dep_local, actual_dep_local
# MAGIC FROM flights
# MAGIC WHERE direction = 'departure' AND CAST(actual_dep_local AS DATE) > flight_date
# MAGIC ORDER BY dep_delay_min DESC
# MAGIC LIMIT 10

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- E. Are delay causes filled ONLY for flights 15+ minutes late (on arrival)?
# MAGIC SELECT
# MAGIC     CASE WHEN arr_delay_min >= 15 THEN 'arrived 15+ late' ELSE 'not 15+ late' END AS arrival_group,
# MAGIC     COUNT(*)                                                              AS flights,
# MAGIC     SUM(CASE WHEN weather_delay_min IS NOT NULL THEN 1 ELSE 0 END)        AS cause_filled
# MAGIC FROM flights
# MAGIC WHERE NOT is_cancelled AND NOT is_diverted
# MAGIC GROUP BY 1

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
