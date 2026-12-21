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

# # nb_gold_q4_propagation
# **ATL Skies, Step 4.4: how delays spread from plane to plane (question 4)**
# 
# When a plane lands at ATL late, its **next departure** is at risk. Whether that departure leaves late depends on the **buffer**, meaning how much scheduled time sits between landing and leaving.
# 
# | Table | Grain | Answers |
# |---|---|---|
# | `aircraft_turns` | one **turn**: a plane's arrival at ATL paired with its next departure from ATL | The building block: inbound delay, buffer, outbound delay |
# | `agg_propagation_summary` | inbound weather condition | How often a late arrival makes the next departure late, and how many departures that explains |
# | `agg_propagation_by_buffer` | buffer size × inbound late or on time | **How much buffer absorbs a late arrival** |
# | `agg_delay_by_leg_of_day` | a plane's 1st, 2nd, 3rd… departure from ATL that day | Whether delays **snowball** through an aircraft's day |
# 
# **Lakehouse:** default = **`lh_gold`** only.

# MARKDOWN ********************

# ## 1. Parameters

# PARAMETERS CELL ********************

MIN_TURN_MIN    = 35    # roughly the minimum time to unload, clean, board and refuel a narrowbody
MAX_TURN_HOURS  = 6     # longer gaps = the plane was parked, not turned
MIN_FLIGHTS     = 300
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

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. `aircraft_turns`: pair each arrival with the plane's next departure
# **The technique: `LAG()` over each tail number.** Every completed ATL flight with a tail number is put in time order **per aircraft** (`PARTITION BY tail_number ORDER BY atl_sched_utc`). For each **departure**, `LAG()` looks one row back at that same plane's previous ATL event. If that was an **arrival**, the two form a turn.
# 
# **Quality guards, each a real data problem:**
# - **Cancelled or diverted flights are excluded.** When a flight is cancelled, airlines often swap aircraft, so the pairing would be wrong.
# - **Scheduled gaps under 20 minutes or over `MAX_TURN_HOURS` are dropped.** Under 20 minutes is impossible; over 6 hours means an overnight or parked plane.
# - **"Tail swaps":** if the "next departure" actually left **before** the inbound plane landed, the airline used a different aircraft than the schedule says. These are counted (check A) and excluded.
# 
# **Propagated delay:** the outbound flight left 15+ minutes late **and** the inbound plane landed late enough to use up the buffer beyond the minimum turn time:
# `inbound delay > scheduled turn − MIN_TURN_MIN`.


# CELL ********************

turns = spark.sql(f"""
    WITH atl_events AS (
        SELECT f.flight_id, f.tail_number, f.direction, f.airline_code,
               f.atl_sched_utc, f.atl_sched_local,
               f.atl_actual_local, f.arr_delay_min, f.dep_delay_min, f.delayed_15_flag,
               f.late_aircraft_delay_min, w.weather_condition, w.is_bad_weather
        FROM fact_flight f
        JOIN dim_weather_hour w ON f.weather_hour_key = w.weather_hour_key
        JOIN dim_date d         ON f.date_key = d.date_key
        WHERE f.tail_number IS NOT NULL AND f.cancelled_flag = 0 AND f.diverted_flag = 0
          AND {'NOT d.is_disruption_day' if EXCLUDE_DISRUPTIONS else 'TRUE'}
    ),
    sequenced AS (
        SELECT *,
            LAG(direction)         OVER w AS prev_direction,
            LAG(flight_id)         OVER w AS prev_flight_id,
            LAG(atl_sched_utc)     OVER w AS prev_sched_utc,
            LAG(atl_actual_local)  OVER w AS prev_actual_local,
            LAG(arr_delay_min)     OVER w AS prev_arr_delay_min,
            LAG(delayed_15_flag)   OVER w AS prev_delayed_15,
            LAG(weather_condition) OVER w AS prev_weather_condition
        FROM atl_events
        WINDOW w AS (PARTITION BY tail_number ORDER BY atl_sched_utc)
    ),
    paired AS (
        SELECT
            tail_number, airline_code,
            prev_flight_id                                                   AS inbound_flight_id,
            flight_id                                                        AS outbound_flight_id,
            prev_sched_utc                                                   AS inbound_sched_arr_utc,
            atl_sched_utc                                                    AS outbound_sched_dep_utc,
            atl_sched_local                                                  AS outbound_sched_dep_local,
            CAST((UNIX_TIMESTAMP(atl_sched_utc) - UNIX_TIMESTAMP(prev_sched_utc)) / 60 AS INT) AS scheduled_turn_min,
            prev_arr_delay_min                                               AS inbound_arr_delay_min,
            dep_delay_min                                                    AS outbound_dep_delay_min,
            prev_delayed_15                                                  AS inbound_late_15,
            delayed_15_flag                                                  AS outbound_late_15,
            late_aircraft_delay_min                                          AS outbound_bts_late_aircraft_min,
            prev_weather_condition                                           AS inbound_weather_condition,
            atl_actual_local < prev_actual_local                             AS is_tail_swap
        FROM sequenced
        WHERE direction = 'departure' AND prev_direction = 'arrival'
    )
    SELECT *,
        CASE WHEN scheduled_turn_min < 45  THEN '1: under 45 min'
             WHEN scheduled_turn_min < 60  THEN '2: 45-59 min'
             WHEN scheduled_turn_min < 90  THEN '3: 60-89 min'
             WHEN scheduled_turn_min < 120 THEN '4: 90-119 min'
             ELSE '5: 120+ min' END                                          AS buffer_bucket,
        CASE WHEN outbound_late_15 = 1
              AND inbound_arr_delay_min > scheduled_turn_min - {MIN_TURN_MIN}
             THEN 1 ELSE 0 END                                               AS is_propagated
    FROM paired
    WHERE scheduled_turn_min BETWEEN 20 AND {MAX_TURN_HOURS} * 60
""")
save(turns, "aircraft_turns")
spark.table("aircraft_turns").filter("NOT is_tail_swap").createOrReplaceTempView("good_turns")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. `agg_propagation_summary`: Q4 in numbers
# Split by the **weather when the inbound plane landed**, which connects Q4 back to the weather question: does bad weather start chains of late planes?
# 
# `bts_late_aircraft_share` is an **independent cross-check**: BTS's own "late aircraft" delay cause, recorded by the airlines. Two different methods pointing the same way makes the finding far more credible.

# CELL ********************

summary = spark.sql("""
    SELECT
        COALESCE(inbound_weather_condition, 'All')                                  AS inbound_weather,
        COUNT(*)                                                                     AS turns,
        ROUND(AVG(inbound_late_15) * 100, 1)                                         AS pct_inbound_late,
        ROUND(AVG(CASE WHEN inbound_late_15 = 1 THEN outbound_late_15 END) * 100, 1) AS pct_outbound_late_if_inbound_late,
        ROUND(AVG(CASE WHEN inbound_late_15 = 0 THEN outbound_late_15 END) * 100, 1) AS pct_outbound_late_if_inbound_on_time,
        SUM(outbound_late_15)                                                        AS outbound_late_flights,
        SUM(is_propagated)                                                           AS propagated_late_flights,
        ROUND(SUM(is_propagated) * 100.0 / NULLIF(SUM(outbound_late_15), 0), 1)       AS pct_of_late_departures_propagated,
        ROUND(AVG(CASE WHEN outbound_late_15 = 1
                       THEN CASE WHEN outbound_bts_late_aircraft_min > 0 THEN 1.0 ELSE 0 END END) * 100, 1)
                                                                                     AS bts_late_aircraft_share
    FROM good_turns
    GROUP BY GROUPING SETS ((inbound_weather_condition), ())
""")
save(summary, "agg_propagation_summary")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. `agg_propagation_by_buffer`: how much buffer absorbs a late arrival
# `absorbed_min` = average inbound delay − average outbound delay: how many minutes of lateness the turn **soaked up**. Short turns can't absorb much; long ones swallow most of it. This is exactly the trade-off airlines make between using aircraft hard (short turns) and staying on time (padding).

# CELL ********************

by_buffer = spark.sql(f"""
    SELECT
        buffer_bucket,
        CASE WHEN inbound_late_15 = 1 THEN 'inbound late 15+' ELSE 'inbound on time' END AS inbound_status,
        COUNT(*)                                            AS turns,
        ROUND(AVG(outbound_late_15) * 100, 1)               AS pct_outbound_late,
        ROUND(AVG(inbound_arr_delay_min), 1)                AS avg_inbound_delay_min,
        ROUND(AVG(outbound_dep_delay_min), 1)               AS avg_outbound_delay_min,
        ROUND(AVG(inbound_arr_delay_min) - AVG(outbound_dep_delay_min), 1) AS absorbed_min,
        COUNT(*) >= {MIN_FLIGHTS}                           AS is_reliable
    FROM good_turns
    GROUP BY buffer_bucket, CASE WHEN inbound_late_15 = 1 THEN 'inbound late 15+' ELSE 'inbound on time' END
""")
save(by_buffer, "agg_propagation_by_buffer")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. `agg_delay_by_leg_of_day`: do delays snowball?
# Each aircraft's departures from ATL on a given local day are numbered **1st, 2nd, 3rd…** with `ROW_NUMBER()`. If delays snowball, later legs are late more often. Delta's hub planes often pass through ATL several times a day.

# CELL ********************

by_leg = spark.sql(f"""
    WITH legs AS (
        SELECT f.tail_number, f.delayed_15_flag, f.dep_delay_min,
               ROW_NUMBER() OVER (PARTITION BY f.tail_number, CAST(f.atl_sched_local AS DATE)
                                  ORDER BY f.atl_sched_utc) AS leg
        FROM fact_flight f
        JOIN dim_date d ON f.date_key = d.date_key
        WHERE f.direction = 'departure' AND f.tail_number IS NOT NULL
          AND f.cancelled_flag = 0 AND f.diverted_flag = 0
          AND {'NOT d.is_disruption_day' if EXCLUDE_DISRUPTIONS else 'TRUE'}
    )
    SELECT
        CASE WHEN leg >= 5 THEN '5+' ELSE CAST(leg AS STRING) END   AS departure_of_day,
        COUNT(*)                                                    AS departures,
        ROUND(AVG(delayed_15_flag) * 100, 1)                        AS pct_delayed_15,
        PERCENTILE_APPROX(dep_delay_min, 0.5)                       AS median_dep_delay_min,
        COUNT(*) >= {MIN_FLIGHTS}                                   AS is_reliable
    FROM legs
    GROUP BY CASE WHEN leg >= 5 THEN '5+' ELSE CAST(leg AS STRING) END
""")
save(by_leg, "agg_delay_by_leg_of_day")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. Results

# CELL ********************

# MAGIC %%sql
# MAGIC -- A. How many turns, and how many were tail swaps (excluded)?
# MAGIC SELECT COUNT(*) AS turns,
# MAGIC        SUM(CASE WHEN is_tail_swap THEN 1 ELSE 0 END) AS tail_swaps,
# MAGIC        ROUND(AVG(CASE WHEN is_tail_swap THEN 1.0 ELSE 0 END) * 100, 2) AS pct_tail_swaps,
# MAGIC        PERCENTILE_APPROX(scheduled_turn_min, 0.5) AS median_scheduled_turn_min
# MAGIC FROM aircraft_turns

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- B. THE ANSWER TO Q4
# MAGIC SELECT * FROM agg_propagation_summary
# MAGIC ORDER BY CASE inbound_weather WHEN 'All' THEN 0 WHEN 'normal' THEN 1 WHEN 'bad' THEN 2 WHEN 'after_bad' THEN 3 ELSE 4 END

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- C. How much buffer absorbs a late arrival
# MAGIC SELECT * FROM agg_propagation_by_buffer
# MAGIC ORDER BY buffer_bucket, inbound_status

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- D. Do delays snowball through an aircraft's day?
# MAGIC SELECT * FROM agg_delay_by_leg_of_day ORDER BY departure_of_day

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
