-- Fabric notebook source

-- METADATA ********************

-- META {
-- META   "kernel_info": {
-- META     "name": "synapse_pyspark"
-- META   },
-- META   "dependencies": {
-- META     "lakehouse": {
-- META       "default_lakehouse": "e93aa2a0-d0c6-498f-a321-497d1ad79553",
-- META       "default_lakehouse_name": "lh_bronze",
-- META       "default_lakehouse_workspace_id": "d7ae072e-dae4-4923-911f-1f31133c53b7",
-- META       "known_lakehouses": [
-- META         {
-- META           "id": "e93aa2a0-d0c6-498f-a321-497d1ad79553"
-- META         }
-- META       ]
-- META     }
-- META   }
-- META }

-- CELL ********************

-- Welcome to your new notebook
-- Type here in the cell editor to add code!
--%%sql
-- Values that are NOT plain numbers, per column
SELECT 'precipitation' AS col, HourlyPrecipitation AS value, COUNT(*) AS n
FROM noaa_lcd_raw
WHERE HourlyPrecipitation IS NOT NULL AND TRY_CAST(HourlyPrecipitation AS DOUBLE) IS NULL
GROUP BY HourlyPrecipitation
UNION ALL
SELECT 'visibility', HourlyVisibility, COUNT(*)
FROM noaa_lcd_raw
WHERE HourlyVisibility IS NOT NULL AND TRY_CAST(HourlyVisibility AS DOUBLE) IS NULL
GROUP BY HourlyVisibility
UNION ALL
SELECT 'gust', HourlyWindGustSpeed, COUNT(*)
FROM noaa_lcd_raw
WHERE HourlyWindGustSpeed IS NOT NULL AND TRY_CAST(HourlyWindGustSpeed AS DOUBLE) IS NULL
GROUP BY HourlyWindGustSpeed
ORDER BY col, n DESC

-- METADATA ********************

-- META {
-- META   "language": "sparksql",
-- META   "language_group": "synapse_pyspark"
-- META }

-- CELL ********************

--%%sql
-- End of daylight saving: does 01:52 appear twice?
SELECT DATE, REPORT_TYPE
FROM noaa_lcd_raw
WHERE DATE LIKE '2024-11-03T0%' AND REPORT_TYPE LIKE '%FM-15%'
ORDER BY DATE

-- METADATA ********************

-- META {
-- META   "language": "sparksql",
-- META   "language_group": "synapse_pyspark"
-- META }
