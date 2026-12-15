# Data Notes & Decisions Log

What I found in the source data, and the design decisions each finding led to.
Updated as the project progresses. Newest sections are at the bottom.

---

## Step 2.1: Source exploration (Dec 2026)

Explored one month of BTS flight data (January 2024) in Excel, and the full 2024 NOAA weather file for ATL with DuckDB (SQL run locally on the CSV, no cloud cost).

### Sources

| Source | File pattern | Grain |
|---|---|---|
| BTS Reporting Carrier On-Time Performance | `https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{YYYY}_{M}.zip` | One row per flight, all U.S. airports, one file per month |
| NOAA Local Climatological Data v2 (LCDv2), station **USW00013874** (ATL) | `https://www.ncei.noaa.gov/oa/local-climatological-data/v2/access/{YYYY}/LCD_USW00013874_{YYYY}.csv` | One row per weather report, one file per year |

---

### BTS flight data: findings

| # | Finding | Decision (Silver) |
|---|---|---|
| F1 | `CRSDepTime`, `DepTime`, `CRSArrTime` and `ArrTime` are integers in **hhmm** format with the leading zero dropped (`856` = 08:56). Times are **local to each airport**, so departures and arrivals can be in different time zones. `2400` can appear, meaning midnight. | Combine `FlightDate` + hhmm into a real timestamp. Handle `2400`. Store both a local timestamp and a UTC timestamp. |
| F2 | Cancelled flights (`Cancelled = 1`) have **empty** `DepTime`, `DepDelay` and `DepDelayMinutes`. | Keep cancelled flights, flagged `is_cancelled = true`. Leave delay values **null**, never 0. Treating them as 0 would make storm days look on time. |
| F3 | Arrival columns (`CRSArrTime`, `ArrTime`, `ArrDelayMinutes`, `ArrDel15`) are mostly filled. | Use `ArrDel15` / `DepDel15` as the standard "delayed 15+ minutes" flags, matching the definition in the README. |
| F4 | `WeatherDelay` is **mostly empty**, with some zeros. Cause columns appear to be filled only for flights delayed 15+ minutes: empty = no cause recorded, 0 = delayed, but not by this cause. *(To verify: filter `ArrDelay >= 15` and check the cause columns are always filled.)* | Keep the null vs. zero distinction. Only analyze delay causes for flights delayed 15+ minutes. |
| F5 | BTS's `WeatherDelay` covers only **extreme** weather. Much ordinary weather impact is recorded under `NASDelay` (the air traffic system). | **Key project justification:** BTS's `WeatherDelay` column alone undercounts weather's impact. Joining real NOAA observations to flights measures it properly. |

**Flight natural key:** `FlightDate` + `Reporting_Airline` + `Flight_Number_Reporting_Airline` + `Origin`

---

### NOAA weather data: findings

#### Report types in the 2024 file

| `REPORT_TYPE` | Meaning | Rows (2024) |
|---|---|---|
| FM-15 | Routine hourly report (at :52 past the hour) | 8,782 |
| FM-12 | Synoptic report (a different international format, every few hours) | 2,874 |
| FM-16 | Special report, sent when conditions change suddenly | 1,518 |
| SOD | Summary of day | 366 |
| SOM | Summary of month | 12 |

| # | Finding | Decision (Silver) |
|---|---|---|
| W1 | The file mixes several kinds of rows, so "hourly data" is **not** one row per hour. | Keep FM-15 and FM-16 for hourly weather. Drop FM-12 (overlapping format). Set SOD/SOM aside for a possible daily weather table. |
| W2 | 2024 has 8,784 hours (leap year), but only **8,782** FM-15 reports, so routine reports are missing for some hours. | Build a **time spine** (every hour in the range) and attach weather to it, so missing hours are clearly marked gaps rather than silently disappearing. |
| W3 | Storm days have **many** extra special reports. Jan 9, 2024: 24 routine + **34 special** reports. Joining flights to raw weather by hour would **duplicate flights** on exactly the days that matter most. | Silver hourly weather has **exactly one row per hour**. Natural key: station + hour. |
| W4 | Short storms can happen **between** routine reports. Special reports capture them. | Collapse each hour's FM-15 and FM-16 reports into one row using the **worst conditions in the hour**: thunderstorm = any report with TS; visibility = **MIN**; wind gust = **MAX**. |
| W5 | Special reports can carry precipitation accumulated **since the last routine report**, so summing all reports would double-count. | Take hourly precipitation from the **FM-15 report only**. |
| W6 | The most stormy days included **Jan 9, Feb 12 and Dec 10**, all in winter, as well as summer days (May 27, Jul 5, Jul 28). | Don't assume storms are a summer problem. Include a "bad weather by month" view in the report. |
| W7 | **Units are metric (SI)** in the CSV, per the LCDv2 documentation: visibility in **km**, wind speed and gusts in **m/s**, precipitation in **mm**. Wind direction is in degrees. A visibility of `16.093` km = 10 miles, the U.S. reporting maximum. | Convert thresholds to the file's units (table below), and keep them in `config/`. |
| W8 | Thunderstorms are coded with the **`TS`** prefix in `HourlyPresentWeatherType`. | Flag an hour as thunderstorm when any of its reports contains `TS`. |
| W9 | **Time zone:** on **March 10, 2024** (daylight saving start), there are **23** routine reports, with **no 02:52**. The weather times appear to **follow daylight saving** (local Eastern time), the same as BTS flight times. | Flights and weather can be matched on local ATL time. **To confirm:** check Nov 3, 2024 (daylight saving end). See the open questions. |

**Weather natural keys:**
- Raw (Bronze): station + `DATE` + `REPORT_TYPE`
- Hourly (Silver): station + hour

#### Bad-weather thresholds in the file's units

| Rule | As defined in the README | In CSV units |
|---|---|---|
| Thunderstorm | any thunderstorm reported | `HourlyPresentWeatherType` contains `TS` |
| Low visibility | under 3 miles | `HourlyVisibility` < **4.828** km |
| Heavy rain | 0.30 inches or more in the hour | `HourlyPrecipitation` ≥ **7.62** mm |
| Strong gusts | 35 mph or more | `HourlyWindGustSpeed` ≥ **15.65** m/s |

---

### Open questions

- [ ] **Daylight saving end (Nov 3, 2024):** do the 01:xx reports appear twice with the **same timestamp**? If so, those two hours can't be told apart by `DATE` alone, and the natural key breaks for that hour. Decide how to handle the repeated hour, for example with UTC conversion or row order.
- [ ] **Delay-cause rule (F4):** confirm cause columns are always filled when `ArrDelay >= 15`.
- [ ] **Missing hours (W2):** which hours are missing, and are they random or clustered?

---

### Queries used (DuckDB, run locally)

```sql
-- Rows per report type
SELECT REPORT_TYPE, COUNT(*) AS row_count
FROM read_csv_auto('LCD_USW00013874_2024.csv')
GROUP BY REPORT_TYPE
ORDER BY row_count DESC;

-- Stormiest days (reports mentioning a thunderstorm)
SELECT CAST(DATE AS DATE) AS day, COUNT(*) AS ts_reports
FROM read_csv_auto('LCD_USW00013874_2024.csv')
WHERE HourlyPresentWeatherType LIKE '%TS%'
GROUP BY day
ORDER BY ts_reports DESC
LIMIT 5;

-- Routine vs. special reports per day
SELECT CAST(DATE AS DATE) AS day,
       COUNT(*) AS all_rows,
       COUNT(*) FILTER (WHERE REPORT_TYPE LIKE '%FM-15%') AS routine,
       COUNT(*) FILTER (WHERE REPORT_TYPE LIKE '%FM-16%') AS specials
FROM read_csv_auto('LCD_USW00013874_2024.csv')
GROUP BY day
ORDER BY specials DESC
LIMIT 5;

-- Daylight saving check (start of DST, March 10, 2024)
SELECT DATE, REPORT_TYPE
FROM read_csv_auto('LCD_USW00013874_2024.csv')
WHERE CAST(DATE AS DATE) = '2024-03-10' AND REPORT_TYPE LIKE '%FM-15%'
ORDER BY DATE;
```
BTS bot protection blocks scripted downloads and can temporarily block an address after repeated attempts. Download manually, in small batches.” That’s a real operational lesson: retries help with temporary glitches, but they can make bot protection worse.
