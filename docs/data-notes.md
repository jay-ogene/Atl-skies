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

- [x] **Daylight saving end (Nov 3, 2024):** resolved in Step 3.1 (W10).
- [x] **Delay-cause rule (F4):** confirmed in Step 3.2 (S2).
- [ ] **Missing hours (W2):** which hours are missing, and are they random or clustered?

---

### Operational findings (Step 2)

| # | Finding | Decision |
|---|---|---|
| O1 | BTS (`transtats.bts.gov`) **blocks scripted downloads**: Python `requests` and `curl` get "connection reset", from Fabric **and** from a home network. Repeated attempts appear to trigger a temporary block of the whole site for that address. | BTS monthly zips are downloaded **manually in a browser, a few at a time**, and uploaded to the Bronze **inbox** (`Files/inbox/bts/`). The notebook moves them into landing. This is the one manual step in the pipeline. |
| O2 | NOAA (`ncei.noaa.gov`) allows direct downloads from Fabric. | Weather ingestion is fully automated. |
| O3 | Retries with exponential backoff help with temporary network glitches, but **make bot protection worse**. | Don't retry aggressively against sites that block automation. |
| O4 | The BTS block in O1 was **temporary**: direct downloads from Fabric worked again on Dec 17, 2026. | The Bronze BTS notebook downloads directly, waiting 60 s between months. The inbox stays as a fallback if the block returns. |
| O5 | The ATL weather station sent **no reports from Nov 9–12, 2026** (station outage). | The time spine keeps those hours, with null weather. They join to the -1 unknown weather member in Gold and are left out of weather comparisons. |
| O6 | NOAA LCD data **lags by about two weeks** (the Dec 2026 file ended on Dec 7). BTS lags by about two to three months. | Recent flights can have no weather yet. The weekly refresh fills both in as they arrive. |
| O7 | The pipeline needs the F2 capacity running, and a running capacity is billed by the hour. | Logic Apps resume the capacity on Mondays at 6:00 and pause it at 7:30 (Eastern). The pipeline is scheduled for 6:15. See `docs/automation.md`. |

---

## Step 3.1: Weather value checks (Dec 2026)

Checked raw values that aren't plain numbers, using `TRY_CAST(...) IS NULL` on the Bronze table.

| # | Finding | Decision (Silver) |
|---|---|---|
| W10 | **Daylight saving end confirmed:** on Nov 3, 2024, `2024-11-03T01:52:00` appears **twice** with an identical timestamp. Together with the 23 reports on March 10, this confirms `DATE` is **local Atlanta time that follows daylight saving**. | Convert all weather times to **UTC** in Silver (no gaps, no repeats) and keep a local-time column for display. The two Nov 3 01:52 reports can't be told apart, so both map to one UTC hour, and the following UTC hour shows as missing. **Accepted limitation:** 1 hour out of ~8,784 per year. |
| W11 | `HourlyPrecipitation` = **`T`** in 2,003 rows. `T` means **trace**: rain too small to measure. | Store as **0.0 mm**, with `precip_is_trace = true` so the information isn't lost. |
| W12 | `HourlyVisibility` has suffixes: **`s`** (suspect) in 134 rows, e.g. `0.805s`, and **`V`** (variable) in 7 rows, e.g. `4.023V`. The suspect values are mostly **low** visibility, which are exactly the fog events this project cares about. | Strip the suffix to get the number, keep the letter in `visibility_flag`, and **keep the rows**. Dropping them would undercount fog. |
| W13 | `HourlyWindGustSpeed`: no non-numeric values. | Plain conversion to a number. |
| W14 | Hours with no reports at all exist (see W2). | Weather flags for missing hours are **null (unknown)**, not false. We don't claim the weather was fine when there's no observation. |

---

## Step 3.2: Silver flights findings (Dec 2026, January 2024 data)

| # | Finding | Decision |
|---|---|---|
| S1 | 52,609 ATL flights in January 2024 reconcile exactly: Bronze = `flights` + `flights_quarantine` (0 quarantined). Natural key is unique. | Keep the reconciliation and uniqueness checks on every run. "Zero quarantined" only means the source passed the rules written so far. |
| S2 | **F4 confirmed:** of completed flights, delay causes are filled for **10,822 of 10,822** that arrived 15+ minutes late, and **0 of 41,043** that didn't. | Analyze delay causes only for flights that arrived 15+ minutes late. Null cause = "not applicable", never 0. |
| S3 | About **849 departures and 848 arrivals per day**, lower than ATL's published traffic because BTS covers **U.S. airlines' domestic flights** only (no international flights, some smaller carriers missing). | State this scope clearly in the README and report. |
| S4 | Delays of up to ~1,546 minutes (~26 hours) exist, clustered on Jan 12, 15 and 16, 2024. The "scheduled time + delay" logic rolls the date over correctly. | Extreme outliers distort averages: report **median and % delayed** alongside the mean in Gold. |
| S5 | `lh_bronze` uses lakehouse schemas and `lh_silver` doesn't, so `lh_bronze.dbo.table` works in `spark.table()` but fails inside `spark.sql()` (`REQUIRES_SINGLE_PART_NAMESPACE`). | Read Bronze with `spark.table()` and register a temp view for SQL. Later: recreate all lakehouses consistently. |

---

## Step 4: Gold findings that changed the design (Dec 2026)

| # | Finding | Decision |
|---|---|---|
| G1 | The 10 most disruptive weather events (by cancellations) were mostly **winter storms** (Jan 10, 2025; Dec 2025; Jan 2026), which appeared only as "low visibility" because the weather flags had **no snow or ice category**. | Added `is_snow_ice` in Silver weather (present-weather codes `SN`, `SG`, `PL`, `FZRA`, `FZDZ`); snow or ice now counts as bad weather. A check query lists which codes matched. |
| G2 | A short thunderstorm on **July 21, 2024** ranked among the most disruptive events, but that week's cancellations were caused by the **CrowdStrike IT outage** (Delta disruption July 19–24, 2024, the dates excluded in `disruptions.csv`), not weather. | Added `config/disruptions.csv` and `dim_date.is_disruption_day`; Gold Q1–Q4 exclude disruption days by default (`EXCLUDE_DISRUPTIONS = True`), a **sensitivity check**. |
| G3 | **Hurricane Helene** (Sept 26–27, 2024) is the only fall event among the 10 most disruptive, so fall's extreme cancellation lift for gusts and heavy rain likely rests on a few events. | Report the seasonal cancellation figures with that caveat. |
| G4 | Nearly all of the longest recorded delays (30–39 hours) are American Airlines flights. | Open question: check how rescheduled flights are reported. Median delay is reported alongside averages. |
| G5 | Delay propagation measured from scheduled turns (42.1% of late departures) closely matches the airlines' own BTS "late aircraft" cause (45.1%). | Two independent methods agree; cited as the strongest validation in the project. |
| G6 | Ranking weather events by **excess delays** puts medium thunderstorms on top. The severe snow/ice storms and Hurricane Helene barely appear, because airlines **cancel** flights in severe weather, and cancelled flights are left out of delay rates (null `delayed_15_flag`). The same effect makes 2–3 hour events show a sharper delay spike than 4+ hour events in the recovery curve. | The report pairs a "most extra delays" ranking with a "most cancellations" ranking. Delay metrics alone undercount severe-weather impact. |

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
