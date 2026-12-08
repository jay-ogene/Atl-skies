# ATL Skies ✈️⛈️

**How bad weather at Atlanta's airport causes flight delays, and how those delays spread through the rest of the day.**

An automated, end-to-end data pipeline built on Microsoft Fabric. It ingests U.S. flight records and hourly weather observations, cleans and models them with the medallion architecture (Bronze → Silver → Gold), and serves the results in a Power BI report for airport and airline operations managers.

> Status: 🟡 In progress, Step 0 (project brief) complete

---

## 1. Who this is for

**An airline or airport operations manager at Hartsfield-Jackson Atlanta International Airport (ATL).**

They need to know:
- how much a weather event will hurt on-time performance,
- which kinds of weather matter most, and
- how long the knock-on delays last, so they can plan staffing, gate use, spare aircraft and passenger communication.

## 2. The question

### Main question
> **How does bad weather at ATL cause delays, and how do those delays spread through the rest of the day?**

### Sub-questions
Each one maps to at least one Gold table and one report page.

| # | Sub-question | Answered by |
|---|---|---|
| Q1 | How much worse are delays in bad-weather hours than in normal hours? | Hourly delay summary joined to weather conditions |
| Q2 | Which kinds of weather hurt most: thunderstorms, low visibility, heavy rain or strong wind? | Delay statistics by weather category |
| Q3 | After a weather event, how many hours does ATL take to recover? | Hour-by-hour delay curve after each event |
| Q4 | How many later flights are delayed because the same plane arrived late? | Delay-spread table built per aircraft (tail number) |

## 3. Definitions

| Term | Definition |
|---|---|
| **Delayed flight** | A flight that departs or arrives **15 or more minutes** after schedule (the U.S. DOT/BTS standard). |
| **Bad-weather hour** | An hour at ATL with **any** of: a thunderstorm reported; visibility **under 3 miles**; heavy rain (**0.30 inches or more** in the hour); wind gusts of **35 mph or more**. Thresholds are starting values, kept in one config file and open to tuning. |
| **Weather event** | One or more back-to-back bad-weather hours. |
| **Delay spread** | A flight that departs late because **the same aircraft** (matched by tail number) arrived late on its previous flight. |
| **Recovery** | The first hour after a weather event in which ATL's average delay returns to that hour's normal level (the baseline for the same hour of day and month). |

## 4. Scope

### In scope
- **Flights:** every flight **arriving at or departing from ATL**, for all carriers that report to BTS. Both directions are needed because delay spread happens when a late arrival turns into a late departure.
- **Time range:** **January 2024 to the latest month BTS has published.**
- **Cancelled and diverted flights:** **kept and flagged**, never deleted. Cancellations are often the worst effect of weather.
- **Weather:** hourly observations from the ATL weather station.

### Out of scope (planned upgrades)
- Real-time or live flight data → *Upgrade A: real-time view*
- Predicting delays → *Upgrade B: delay-prediction model*
- Other airports, passenger counts, fares

## 5. Data sources

| Source | What it gives | Update frequency |
|---|---|---|
| **BTS Reporting Carrier On-Time Performance** | One row per flight: carrier, route, scheduled and actual times, delay minutes and causes, tail number, cancellation and diversion | Monthly, with a lag of about 2 to 3 months |
| **NOAA hourly weather observations (ATL station)** | Hourly conditions: weather type, visibility, precipitation, wind, gusts, temperature | Daily |
| **Lookup tables** | Airline and airport codes mapped to names | Rarely |

## 6. Architecture

```
 BTS (monthly)   NOAA (daily)   Lookups
       │              │            │
       ▼              ▼            ▼
 ┌──────────────────────────────────────┐
 │ BRONZE  raw files, stored as received │  + load metadata
 └──────────────────────────────────────┘
                    │  clean, standardize, deduplicate, quality checks
                    ▼
 ┌──────────────────────────────────────┐
 │ SILVER  clean flights, weather joined │──► quarantine (failed rows)
 └──────────────────────────────────────┘
                    │  model and aggregate
                    ▼
 ┌──────────────────────────────────────┐
 │ GOLD    star schema + summary tables  │
 └──────────────────────────────────────┘
                    │
                    ▼
            Power BI report
```

Orchestrated by a scheduled Microsoft Fabric pipeline: incremental, safe to rerun, alerts on failure.

## 7. Constraints

- **Batch, not real-time:** BTS data arrives monthly with a lag, so flights load monthly and weather loads daily.
- **Free, public data only.**
- **Microsoft Fabric trial capacity (about 60 days):** the build (Steps 2 to 6) is planned to fit inside it.

## 8. Definition of done

- [ ] The pipeline runs on a schedule and loads only new data.
- [ ] Rerunning any load creates no duplicates.
- [ ] Quality checks run on every load; failed rows go to a quarantine table.
- [ ] The Power BI report answers Q1 to Q4.
- [ ] This README explains the project to a stranger in five minutes, including the architecture, design decisions, problems and fixes, and running cost.

## 9. Roadmap

| Step | Description | Status |
|---|---|---|
| 0 | Project brief (this document) | ✅ |
| 1 | Set up workspace, lakehouses and repo | ⬜ |
| 2 | Bronze: ingest raw data | ⬜ |
| 3 | Silver: clean, deduplicate, join weather, quality checks | ⬜ |
| 4 | Gold: star schema and summary tables | ⬜ |
| 5 | Automate: scheduled, incremental pipeline | ⬜ |
| 6 | Power BI report | ⬜ |
| 7 | Documentation and write-up | ⬜ |
| 8 | Optional upgrade: real-time or prediction | ⬜ |

## 10. Tech stack

Microsoft Fabric (Lakehouse, Data Pipelines, Notebooks), PySpark, Spark SQL, Delta Lake, Power BI, GitHub.
