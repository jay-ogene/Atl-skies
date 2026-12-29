# ATL Skies ✈️⛈️

**How bad weather at Atlanta's airport causes flight delays, and how those delays spread through the rest of the day.**

An automated, end-to-end data engineering project on **Microsoft Fabric**. It ingests 19.4 million U.S. flight records and hourly NOAA weather observations, cleans and models them in a **medallion lakehouse** (Bronze → Silver → Gold), runs itself every week, and serves the results in a **Power BI** report built for airline and airport operations managers.

> **Status:** ✅ Complete (Steps 0–7). Pipeline refreshes automatically every Monday.
> **Data:** Jan 2024 – Sep 2026 flights (latest BTS release) · hourly ATL weather to the latest NOAA release

---

## Key findings

| Question | Answer |
|---|---|
| **Q1. How much delay does bad weather cause?** | About **39,900 extra delayed flights** over the period, compared with normal weather at the same hour of day. Flights are **1.84×** as likely to be delayed during bad weather and **2.07×** in the 3 hours after it. |
| **Q2. Which weather hurts most?** | **Snow and ice cancel about half of all flights** (~56× the normal rate). **Heavy rain** causes the highest delay rate (~44%). Strong gusts matter most in **fall** (Hurricane Helene). |
| **Q3. How long does recovery take?** | Delays **peak 1–2 hours after the weather clears** (2.15× normal) and are **still ~1.2× normal 12 hours later**. Severe storms show up as **cancellations**, not delays (see finding G6). |
| **Q4. How do delays spread?** | **66.8%** of late arrivals produce a late departure (vs 11.2% of on-time arrivals). Turns under 45 minutes pass on ~96% of inbound delays; 120+ minute turns absorb most of them. **41.7%** of late departures are knock-on delays, close to the airlines' own reported "late aircraft" share. |

### The report

| Q1: Weather impact | Q2: Weather types |
|---|---|
| ![Q1](docs/images/q1_weather_impact.png) | ![Q2](docs/images/q2_weather_types.png) |
| **Q3: Recovery** | **Q4: Propagation** |
| ![Q3](docs/images/q3_recovery.png) | ![Q4](docs/images/q4_propagation.png) |

---

## Who this is for

**An operations manager at Hartsfield-Jackson Atlanta International Airport (ATL)**, the world's busiest airport and Delta's main hub. They need to know how much a weather event will hurt on-time performance, which weather matters most, and how long knock-on delays last, so they can plan staffing, gates, spare aircraft and passenger communication.

---

## Architecture

```
  BTS on-time data (monthly zips)      NOAA LCD hourly weather (yearly CSV)
               │                                   │
               ▼                                   ▼
 ┌───────────────────────────────────────────────────────────────┐
 │ BRONZE  lh_bronze   files kept as received, raw text tables     │
 │         load_log · SHA-256 fingerprints · lineage on every row  │
 └───────────────────────────────────────────────────────────────┘
               │  type, clean, convert to UTC, deduplicate, quality rules
               ▼
 ┌───────────────────────────────────────────────────────────────┐
 │ SILVER  lh_silver   flights (ATL view) · weather_hourly (UTC     │──► flights_quarantine
 │         time spine) · weather_obs                               │
 └───────────────────────────────────────────────────────────────┘
               │  model and aggregate
               ▼
 ┌───────────────────────────────────────────────────────────────┐
 │ GOLD    lh_gold     star schema (fact_flight + 4 dimensions)    │
 │         + 8 answer tables (Q1–Q4)                               │
 └───────────────────────────────────────────────────────────────┘
               │  Direct Lake (no data copy)
               ▼
     sm_atl_skies semantic model ──► rpt_atl_skies Power BI report

 Orchestration: pl_atl_skies_refresh (8 notebooks), Mondays 6:15 ET, failure emails
 Cost control:  Azure Logic Apps resume the F2 capacity at 6:00 and pause it at 7:30
```

### Bronze: land everything, lose nothing
- **Files are kept exactly as received**, in versioned landing folders, so any layer can be rebuilt from Bronze.
- **Raw tables store every column as text.** Typing happens in Silver, so a bad value never breaks ingestion.
- **Every row carries lineage** (`_source_file`, `_load_id`, `_ingested_at`), and every load writes to a **`load_log`** table (status, SHA-256 fingerprint, row counts, timings, errors).
- **Idempotent reloads:** delete-then-write by source file. Verified by a forced rerun: January 2024 stayed at exactly 547,271 rows.
- **Incremental:** closed periods load once; the open year is re-downloaded and reloaded only if its fingerprint changed.
- **Resilient:** retry with exponential backoff, a 60-second pause between BTS downloads, and an **inbox drop zone** fallback for when the source blocks scripted downloads.

### Silver: clean and trustworthy
- **Flights:** safe casting (`TRY_CAST`), local time → UTC, actual times derived from schedule + delay (handles flights crossing midnight), `ROW_NUMBER` deduplication on a natural key, and an ATL-side view (arrivals and departures). Rows failing quality rules go to **`flights_quarantine`** with the reason.
- **Weather:** routine and special reports only, rolled up to the **worst condition per hour** on a **UTC time spine** (25,718 hours, uniqueness-tested). Handles daylight-saving duplicates, trace amounts and suspect values; missing hours are **unknown (null), not "fine"**.
- **Reconciliation:** Bronze NOAA counts matched an independent DuckDB profile of the raw files **exactly**, by report type.

### Gold: answers, not just tables
- **Star schema:** `fact_flight` (1.78M ATL flights) with `dim_date`, `dim_airline`, `dim_airport` and `dim_weather_hour`. An **unknown member (-1)** keeps every fact row joined; integrity checks show **zero orphan keys**.
- **Answer tables:** standardized comparisons against normal weather *at the same hour of day* (`agg_weather_impact`, `agg_weather_by_hour`), weather type by season (`agg_weather_type_season`), **gaps-and-islands** weather events and recovery curves (`weather_event_impact`, `agg_recovery_curve`), and delay propagation from 702,223 aircraft turns (`agg_propagation_*`, `agg_delay_by_leg_of_day`).
- **Non-weather disruptions** (the July 2024 CrowdStrike outage at Delta) are excluded by default, as a sensitivity check.

---

## Data quality and validation

These checks are what make the numbers trustworthy.

| Check | Result |
|---|---|
| Bronze vs independent profile of the raw files | Exact match on every report type |
| Rerun safety (forced reload) | No duplicates |
| Fact → dimension integrity | 0 orphan keys across all 4 dimensions |
| Our propagation method vs airline-reported "late aircraft" cause | 41.7% vs ~45%, and the same pattern by weather condition |
| Small samples | Every answer table carries an `is_reliable` flag; the report hides unreliable points |

**Finding G6, which surprised me:** ranking storms by *extra delays* put medium thunderstorms on top, and the worst snowstorms barely appeared. The reason is that in severe weather, airlines **cancel** flights instead of delaying them, and cancelled flights drop out of delay rates. So the report pairs a *most delays* ranking with a *most cancellations* ranking. Delay metrics alone undercount severe-weather impact.

Every finding and decision is logged in **[docs/data-notes.md](docs/data-notes.md)**.

---

## Automation and cost

| Time (Monday, ET) | What happens |
|---|---|
| 6:00 | Logic App `la-atlskies-resume` starts the F2 capacity (Azure Resource Manager REST API, managed identity) |
| 6:15 | Pipeline `pl_atl_skies_refresh` runs 8 notebooks in order (~18 min); Bronze steps retry once; failures send an email |
| 7:30 | Logic App `la-atlskies-pause` stops the capacity |

![Pipeline run](docs/images/pipeline_run.png)

- **Compute: about 1.5 hours a week, roughly $0.55/week** on pay-as-you-go F2. Logic Apps (Consumption plan) cost fractions of a cent.
- **Security:** managed identities (no stored secrets), the Contributor role scoped to the capacity only, a budget alert, and a repo-scoped GitHub token.
- Details and troubleshooting: **[docs/automation.md](docs/automation.md)**

---

## Data model

![Semantic model](docs/images/semantic_model.png)

A **Direct Lake** semantic model reads the Gold Delta tables in place, with no copy, so it sees each Monday's refresh automatically. It defines the relationships, DAX measures (`Delay Rate`, `Normal Delay Rate`, `Delay Lift` and others) and summarization rules (rates are never summed).

---

## Definitions

| Term | Definition |
|---|---|
| **Delayed flight** | Arrives or departs **15+ minutes** after schedule (U.S. DOT/BTS standard). Cancelled flights are excluded from delay rates and counted separately. |
| **Bad-weather hour** | Any of: thunderstorm; visibility **< 3 miles**; precipitation **≥ 0.30 in** in the hour; gusts **≥ 35 mph**; snow or ice (snow, snow grains, ice pellets, freezing rain or drizzle). |
| **After bad weather** | A normal-weather hour within 3 hours after a bad-weather hour. |
| **Weather event** | One or more consecutive bad-weather hours. |
| **Delay lift** | Delay rate divided by the normal-weather delay rate **at the same hour of day**. 2.0 = twice as likely to be delayed. |
| **Recovered** | The first hour after an event where the delay lift falls to 1.10 or below. |
| **Delay propagation** | A late departure whose same aircraft (tail number) arrived late on its previous flight. |
| **Non-weather disruption day** | A day listed in `config/disruptions.csv` (for example July 19–24, 2024, the CrowdStrike outage at Delta). Excluded by default. |

---

## Repository layout

```
config/          airlines.csv, disruptions.csv (seed files)
docs/            data-notes.md (decisions log), automation.md, images/
fabric/          Fabric items synced through Git integration:
                 notebooks (nb_bronze_*, nb_silver_*, nb_gold_*), pipeline,
                 lakehouses, semantic model (TMDL), report (PBIR)
scripts/         download_bts.py (local download helper)
```

The two Bronze notebooks appear under GUID folder names (an artifact of Fabric's Git sync); their display names are `nb_bronze_ingest_bts` and `nb_bronze_ingest_noaa`.

---

## Problems solved along the way

| Problem | Fix |
|---|---|
| BTS blocked scripted downloads ("connection reset") | Retry with backoff, plus an inbox drop zone; direct download restored later with a 60 s pause between months |
| Mixed lakehouse settings (schemas on/off) broke table names | A helper that tries both name forms, then registers a temp view |
| Diverted flights counted as "on time" | `delayed_15_flag` is null when the outcome is unknown |
| CrowdStrike outage inflated summer cancellations | `disruptions.csv` + `is_disruption_day`, excluded by default |
| Paying for idle compute | Logic Apps resume and pause the capacity around the weekly run |
| Power BI summing percentages | "Summarize by: None" on every rate; measures recompute rates from counts |

---

## Limitations and next steps

- **Monthly batch:** BTS publishes with a 2–3 month lag, so this is a planning tool, not a live one. *Upgrade idea:* a real-time view from a flight-status API.
- **One airport, one weather station.** Weather at the origin or destination airport isn't modelled.
- **Correlation, not a causal model:** comparisons are standardized by hour of day and season, but not by every factor. *Upgrade idea:* a delay-prediction model trained on the Gold tables.

---

## Tech stack

**Microsoft Fabric** (Lakehouse, OneLake, Notebooks, Data Pipelines, Direct Lake, Git integration) · **PySpark** · **Spark SQL** · **Delta Lake** · **Power BI** (DAX) · **Azure Logic Apps** · **Microsoft Entra ID** (managed identities, RBAC) · **DuckDB** (prototyping and reconciliation) · **GitHub**

**Data:** [BTS Reporting Carrier On-Time Performance](https://www.transtats.bts.gov/) · [NOAA Local Climatological Data](https://www.ncei.noaa.gov/products/land-based-station/local-climatological-data) (station USW00013874, Atlanta)
