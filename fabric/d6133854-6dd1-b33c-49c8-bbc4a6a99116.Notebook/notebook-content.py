# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "e93aa2a0-d0c6-498f-a321-497d1ad79553",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "d7ae072e-dae4-4923-911f-1f31133c53b7",
# META       "known_lakehouses": [
# META         {
# META           "id": "e93aa2a0-d0c6-498f-a321-497d1ad79553"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_bronze_ingest_noaa
# **ATL Skies, Step 2.4: Bronze ingestion for NOAA weather (LCDv2)**
# 
# NOAA publishes **one CSV per station per year**. That creates a new problem compared with BTS:
# - **Past years are final:** load once, then skip.
# - **The current year keeps growing every day:** it has to be re-downloaded, and reloaded **only if it changed**.
# 
# For each year, this notebook:
# 1. skips **closed** (past) years that are already loaded,
# 2. gets the file: from an existing landing copy, by direct download, or from `Files/inbox/noaa/` as a fallback,
# 3. compares the file's fingerprint (hash) with the last successful load, and stops if nothing changed,
# 4. loads every row into `noaa_lcd_raw` with **all columns as text** plus lineage columns, **replacing** that year's earlier rows,
# 5. writes one row per attempt to `load_log` (the same log table as BTS).
# 
# **Default lakehouse:** `lh_bronze`.

# MARKDOWN ********************

# ## 1. Parameters
# `END_YEAR = None` means "up to the current year".

# PARAMETERS CELL ********************

START_YEAR   = 2024
END_YEAR     = None             # None = current year
STATION      = "USW00013874"    # Atlanta Hartsfield-Jackson
FORCE_RELOAD = False
TRY_DOWNLOAD = True             # if NOAA refuses, put files in Files/inbox/noaa/ instead

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Setup and constants
# Each download goes in its own `downloaded=YYYY-MM-DD` folder. For the current year, that keeps **every version** NOAA gave us, so Bronze really is a record of what the source said, and when.

# CELL ********************

import os, re, glob, time, shutil, hashlib, requests
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType

LAKEHOUSE_ROOT = "/lakehouse/default"
INBOX_DIR      = "Files/inbox/noaa"
LANDING_DIR    = f"Files/landing/noaa/lcd/station={STATION}"
URL_TEMPLATE   = ("https://www.ncei.noaa.gov/oa/local-climatological-data/v2/access/"
                  "{y}/LCD_{station}_{y}.csv")
RAW_TABLE = "noaa_lcd_raw"
LOG_TABLE = "load_log"
SOURCE    = "noaa"

CURRENT_YEAR = datetime.now(timezone.utc).year
if END_YEAR is None:
    END_YEAR = CURRENT_YEAR
print(f"Years {START_YEAR}-{END_YEAR}; open (still changing) year: {CURRENT_YEAR}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Load log table (created by the BTS notebook; created here if missing)

# CELL ********************

log_schema = StructType([
    StructField("load_id",         StringType()),
    StructField("source",          StringType()),
    StructField("period",          StringType()),
    StructField("source_url",      StringType()),
    StructField("landing_path",    StringType()),
    StructField("file_size_bytes", LongType()),
    StructField("file_hash",       StringType()),
    StructField("row_count",       LongType()),
    StructField("status",          StringType()),   # success / unchanged / failed / not_available / missing_file
    StructField("error_message",   StringType()),
    StructField("started_at",      TimestampType()),
    StructField("finished_at",     TimestampType()),
])

if not spark.catalog.tableExists(LOG_TABLE):
    spark.createDataFrame([], log_schema).write.format("delta").saveAsTable(LOG_TABLE)
    print(f"Created {LOG_TABLE}")
else:
    print(f"{LOG_TABLE} already exists")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Helper functions

# CELL ********************

def last_success_hash(period):
    """Fingerprint of the most recent successful load for this period, or None."""
    rows = spark.sql(f"""
        SELECT file_hash FROM {LOG_TABLE}
        WHERE source = '{SOURCE}' AND period = '{period}' AND status = 'success'
        ORDER BY finished_at DESC
        LIMIT 1
    """).collect()
    return rows[0]["file_hash"] if rows else None


def write_log(row):
    values = tuple(row.get(f.name) for f in log_schema.fields)
    spark.createDataFrame([values], log_schema).write.format("delta").mode("append").saveAsTable(LOG_TABLE)


def file_fingerprint(path):
    """(size_in_bytes, sha256) of a file on disk."""
    sha = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            sha.update(chunk)
    return os.path.getsize(path), sha.hexdigest()


def download(url, dest_path, attempts=3):
    """Download to a temporary .part file, then rename, so a half-finished file never looks complete."""
    os.makedirs(os.path.dirname(dest_path), exist_ok=True)
    tmp = dest_path + ".part"
    for attempt in range(1, attempts + 1):
        try:
            with requests.get(url, stream=True, timeout=(30, 600),
                              headers={"User-Agent": "atl-skies-pipeline (educational data project)"}) as r:
                r.raise_for_status()
                with open(tmp, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1024 * 1024):
                        f.write(chunk)
            os.replace(tmp, dest_path)
            return
        except requests.HTTPError:
            raise                                  # 404 etc: retrying won't help
        except (requests.ConnectionError, requests.Timeout) as e:
            if os.path.exists(tmp):
                os.remove(tmp)
            if attempt == attempts:
                raise
            wait = 10 * 2 ** (attempt - 1)
            print(f"  attempt {attempt} failed ({e}); retrying in {wait}s")
            time.sleep(wait)


def clean_column_names(df):
    """Delta tables don't allow spaces or some symbols in column names; replace them with _."""
    return df.toDF(*[re.sub(r"[ ,;{}()\n\t=]+", "_", c).strip("_") for c in df.columns])


class NotPublishedYet(Exception):
    pass


class MissingFile(Exception):
    pass

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Load one year
# Watch the difference between **closed** years (final, load once) and the **open** year (re-check every run, reload only when the hash changes).

# CELL ********************

def load_year(y):
    period      = f"{STATION}/{y}"
    is_open     = y >= CURRENT_YEAR
    started     = datetime.now(timezone.utc)
    load_id     = f"{started:%Y%m%dT%H%M%S}_{SOURCE}_{STATION}_{y}"
    url         = URL_TEMPLATE.format(y=y, station=STATION)
    file_name   = os.path.basename(url)
    year_dir    = f"{LANDING_DIR}/year={y}"                       # all versions of this year
    landing_rel = f"{year_dir}/downloaded={started:%Y-%m-%d}/{file_name}"
    prev_hash   = last_success_hash(period)
    fresh       = False                                           # True if downloaded this run
    log = {"load_id": load_id, "source": SOURCE, "period": period,
           "source_url": url, "started_at": started}

    # 1. Closed years are final: skip if already loaded
    if not is_open and prev_hash and not FORCE_RELOAD:
        print(f"{y}: closed year already loaded, skipping")
        return "skipped"

    try:
        # 2. Get the file into landing
        existing = sorted(glob.glob(f"{LAKEHOUSE_ROOT}/{year_dir}/downloaded=*/{file_name}"))
        inbox_abs = f"{LAKEHOUSE_ROOT}/{INBOX_DIR}/{file_name}"

        if not is_open and existing:
            landing_rel = existing[-1].replace(f"{LAKEHOUSE_ROOT}/", "")   # reprocess Bronze copy
            print(f"{y}: using existing landing file")
        else:
            got = False
            if TRY_DOWNLOAD:
                try:
                    download(url, f"{LAKEHOUSE_ROOT}/{landing_rel}")
                    got, fresh = True, True
                    print(f"{y}: downloaded")
                except requests.HTTPError as e:
                    if e.response is not None and e.response.status_code == 404:
                        raise NotPublishedYet(f"HTTP 404: no file for {y}")
                    raise
                except (requests.ConnectionError, requests.Timeout) as e:
                    print(f"{y}: download failed ({e}); checking inbox")
            if not got:
                if not os.path.exists(inbox_abs):
                    raise MissingFile(f"{file_name} not downloaded and not in {INBOX_DIR}")
                os.makedirs(os.path.dirname(f"{LAKEHOUSE_ROOT}/{landing_rel}"), exist_ok=True)
                shutil.move(inbox_abs, f"{LAKEHOUSE_ROOT}/{landing_rel}")
                fresh = True
                print(f"{y}: moved {file_name} from inbox to landing")

        landing_abs = f"{LAKEHOUSE_ROOT}/{landing_rel}"
        size, file_hash = file_fingerprint(landing_abs)
        log.update(landing_path=landing_rel, file_size_bytes=size, file_hash=file_hash)

        # 3. Open year re-downloaded but identical? Nothing to do.
        if prev_hash == file_hash and not FORCE_RELOAD:
            if fresh:
                os.remove(landing_abs)                              # don't keep duplicate copies
                try:
                    os.rmdir(os.path.dirname(landing_abs))
                except OSError:
                    pass
            log.update(status="unchanged")
            print(f"{y}: unchanged since last load")
            return "unchanged"

        # 4. Read with ALL columns as text
        df = (spark.read
                   .option("header", True)
                   .option("inferSchema", False)
                   .csv(landing_rel))
        df = clean_column_names(df)
        df = (df.withColumn("_source_file", F.lit(landing_rel))
                .withColumn("_ingested_at", F.current_timestamp())
                .withColumn("_load_id",     F.lit(load_id)))

        # 5. Replace this year's rows (from ANY earlier version of the file), then write
        if spark.catalog.tableExists(RAW_TABLE):
            spark.sql(f"DELETE FROM {RAW_TABLE} WHERE _source_file LIKE '{year_dir}/%'")
        df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(RAW_TABLE)

        row_count = spark.table(RAW_TABLE).filter(F.col("_load_id") == load_id).count()
        log.update(row_count=row_count, status="success")
        print(f"{y}: loaded {row_count:,} rows ({size / 1e6:.1f} MB)")
        return "success"

    except NotPublishedYet as e:
        log.update(status="not_available", error_message=str(e))
        print(f"{y}: {e}")
        return "not_available"
    except MissingFile as e:
        log.update(status="missing_file", error_message=str(e))
        print(f"{y}: {e}")
        return "missing_file"
    except Exception as e:
        log.update(status="failed", error_message=str(e)[:1000])
        print(f"{y}: FAILED: {e}")
        return "failed"
    finally:
        log["finished_at"] = datetime.now(timezone.utc)
        write_log(log)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. Run

# CELL ********************

results = {y: load_year(y) for y in range(START_YEAR, END_YEAR + 1)}
print(results)
failed = [y for y, o in results.items() if o in ("failed", "missing_file")]
if failed:
    # Fail the notebook so a pipeline stops here instead of building Silver on incomplete data
    raise RuntimeError(f"NOAA load failed for: {failed}. See load_log for details.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Check the results
# **The best test:** the 2024 counts per report type should match what you found with DuckDB on your laptop:
# FM-15 = 8,782 · FM-12 = 2,874 · FM-16 = 1,518 · SOD = 366 · SOM = 12.

# CELL ********************

# MAGIC %%sql
# MAGIC -- NOAA load attempts, newest first
# MAGIC SELECT period, status, row_count, ROUND(file_size_bytes / 1e6, 1) AS mb,
# MAGIC        landing_path, error_message, started_at
# MAGIC FROM load_log
# MAGIC WHERE source = 'noaa'
# MAGIC ORDER BY started_at DESC

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- Rows per year and report type: compare 2024 with your DuckDB results
# MAGIC SELECT SUBSTRING(DATE, 1, 4) AS year, REPORT_TYPE, COUNT(*) AS row_count
# MAGIC FROM noaa_lcd_raw
# MAGIC GROUP BY SUBSTRING(DATE, 1, 4), REPORT_TYPE
# MAGIC ORDER BY year, row_count DESC

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- Date range per file: the current year should end within the last few days
# MAGIC SELECT _source_file, MIN(DATE) AS first_obs, MAX(DATE) AS last_obs, COUNT(*) AS row_count
# MAGIC FROM noaa_lcd_raw
# MAGIC GROUP BY _source_file
# MAGIC ORDER BY _source_file

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
