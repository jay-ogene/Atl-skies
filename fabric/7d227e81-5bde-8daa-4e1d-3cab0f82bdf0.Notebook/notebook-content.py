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

# # nb_bronze_ingest_bts
# **ATL Skies, Step 2.3: Bronze ingestion for BTS flight data**
# 
# For each month in the range below, this notebook:
# 1. checks the load log and **skips** months already loaded successfully (so reruns are safe),
# 2. downloads the BTS monthly zip into `Files/landing/` **exactly as received**,
# 3. extracts the CSV to a temporary staging folder,
# 4. loads every row into the Delta table `bts_flights_raw`, with **all columns kept as text** plus lineage columns,
# 5. writes one row per attempt to `load_log`.
# 
# **Default lakehouse:** `lh_bronze` (attach it in the Explorer pane before running).

# MARKDOWN ********************

# ## 1. Parameters
# Test with **one month first** (start = end). Once it works, set the end to the latest month BTS has published.
# 
# `FORCE_RELOAD = True` reloads months even if they were already loaded. Use it to test that reruns don't create duplicates.
# 
# `END_YEAR, END_MONTH = None, None` means "up to this month": the loop stops by itself at the first month BTS hasn't published, so a scheduled run picks up new months automatically.
# 
# `TRY_DOWNLOAD = True` downloads directly from BTS. If BTS blocks automated downloads, set it to `False`, download the zips in a browser and upload them to `Files/inbox/bts/`; the notebook moves each one into its landing folder.
# 
# *This cell is tagged as a **parameter cell**, so a pipeline can pass different values in Step 5.*

# PARAMETERS CELL ********************

START_YEAR, START_MONTH = 2024, 1
END_YEAR, END_MONTH = None, None   # None = up to the current month (stops at the first unpublished one)
FORCE_RELOAD = False
TRY_DOWNLOAD = True    # if BTS blocks downloads, set False and drop zips in Files/inbox/bts/
PAUSE_SECONDS = 60     # wait between downloads, to stay clear of BTS bot protection

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Setup and constants
# `/lakehouse/default` is the default lakehouse (`lh_bronze`), mounted like a normal folder, so ordinary Python can write files into it.
# Spark uses the relative path `Files/...` for the same location.

# CELL ********************

import os, time, zipfile, hashlib, shutil, requests
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType

LAKEHOUSE_ROOT = "/lakehouse/default"            # local mount of lh_bronze
INBOX_DIR      = "Files/inbox/bts"                # drop zone: manually uploaded zips
LANDING_DIR    = "Files/landing/bts/on_time"      # permanent: original zips
STAGING_DIR    = "Files/staging/bts/on_time"      # temporary: extracted CSVs
URL_TEMPLATE   = ("https://transtats.bts.gov/PREZIP/"
                  "On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{y}_{m}.zip")
RAW_TABLE = "bts_flights_raw"
LOG_TABLE = "load_log"
SOURCE    = "bts"

if END_YEAR is None or END_MONTH is None:
    _now = datetime.now(timezone.utc)
    END_YEAR, END_MONTH = _now.year, _now.month
print(f"Months {START_YEAR}-{START_MONTH:02d} to {END_YEAR}-{END_MONTH:02d}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Create the load log table (first run only)
# One row per load attempt: what was loaded, from where, how big, how many rows, and whether it worked.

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
    StructField("status",          StringType()),   # success / failed / not_available / missing_file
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

def month_range(sy, sm, ey, em):
    """Yield (year, month) pairs from start to end, inclusive."""
    y, m = sy, sm
    while (y, m) <= (ey, em):
        yield y, m
        m += 1
        if m == 13:
            y, m = y + 1, 1


def already_loaded(period):
    """True if this month already has a successful load in the log."""
    return spark.sql(f"""
        SELECT 1 FROM {LOG_TABLE}
        WHERE source = '{SOURCE}' AND period = '{period}' AND status = 'success'
        LIMIT 1
    """).count() > 0


def write_log(row):
    """Append one row (a dict) to the load log, in schema order."""
    values = tuple(row.get(f.name) for f in log_schema.fields)
    spark.createDataFrame([values], log_schema).write.format("delta").mode("append").saveAsTable(LOG_TABLE)


def file_fingerprint(path):
    """(size_in_bytes, sha256) of a file already on disk."""
    sha = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            sha.update(chunk)
    return os.path.getsize(path), sha.hexdigest()


BROWSER_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/120.0 Safari/537.36")


def download(url, dest_path, attempts=4):
    """Stream a file to disk, retrying network errors with exponential backoff.
    Returns (size_in_bytes, sha256_fingerprint)."""
    os.makedirs(os.path.dirname(dest_path), exist_ok=True)
    for attempt in range(1, attempts + 1):
        try:
            sha, size = hashlib.sha256(), 0
            with requests.get(url, stream=True, timeout=(30, 600),
                              headers={"User-Agent": BROWSER_UA}) as r:
                r.raise_for_status()
                with open(dest_path, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1024 * 1024):
                        f.write(chunk)
                        sha.update(chunk)
                        size += len(chunk)
            return size, sha.hexdigest()
        except requests.HTTPError:
            raise                      # e.g. 404: retrying won't help
        except (requests.ConnectionError, requests.Timeout) as e:
            if attempt == attempts:
                raise
            wait = 10 * 2 ** (attempt - 1)   # 10s, 20s, 40s
            print(f"  attempt {attempt} failed ({e}); retrying in {wait}s")
            time.sleep(wait)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Load one month
# The core logic. Read the comments: each step maps to a Bronze design decision from Step 2.2.

# CELL ********************

class NotPublishedYet(Exception):
    pass


class MissingFile(Exception):
    pass


def load_month(y, m):
    period      = f"{y}-{m:02d}"
    started     = datetime.now(timezone.utc)
    load_id     = f"{started:%Y%m%dT%H%M%S}_{SOURCE}_{period}"
    url         = URL_TEMPLATE.format(y=y, m=m)
    file_name   = os.path.basename(url)
    landing_rel = f"{LANDING_DIR}/year={y}/month={m:02d}/{file_name}"
    landing_abs = f"{LAKEHOUSE_ROOT}/{landing_rel}"
    staging_rel = f"{STAGING_DIR}/year={y}/month={m:02d}"
    staging_abs = f"{LAKEHOUSE_ROOT}/{staging_rel}"
    log = {"load_id": load_id, "source": SOURCE, "period": period,
           "source_url": url, "landing_path": landing_rel, "started_at": started}

    # 1. Idempotency: skip months already loaded (unless forced)
    if not FORCE_RELOAD and already_loaded(period):
        print(f"{period}: already loaded, skipping")
        return "skipped"

    try:
        # 2. Get the original file into landing, exactly as received
        inbox_abs = f"{LAKEHOUSE_ROOT}/{INBOX_DIR}/{file_name}"
        if os.path.exists(landing_abs):
            print(f"{period}: using existing landing file")          # reprocess from Bronze
        elif os.path.exists(inbox_abs):
            os.makedirs(os.path.dirname(landing_abs), exist_ok=True)
            shutil.move(inbox_abs, landing_abs)                     # inbox -> landing partition
            print(f"{period}: moved {file_name} from inbox to landing")
        elif TRY_DOWNLOAD:
            try:
                download(url, landing_abs)
            except requests.HTTPError as e:
                if e.response is not None and e.response.status_code == 404:
                    raise NotPublishedYet(f"HTTP 404: {period} not published yet")
                raise
        else:
            raise MissingFile(f"{file_name} not found in {INBOX_DIR} or landing")

        if not zipfile.is_zipfile(landing_abs):
            os.remove(landing_abs)   # probably an HTML error page, not data
            raise ValueError(f"{period}: file is not a valid zip")
        size, file_hash = file_fingerprint(landing_abs)
        log.update(file_size_bytes=size, file_hash=file_hash)

        # 3. Extract the CSV to staging (Spark can't read inside a zip)
        shutil.rmtree(staging_abs, ignore_errors=True)
        os.makedirs(staging_abs, exist_ok=True)
        with zipfile.ZipFile(landing_abs) as z:
            csvs = [n for n in z.namelist() if n.lower().endswith(".csv")]
            if len(csvs) != 1:
                raise ValueError(f"Expected 1 CSV in zip, found: {csvs}")
            z.extract(csvs[0], staging_abs)

        # 4. Read with ALL columns as text: no type conversion in Bronze
        df = (spark.read
                   .option("header", True)
                   .option("inferSchema", False)
                   .csv(f"{staging_rel}/{csvs[0]}"))

        # BTS lines end with a trailing comma, which creates an empty extra column (_c109 etc.)
        df = df.drop(*[c for c in df.columns if c.startswith("_c")])

        # 5. Lineage columns: trace every row back to its file and load run
        df = (df.withColumn("_source_file", F.lit(landing_rel))
                .withColumn("_ingested_at", F.current_timestamp())
                .withColumn("_load_id",     F.lit(load_id)))

        # 6. Replace, don't append: remove any earlier rows from this same file
        if spark.catalog.tableExists(RAW_TABLE):
            spark.sql(f"DELETE FROM {RAW_TABLE} WHERE _source_file = '{landing_rel}'")
        df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(RAW_TABLE)

        # 7. Count what actually landed in the table
        row_count = spark.table(RAW_TABLE).filter(F.col("_load_id") == load_id).count()

        shutil.rmtree(staging_abs, ignore_errors=True)   # tidy up temporary files
        log.update(row_count=row_count, status="success")
        print(f"{period}: loaded {row_count:,} rows ({size / 1e6:.1f} MB)")
        return "success"

    except NotPublishedYet as e:
        log.update(status="not_available", error_message=str(e))
        print(f"{period}: {e}")
        return "not_available"

    except MissingFile as e:
        log.update(status="missing_file", error_message=str(e))
        print(f"{period}: {e}")
        return "missing_file"

    except Exception as e:
        log.update(status="failed", error_message=str(e)[:1000])
        print(f"{period}: FAILED: {e}")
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
# Loops through the months. Stops at the first month BTS hasn't published yet.

# CELL ********************

results = {}
for y, m in month_range(START_YEAR, START_MONTH, END_YEAR, END_MONTH):
    outcome = load_month(y, m)
    results[f"{y}-{m:02d}"] = outcome
    if outcome == "not_available":
        print("Stopping: later months aren't published yet.")
        break
    if outcome == "success":
        time.sleep(PAUSE_SECONDS)   # be polite to BTS between downloads

failed = [p for p, o in results.items() if o == "failed"]
print(results)
if failed:
    # Fail the notebook so a pipeline stops here instead of building Silver on incomplete data
    raise RuntimeError(f"BTS load failed for: {failed}. See load_log for details.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Check the results
# Run each query and compare with what you expect.

# CELL ********************

# MAGIC %%sql
# MAGIC -- Every load attempt, newest first
# MAGIC SELECT period, status, row_count, ROUND(file_size_bytes / 1e6, 1) AS mb,
# MAGIC        error_message, started_at, finished_at
# MAGIC FROM load_log
# MAGIC ORDER BY started_at DESC

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- Rows per source file: each file should appear once, with no duplicates after reruns
# MAGIC SELECT _source_file, COUNT(*) AS row_count, MAX(_ingested_at) AS loaded_at
# MAGIC FROM bts_flights_raw
# MAGIC GROUP BY _source_file
# MAGIC ORDER BY _source_file

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- How many of those flights touch ATL?
# MAGIC SELECT
# MAGIC     SUM(CASE WHEN Origin = 'ATL' THEN 1 ELSE 0 END) AS atl_departures,
# MAGIC     SUM(CASE WHEN Dest   = 'ATL' THEN 1 ELSE 0 END) AS atl_arrivals,
# MAGIC     COUNT(*)                                        AS all_us_flights
# MAGIC FROM bts_flights_raw

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
