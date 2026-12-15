"""
Download BTS On-Time Performance monthly zips to this computer.

Why this exists: BTS resets connections coming from cloud servers (including
Microsoft Fabric), but downloads work from a home connection. Run this on your
laptop, then upload the zips to lh_bronze -> Files/inbox/bts/. The Fabric
notebook nb_bronze_ingest_bts moves each file into its landing folder.

Usage:
    python download_bts.py                  # Jan 2024 up to the latest published month
    python download_bts.py 2024 1 2024 6    # a specific range: start_year start_month end_year end_month

Files go to ./bts_zips/. Files already downloaded are skipped, so it's safe to rerun.
"""
import os
import sys
import time
import zipfile
from datetime import date

import requests

URL_TEMPLATE = ("https://transtats.bts.gov/PREZIP/"
                "On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{y}_{m}.zip")
OUT_DIR = "bts_zips"
BROWSER_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/120.0 Safari/537.36")


def month_range(sy, sm, ey, em):
    y, m = sy, sm
    while (y, m) <= (ey, em):
        yield y, m
        m += 1
        if m == 13:
            y, m = y + 1, 1


def download(url, dest, attempts=4):
    """Download to a temporary file, then rename, so a half-finished file never looks complete."""
    tmp = dest + ".part"
    for attempt in range(1, attempts + 1):
        try:
            with requests.get(url, stream=True, timeout=(30, 600),
                              headers={"User-Agent": BROWSER_UA}) as r:
                if r.status_code == 404:
                    return "not_published"
                r.raise_for_status()
                with open(tmp, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1024 * 1024):
                        f.write(chunk)
            if not zipfile.is_zipfile(tmp):
                os.remove(tmp)
                return "not_published"   # an HTML page instead of a zip
            os.replace(tmp, dest)
            return "ok"
        except (requests.ConnectionError, requests.Timeout) as e:
            if attempt == attempts:
                raise
            wait = 10 * 2 ** (attempt - 1)
            print(f"   attempt {attempt} failed ({e}); retrying in {wait}s")
            time.sleep(wait)


def main():
    if len(sys.argv) == 5:
        sy, sm, ey, em = map(int, sys.argv[1:])
    else:
        today = date.today()
        sy, sm, ey, em = 2024, 1, today.year, today.month

    os.makedirs(OUT_DIR, exist_ok=True)
    for y, m in month_range(sy, sm, ey, em):
        url = URL_TEMPLATE.format(y=y, m=m)
        dest = os.path.join(OUT_DIR, os.path.basename(url))
        if os.path.exists(dest) and zipfile.is_zipfile(dest):
            print(f"{y}-{m:02d}: already downloaded")
            continue
        print(f"{y}-{m:02d}: downloading...")
        result = download(url, dest)
        if result == "not_published":
            print(f"{y}-{m:02d}: not published yet. Stopping.")
            break
        print(f"{y}-{m:02d}: done ({os.path.getsize(dest) / 1e6:.1f} MB)")

    print(f"\nFiles are in ./{OUT_DIR}/. Upload them to lh_bronze -> Files/inbox/bts/")


if __name__ == "__main__":
    main()
