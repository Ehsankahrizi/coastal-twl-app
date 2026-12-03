#!/usr/bin/env python3
"""
Decide whether the pipeline has anything new to publish.

The workflow is triggered every hour because GitHub delays, and often drops,
scheduled runs. This check keeps those hourly triggers cheap: the full
pipeline only runs when NOAA has posted a 6-hourly NWM cycle (t00z, t06z,
t12z, t18z) newer than the one in data/metadata.json. The result is one
update per cycle, about an hour after NOAA posts it (posting itself lags the
cycle time by ~2 hours).

Uses only the standard library so it can run before `pip install`.

Writes `new=true|false` to $GITHUB_OUTPUT when set; always prints a summary.
Exits 0 in every case: if the bucket can't be reached it answers `new=true`,
so the pipeline runs and reports the real error instead of silently skipping.
"""

import datetime as dt
import json
import os
import sys
import urllib.error
import urllib.request

# Keep in step with fetch_and_parse.py.
REGIONS = ["atlgulf", "pacific"]
CYCLES = ["00", "06", "12", "18"]
BUCKET_URL = "https://storage.googleapis.com/national-water-model"

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
METADATA_PATH = os.path.join(os.path.dirname(SCRIPT_DIR), "data", "metadata.json")


def shef_exists(date, region, cycle):
    """HEAD the public object; True if NOAA has posted this cycle's SHEF file."""
    url = (f"{BUCKET_URL}/nwm.{date:%Y%m%d}/short_range_coastal_{region}/"
           f"nwm.t{cycle}z.short_range_coastal.total_water.{region}.shef")
    req = urllib.request.Request(url, method="HEAD")
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return resp.status == 200
    except urllib.error.HTTPError as err:
        if err.code == 404:
            return False
        raise


def latest_available(region, now):
    """Newest (date, cycle) posted for `region`, searching today then yesterday,
    the same order fetch_and_parse.py uses."""
    today = now.date()
    for date in (today, today - dt.timedelta(days=1)):
        for cycle in reversed(CYCLES):
            if shef_exists(date, region, cycle):
                return date.isoformat(), cycle
    return None


def published():
    """(date, cycle) per region from the last published run."""
    try:
        with open(METADATA_PATH) as f:
            downloads = json.load(f).get("downloads", [])
    except (OSError, ValueError):
        return {}
    return {d["region"]: (d["date"], d["cycle"]) for d in downloads}


def decide(now):
    have = published()
    reasons = []
    for region in REGIONS:
        avail = latest_available(region, now)
        if avail is None:
            print(f"  {region}: nothing posted today or yesterday")
            continue
        current = have.get(region)
        print(f"  {region}: available {avail[0]} t{avail[1]}z, "
              f"published {current[0] + ' t' + current[1] + 'z' if current else 'none'}")
        if current is None or avail > current:
            reasons.append(region)
    return bool(reasons)


def main():
    now = dt.datetime.now(dt.timezone.utc)
    print(f"Checking for a new NWM cycle at {now:%Y-%m-%d %H:%M} UTC")
    try:
        new = decide(now)
    except Exception as err:  # network trouble: let the real pipeline report it
        print(f"  Check failed ({err}); running the pipeline anyway")
        new = True

    print("New cycle available: run the pipeline" if new else "Already up to date: skip")
    out = os.environ.get("GITHUB_OUTPUT")
    if out:
        with open(out, "a") as f:
            f.write(f"new={'true' if new else 'false'}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
