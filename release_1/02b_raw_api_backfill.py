# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # Step 2b: HenrikDev Historical Backfill Raw Loader (Stored Matches -> v2 Match)
# MAGIC 
# MAGIC Fetches missing competitive matches since a target `since_date` (default `2026-10-01`, for systemctl's PUUID) using:
# MAGIC 1. `GET /valorant/v1/by-puuid/stored-matches/{region}/{puuid}` to discover match IDs beyond `v3`'s 10-match cap.
# MAGIC 2. `GET /valorant/v2/match/{match_id}` to retrieve full unaltered match payloads (`{"status": 200, "data": {...}}`).
# MAGIC 3. Archives each missing match to `/Volumes/<catalog>/raw/<volume>/api/YYYY/MM/DD/api_backfill_<match_id>.json`.
# MAGIC 
# MAGIC Idempotent: skips any `match_id` already marked `SUCCESS` in `valorant.landing.ingestion_control` or already archived.

# COMMAND ----------
import os
import glob
import json
import time
import hashlib
from datetime import datetime, timezone
import requests

# ==============================================================================
# CONFIGURATION
# ==============================================================================
API_KEY = "HDEV-c897243f-3b2e-4962-b1f4-4f9f9e272b44"
PUUID = "59bae8f3-025c-5dcc-9a1c-c903279e4145"  # systemctl start#4575 - daily API calls were made on this ID
REGION = "ap"
MODE = "competitive"
SINCE_DATE = "2026-10-01"  # Inclusive UTC date YYYY-MM-DD (Oct/Nov gap)

CATALOG = "valorant"
RAW_SCHEMA = "raw"
LANDING_SCHEMA = "landing"
VOLUME = "data"

# Databricks Widgets support (optional)
try:
    import IPython
    ipython = IPython.get_ipython()
    if ipython and "dbutils" in ipython.user_ns:
        dbutils = ipython.user_ns["dbutils"]
        dbutils.widgets.text("puuid", PUUID, "Player PUUID")
        dbutils.widgets.text("since_date", SINCE_DATE, "Since Date (YYYY-MM-DD)")
        dbutils.widgets.text("mode", MODE, "Game Mode")
        PUUID = (dbutils.widgets.get("puuid") or PUUID).strip()
        SINCE_DATE = (dbutils.widgets.get("since_date") or SINCE_DATE).strip()
        MODE = (dbutils.widgets.get("mode") or MODE).strip()
except Exception:
    pass

RAW_VOLUME_PATH = f"/Volumes/{CATALOG}/{RAW_SCHEMA}/{VOLUME}"
API_TARGET_DIR = f"{RAW_VOLUME_PATH}/api"
CONTROL_TABLE = f"{CATALOG}.{LANDING_SCHEMA}.ingestion_control"

print(f"Player PUUID:        {PUUID}")
print(f"Since Date (UTC):    {SINCE_DATE}")
print(f"Game Mode:           {MODE}")
print(f"Target Raw API Root: {API_TARGET_DIR}")
print(f"Control Table:       {CONTROL_TABLE}")

# COMMAND ----------
# MAGIC %md
# MAGIC ### Step 1: Ensure Raw Schema & Volume Exist and Load Existing Match IDs

# COMMAND ----------
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{RAW_SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{RAW_SCHEMA}.{VOLUME}")
os.makedirs(API_TARGET_DIR, exist_ok=True)

try:
    existing_df = spark.sql(
        f"SELECT match_id FROM {CONTROL_TABLE} WHERE ingestion_status = 'SUCCESS'"
    )
    successful_ids = {row["match_id"] for row in existing_df.collect()}
except Exception:
    successful_ids = set()

existing_backfill_files = glob.glob(f"{API_TARGET_DIR}/**/api_backfill_*.json", recursive=True)
archived_ids = {
    os.path.basename(p).replace("api_backfill_", "").replace(".json", "")
    for p in existing_backfill_files
}

skip_ids = successful_ids | archived_ids
print(f"Found {len(successful_ids)} landed match(es) in control table and {len(archived_ids)} archived backfill file(s).")

# COMMAND ----------
# MAGIC %md
# MAGIC ### Step 2: Discover Match IDs via `stored-matches`

# COMMAND ----------
headers = {
    "Authorization": API_KEY.strip(),
    "Accept": "application/json",
    "User-Agent": "Databricks-Valorant-Backfill/1.0",
}

def request_with_retry(url: str, params: dict = None, max_retries: int = 5) -> requests.Response:
    """Performs GET request with explicit handling for HTTP 429 rate limits and transient 5xx."""
    backoff = 2.0
    for attempt in range(1, max_retries + 1):
        resp = requests.get(url, params=params, headers=headers, timeout=30)
        if resp.status_code == 429:
            retry_after = float(resp.headers.get("Retry-After", backoff))
            print(f"Rate limited (429). Sleeping {retry_after}s (attempt {attempt}/{max_retries})...")
            time.sleep(retry_after)
            backoff *= 2
            continue
        if resp.status_code >= 500 and attempt < max_retries:
            print(f"Server error {resp.status_code}. Retrying in {backoff}s...")
            time.sleep(backoff)
            backoff *= 2
            continue
        return resp
    return resp

stored_url = f"https://api.henrikdev.xyz/valorant/v1/by-puuid/stored-matches/{REGION}/{PUUID}"
stored_matches = []
page = 1

while True:
    resp = request_with_retry(stored_url, params={"mode": MODE, "size": 100, "page": page})
    if resp.status_code != 200:
        raise RuntimeError(f"HenrikDev stored-matches failed with HTTP {resp.status_code}: {resp.text}")

    batch = resp.json().get("data", [])
    if not isinstance(batch, list) or not batch:
        break

    stored_matches.extend(batch)
    oldest_started = batch[-1].get("meta", {}).get("started_at", "")
    if oldest_started and oldest_started[:10] < SINCE_DATE:
        break
    if len(batch) < 100:
        break
    page += 1
    time.sleep(0.5)

candidates = []
for item in stored_matches:
    meta = item.get("meta") or {}
    match_id = meta.get("id")
    started_at = meta.get("started_at", "")
    if match_id and started_at[:10] >= SINCE_DATE:
        candidates.append((match_id, started_at, (meta.get("map") or {}).get("name", "Unknown")))

pending = [c for c in candidates if c[0] not in skip_ids]
print(f"Discovered {len(candidates)} match(es) since {SINCE_DATE}. Pending backfill: {len(pending)} match(es).")

# COMMAND ----------
# MAGIC %md
# MAGIC ### Step 3: Fetch Full Payloads via `v2/match/{match_id}` & Archive to Raw Volume

# COMMAND ----------
archived_count = 0
failed_count = 0
failures = []

for idx, (match_id, started_at, map_name) in enumerate(pending, 1):
    match_url = f"https://api.henrikdev.xyz/valorant/v2/match/{match_id}"
    try:
        resp = request_with_retry(match_url)
        if resp.status_code != 200:
            raise RuntimeError(f"HTTP {resp.status_code}: {resp.text[:300]}")

        payload = resp.json()
        data_obj = payload.get("data")
        if not isinstance(data_obj, dict) or data_obj.get("metadata", {}).get("matchid") != match_id:
            raise ValueError(f"Unexpected payload structure for match_id={match_id}")

        date_folder = started_at[:10].replace("-", "/") if len(started_at) >= 10 else datetime.now(timezone.utc).strftime("%Y/%m/%d")
        target_folder = f"{API_TARGET_DIR}/{date_folder}"
        os.makedirs(target_folder, exist_ok=True)

        target_filepath = f"{target_folder}/api_backfill_{match_id}.json"
        temp_filepath = f"{target_filepath}.tmp"
        raw_bytes = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")

        with open(temp_filepath, "wb") as f:
            f.write(raw_bytes)
            f.flush()
            os.fsync(f.fileno())
        os.replace(temp_filepath, target_filepath)

        archived_count += 1
        print(f"[{idx}/{len(pending)}] Archived {match_id} ({started_at[:10]} | {map_name}) -> {target_filepath}")

    except Exception as e:
        failed_count += 1
        err_detail = f"{match_id} ({started_at[:10]} | {map_name}): {e}"
        failures.append(err_detail)
        print(f"[{idx}/{len(pending)}] FAILED {err_detail}")

    time.sleep(0.5)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Step 4: Backfill Summary

# COMMAND ----------
print("=" * 60)
print("HENRIKDEV HISTORICAL BACKFILL SUMMARY")
print("=" * 60)
print(f"Since Date (UTC):       {SINCE_DATE}")
print(f"Total Matches Found:    {len(candidates)}")
print(f"Skipped (Already Have): {len(candidates) - len(pending)}")
print(f"Newly Archived (Raw):   {archived_count}")
print(f"Failed:                 {failed_count}")
print(f"Raw Volume Root:        {API_TARGET_DIR}")
print("=" * 60)

if failed_count > 0:
    raise RuntimeError(f"Backfill finished with {failed_count} failed match(es): {failures}")

try:
    dbutils.notebook.exit(json.dumps({
        "since_date": SINCE_DATE,
        "total_found": len(candidates),
        "skipped": len(candidates) - len(pending),
        "newly_archived": archived_count,
        "failed": failed_count,
    }))
except Exception:
    pass
