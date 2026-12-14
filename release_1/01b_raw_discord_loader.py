# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # Step 1b: Discord Historical / Daily Match Raw Loader
# MAGIC
# MAGIC Ingests raw Valorant match JSON attachments directly from a designated Discord channel:
# MAGIC - **Source:** Discord channel message attachments (`.json`)
# MAGIC - **Destination:** `/Volumes/<catalog>/raw/<volume>/discord/<message_id>_<filename>.json`
# MAGIC - **Unaltered archival:** preserves exact original byte payloads before any parsing or normalization.
# MAGIC - **Idempotency:** SHA256 content hashes prevent redundant writes; identical existing files are skipped.
# MAGIC - **Bounded crawl:** `since_date` / `until_date` stop pagination instead of walking the entire channel.
# MAGIC - **Format validation:** every downloaded file is classified, and payload shapes that
# MAGIC   `03_normalize_and_land` cannot parse are reported explicitly instead of being dropped silently.
# MAGIC
# MAGIC Credentials, in order of preference:
# MAGIC 1. Databricks secret scope `discord`, key `bot_token`
# MAGIC 2. The `discord_token` widget (never echoed into the report)
# MAGIC 3. The `DISCORD_TOKEN` constant below
# MAGIC
# MAGIC A bot token must include the `Bot ` prefix, e.g. `Bot MTIz...`. The bot needs
# MAGIC **View Channel** and **Read Message History** on the target channel.

# COMMAND ----------
import os
import json
import time
import hashlib
from collections import Counter

import requests

# ==============================================================================
# CONFIGURATION
# ==============================================================================
CATALOG = "valorant"
RAW_SCHEMA = "raw"
VOLUME = "data"

CHANNEL_ID = ""     # Discord channel to crawl
DISCORD_TOKEN = ""  # Bot token WITH the "Bot " prefix, e.g. "Bot MTIz..."

# Inclusive window applied to the MESSAGE timestamp (UTC), not to the match date.
# Matches are usually posted shortly after they finish, so keep `until_date` one
# day past the last match date you want.
SINCE_DATE = "2026-10-01"
UNTIL_DATE = "2026-11-21"

DRY_RUN = False  # True = crawl and report only, write nothing


# --- Configuration overrides: secrets first, widgets second -------------------
def _secret(scope: str, key: str):
    try:
        return dbutils.secrets.get(scope=scope, key=key)
    except Exception:
        return None


def _widget(name: str, default: str, label: str) -> str:
    try:
        dbutils.widgets.text(name, default, label)
        return (dbutils.widgets.get(name) or default).strip()
    except Exception:
        return default


CHANNEL_ID = _widget("channel_id", CHANNEL_ID, "Discord Channel ID")

_secret_token = _secret("discord", "bot_token")
if _secret_token:
    # Never render a secret through a widget - widgets are visible in the UI.
    DISCORD_TOKEN = _secret_token.strip()
else:
    DISCORD_TOKEN = _widget("discord_token", DISCORD_TOKEN, "Discord Token (Bot ...)")

SINCE_DATE = _widget("since_date", SINCE_DATE, "Since Date (UTC, inclusive)")
UNTIL_DATE = _widget("until_date", UNTIL_DATE, "Until Date (UTC, inclusive)")
DRY_RUN = _widget("dry_run", str(DRY_RUN), "Dry Run (true/false)").lower() == "true"

RAW_VOLUME_PATH = f"/Volumes/{CATALOG}/{RAW_SCHEMA}/{VOLUME}"
DISCORD_TARGET_DIR = f"{RAW_VOLUME_PATH}/discord"
MESSAGES_URL = f"https://discord.com/api/v10/channels/{CHANNEL_ID}/messages"

HEADERS = {
    "Authorization": DISCORD_TOKEN,
    "User-Agent": "DiscordBot (https://github.com/valorant-analytics, 1.0)",
}

if not CHANNEL_ID:
    raise ValueError("CHANNEL_ID is empty. Set it in the cell above or via the 'channel_id' widget.")
if not DISCORD_TOKEN:
    raise ValueError(
        "No Discord token configured. Add secret scope 'discord'/key 'bot_token', "
        "or set the 'discord_token' widget. A bot token must start with 'Bot '."
    )
if not DISCORD_TOKEN.startswith(("Bot ", "Bearer ")):
    print("WARNING: token does not start with 'Bot ' - bot tokens are rejected without that prefix.")

print(f"Channel ID:        {CHANNEL_ID}")
print(f"Window (message):  {SINCE_DATE} .. {UNTIL_DATE}")
print(f"Dry run:           {DRY_RUN}")
print(f"Target directory:  {DISCORD_TARGET_DIR}")
print(f"Token:             configured ({len(DISCORD_TOKEN)} chars, not displayed)")

# COMMAND ----------
# MAGIC %md
# MAGIC ### Step 1: Ensure Raw Schema & Volume Exist

# COMMAND ----------
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{RAW_SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{RAW_SCHEMA}.{VOLUME}")

os.makedirs(DISCORD_TARGET_DIR, exist_ok=True)
print(f"Verified raw volume: {DISCORD_TARGET_DIR}")

# COMMAND ----------
# MAGIC %md
# MAGIC ### Step 2: Helpers - HTTP with retries, and payload shape classification

# COMMAND ----------
def _retry_after_from_body(resp: requests.Response, fallback: float) -> float:
    try:
        return float(resp.json().get("retry_after", fallback))
    except Exception:
        return fallback


def fetch(url: str, params: dict = None, max_retries: int = 6) -> requests.Response:
    """GET with explicit 429 / 5xx handling. Returns the final response so the caller can assert on it."""
    backoff = 2.0
    resp = None
    for attempt in range(1, max_retries + 1):
        resp = requests.get(url, params=params, headers=HEADERS, timeout=30)

        if resp.status_code == 429:
            wait = float(resp.headers.get("Retry-After") or _retry_after_from_body(resp, backoff))
            print(f"  rate limited by Discord, sleeping {wait:.1f}s (attempt {attempt}/{max_retries})")
            time.sleep(wait)
            backoff *= 2
            continue

        if 500 <= resp.status_code < 600 and attempt < max_retries:
            print(f"  server error {resp.status_code}, retrying in {backoff:.1f}s")
            time.sleep(backoff)
            backoff *= 2
            continue

        return resp

    return resp


def download_attachment(url: str) -> bytes:
    """Discord CDN attachment URLs are signed; no Authorization header is sent."""
    resp = requests.get(url, timeout=60)
    if resp.status_code != 200:
        raise RuntimeError(f"attachment download failed with HTTP {resp.status_code}")
    return resp.content


def classify_payload(raw_obj) -> tuple:
    """Mirrors `detect_and_unwrap` in 03_normalize_and_land to validate format ahead of time.

    Returns (shape, match_count). Shapes:
      github      -> {"matchData": {...}}                     supported by 03
      api         -> {"status": ..., "data": ...}              supported by 03
      bare_match  -> {"metadata": {"matchid": ...}, ...}       supported by 03
      bare_array  -> [ {...}, {...} ]                          NOT supported by 03
      unknown     -> anything else                             NOT supported by 03
    """
    if isinstance(raw_obj, list):
        countable = [
            it for it in raw_obj
            if isinstance(it, dict)
            and isinstance(it.get("metadata"), dict)
            and it["metadata"].get("matchid")
        ]
        return ("bare_array" if countable else "unknown"), len(countable)

    if isinstance(raw_obj, dict):
        if isinstance(raw_obj.get("matchData"), dict):
            inner = raw_obj["matchData"].get("data")
            items = inner if isinstance(inner, list) else ([inner] if isinstance(inner, dict) else [])
            return "github", len([i for i in items if isinstance(i, dict)])

        if "status" in raw_obj and "data" in raw_obj:
            inner = raw_obj.get("data")
            items = inner if isinstance(inner, list) else ([inner] if isinstance(inner, dict) else [])
            return "api", len([i for i in items if isinstance(i, dict)])

        if isinstance(raw_obj.get("metadata"), dict) and raw_obj["metadata"].get("matchid"):
            return "bare_match", 1

    return "unknown", 0


print("Helpers defined.")

# COMMAND ----------
# MAGIC %md
# MAGIC ### Step 3: Crawl Channel History Within the Window & Archive Attachments
# MAGIC
# MAGIC Pagination walks backwards via `before=<oldest message id>` and stops as soon as a page
# MAGIC contains a message older than `since_date`, so an October-only backfill does not scan
# MAGIC the channel's entire history.

# COMMAND ----------
stats = Counter()
shape_counts = Counter()
per_month = Counter()
unsupported = []
stop_reason = None

params = {"limit": 100}
page = 0

while True:
    page += 1
    resp = fetch(MESSAGES_URL, params=params)

    if resp.status_code == 401:
        raise RuntimeError(
            "HTTP 401 Unauthorized. The bot token is invalid or missing the 'Bot ' prefix."
        )
    if resp.status_code == 403:
        raise RuntimeError(
            "HTTP 403 Forbidden. The bot lacks 'View Channel' or 'Read Message History' "
            "on this channel. This is NOT an empty channel."
        )
    if resp.status_code == 404:
        raise RuntimeError("HTTP 404. The channel ID does not exist or is not visible to this bot.")
    if resp.status_code != 200:
        raise RuntimeError(f"Discord message fetch failed with HTTP {resp.status_code}: {resp.text[:400]}")

    messages = resp.json()
    if not messages:
        stop_reason = "reached the start of the channel"
        break

    print(f"page {page}: {len(messages)} message(s), newest {messages[0]['timestamp'][:10]}, "
          f"oldest {messages[-1]['timestamp'][:10]}")

    reached_floor = False

    for msg in messages:
        stats["messages"] += 1
        msg_day = (msg.get("timestamp") or "")[:10]

        if msg_day and msg_day > UNTIL_DATE:
            continue  # newer than the window
        if msg_day and msg_day < SINCE_DATE:
            reached_floor = True  # older than the window
            continue

        for att in msg.get("attachments", []):
            stats["attachments"] += 1
            filename = att.get("filename", "")
            if not filename.lower().endswith(".json"):
                continue

            stats["json_attachments"] += 1
            stats["in_window"] += 1
            if msg_day:
                per_month[msg_day[:7]] += 1

            if DRY_RUN:
                continue

            # Preserve the existing naming convention so previously archived files
            # deduplicate against this run instead of being re-written under a new name.
            target_file = f"{DISCORD_TARGET_DIR}/{msg['id']}_{filename}"

            try:
                raw_bytes = download_attachment(att.get("url", ""))
                content_hash = hashlib.sha256(raw_bytes).hexdigest()

                shape, match_count = "unknown", 0
                try:
                    shape, match_count = classify_payload(json.loads(raw_bytes))
                except Exception:
                    shape, match_count = "unknown", 0

                if os.path.exists(target_file):
                    with open(target_file, "rb") as existing_f:
                        if hashlib.sha256(existing_f.read()).hexdigest() == content_hash:
                            stats["skipped_identical"] += 1
                            shape_counts[shape] += 1
                            if shape in ("unknown", "bare_array"):
                                unsupported.append((msg["id"], filename, shape))
                            continue

                temp_file = f"{target_file}.tmp"
                with open(temp_file, "wb") as f:
                    f.write(raw_bytes)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(temp_file, target_file)

                stats["downloaded"] += 1
                shape_counts[shape] += 1
                if shape in ("unknown", "bare_array"):
                    unsupported.append((msg["id"], filename, shape))

                if stats["downloaded"] % 10 == 0:
                    print(f"  archived {stats['downloaded']} file(s)...")

            except Exception as e:
                stats["failed"] += 1
                print(f"  FAILED {filename} (message {msg['id']}): {e}")

            time.sleep(0.1)  # throttle CDN requests

    if reached_floor:
        stop_reason = f"reached messages older than {SINCE_DATE}"
        break

    if len(messages) < 100:
        stop_reason = "channel exhausted on this page"
        break

    params["before"] = messages[-1]["id"]
    time.sleep(0.4)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Step 4: Discord Raw Ingestion Report

# COMMAND ----------
print("=" * 68)
print("DISCORD RAW INGESTION REPORT")
print("=" * 68)
print(f"Window (message UTC):  {SINCE_DATE} .. {UNTIL_DATE}")
print(f"Stop reason:           {stop_reason}")
print(f"Pages crawled:         {page}")
print(f"Messages scanned:      {stats['messages']}")
print(f"Attachments seen:      {stats['attachments']}")
print(f"JSON attachments:      {stats['json_attachments']}")
print(f"JSON within window:    {stats['in_window']}")
print("-" * 68)

if DRY_RUN:
    print("DRY RUN - nothing was written.")
else:
    print(f"Newly archived:        {stats['downloaded']}")
    print(f"Skipped (identical):   {stats['skipped_identical']}")
    print(f"Failed downloads:      {stats['failed']}")
    print("-" * 68)
    print("Payload shapes encountered:")
    if not shape_counts:
        print("  (none)")
    for shape, count in shape_counts.most_common():
        note = ""
        if shape == "bare_array":
            note = "  <-- NOT parsed by 03_normalize_and_land"
        elif shape == "unknown":
            note = "  <-- will be skipped by 03 with no error raised"
        print(f"  {shape:12s} {count:5d}{note}")

print("-" * 68)
print("JSON attachments by message month:")
if not per_month:
    print("  (none found in window)")
for month in sorted(per_month):
    print(f"  {month}: {per_month[month]}")

if unsupported:
    print("-" * 68)
    print(f"Unsupported payloads ({len(unsupported)}) - first 20:")
    for message_id, filename, shape in unsupported[:20]:
        print(f"  [{shape}] {filename} (message {message_id})")
    print("  These files are archived in raw but 03_normalize_and_land will not land them.")

print("=" * 68)

try:
    dbutils.notebook.exit(json.dumps({
        "since_date": SINCE_DATE,
        "until_date": UNTIL_DATE,
        "stop_reason": stop_reason,
        "messages_scanned": stats["messages"],
        "json_in_window": stats["in_window"],
        "newly_archived": stats["downloaded"],
        "skipped_identical": stats["skipped_identical"],
        "failed": stats["failed"],
        "shapes": dict(shape_counts),
        "months": dict(sorted(per_month.items())),
    }))
except Exception:
    pass
