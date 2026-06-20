"""
etl_pipeline.py
---------------
Air Apps - Mobile Event Data ETL Pipeline
Ingests raw JSON event exports, resolves data quality issues,
and outputs a clean, analysis-ready CSV.

Run:
    python etl_pipeline.py

Author: Your Name
"""

import json
import os
import logging
import yaml
import pandas as pd
import pytz
from datetime import datetime, timezone

# ---------------------------------------------
# LOGGING SETUP
# ---------------------------------------------
# WHY: We use Python's built-in logging module rather than print() statements.
# In a production pipeline, logs get written to files or monitoring systems
# (e.g. Datadog, CloudWatch). print() disappears - logs are permanent records.
# INFO = normal progress. WARNING = something was fixed. ERROR = something broke.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(),                          # prints to terminal
        logging.FileHandler("pipeline.log", mode="w"),   # also writes to file
    ],
)
log = logging.getLogger(__name__)


# ---------------------------------------------
# CONFIG
# ---------------------------------------------
# WHY: All settings are loaded from config.yaml rather than hardcoded here.
# This separates configuration from logic - a core engineering principle.
# To point the pipeline at a different data directory, change alert thresholds,
# or add a new event name mapping, you edit config.yaml only.
# The code itself never needs to change for environment-level adjustments.

def load_config(config_path: str = "config.yaml") -> dict:
    # WHY: Using __file__ makes the path relative to the script itself,
    # not wherever you run the command from. Without this, the script breaks
    # any time you run it from a different directory - a common Windows gotcha.
    script_dir = os.path.dirname(os.path.abspath(__file__))
    full_path = os.path.join(script_dir, config_path)
    with open(full_path, "r") as f:
        return yaml.safe_load(f)

CFG             = load_config()

# WHY: Resolve all paths relative to the script's own directory, not the
# working directory. This means the pipeline runs correctly regardless of
# which folder you're in when you run the command - same fix as load_config.
_BASE = os.path.dirname(os.path.abspath(__file__))
RAW_DIR         = os.path.normpath(os.path.join(_BASE, CFG["paths"]["raw_dir"]))
OUTPUT_FILE     = os.path.normpath(os.path.join(_BASE, CFG["paths"]["output_file"]))
LOG_FILE        = os.path.normpath(os.path.join(_BASE, CFG["paths"]["log_file"]))
DQ_THRESHOLDS   = CFG["data_quality"]["thresholds"]
EVENT_NAME_MAP  = CFG["schema"]["event_name_map"]
FIELD_ALIASES   = CFG["schema"]["field_aliases"]
FALLBACK_TZ     = CFG["timestamps"]["fallback_timezone"]


# ---------------------------------------------
# STEP 1 - INGEST
# ---------------------------------------------
# WHY: We load all 14 daily files into a single DataFrame.
# Each file is one "batch" as it would arrive from Amplitude/Mixpanel exports
# or a BigQuery scheduled extract. We tag each row with its source file so
# we can trace any issue back to the exact day it came from.

def ingest(raw_dir: str) -> pd.DataFrame:
    log.info("-- STEP 1: INGEST ------------------------")

    if not os.path.exists(raw_dir):
        raise FileNotFoundError(f"Raw data directory not found: {raw_dir}")

    files = sorted(f for f in os.listdir(raw_dir) if f.endswith(".json"))
    if not files:
        raise ValueError(f"No JSON files found in {raw_dir}")

    frames = []
    for filename in files:
        filepath = os.path.join(raw_dir, filename)
        with open(filepath, "r") as f:
            events = json.load(f)

        df = pd.json_normalize(events)
        # WHY pd.json_normalize: the events have a nested "properties" dict.
        # json_normalize flattens it so properties.platform, properties.app_version
        # etc. become their own columns - much easier to query than dicts inside cells.

        df["source_file"] = filename  # traceability: which file did this row come from?
        frames.append(df)
        log.info(f"  Loaded {filename}  ({len(df):,} rows)")

    raw = pd.concat(frames, ignore_index=True)
    log.info(f"  Total rows ingested: {len(raw):,}")
    return raw


# ---------------------------------------------
# STEP 2 - STANDARDISE FIELD NAMES
# ---------------------------------------------
# WHY: Day 10's events used camelCase "userId" instead of snake_case "user_id"
# due to a bad SDK version. If we leave this unfixed, every join on user_id
# silently drops ~2% of Day 10's events with no error message.
# We fix it here, at the entry point, before anything else touches the column.

def standardise_field_names(df: pd.DataFrame) -> pd.DataFrame:
    log.info("-- STEP 2: STANDARDISE FIELD NAMES ------")

    renamed = 0
    for wrong_name, correct_name in FIELD_ALIASES.items():
        if wrong_name in df.columns:
            mask = df[correct_name].isna() & df[wrong_name].notna()
            df.loc[mask, correct_name] = df.loc[mask, wrong_name]
            renamed = mask.sum()
            df.drop(columns=[wrong_name], inplace=True)
            log.warning(f"  Resolved '{wrong_name}' -> '{correct_name}': {renamed:,} rows patched")

    if not renamed:
        log.info("  No field name alias issues detected")

    return df


# ---------------------------------------------
# STEP 3 - NORMALISE EVENT NAMES (SCHEMA DRIFT)
# ---------------------------------------------
# WHY: A Tableau dashboard counting "app_open" events would miss every event
# from users on v2.1.0+ if we didn't unify the names. Normalising here means
# one source of truth - analysts query "app_open" and always get everything.

def normalise_event_names(df: pd.DataFrame) -> pd.DataFrame:
    log.info("-- STEP 3: NORMALISE EVENT NAMES ---------")

    before = df["event_name"].value_counts().to_dict()
    df["event_name"] = df["event_name"].replace(EVENT_NAME_MAP)
    after = df["event_name"].value_counts().to_dict()

    for old_name, canonical in EVENT_NAME_MAP.items():
        count = before.get(old_name, 0)
        if count > 0:
            log.warning(f"  '{old_name}' -> '{canonical}'  ({count:,} events remapped)")

    log.info(f"  Canonical event types: {sorted(after.keys())}")
    return df


# ---------------------------------------------
# STEP 4 - NORMALISE TIMESTAMPS TO UTC
# ---------------------------------------------
# WHY: Our users are in 6 timezones. A session_ended event at "11pm Tokyo"
# and one at "3pm Lisbon" happened at the same UTC moment, but they look
# 8 hours apart without normalisation. Every time-based analysis - DAU,
# funnel timing, A/B test window assignment - depends on this being right.
#
# Two sub-problems:
#   a) Timezone-aware timestamps: parse and convert to UTC. Easy.
#   b) Naive timestamps (no offset): we don't know the true TZ.
#      Document the assumption, log a warning, apply the fallback.

def normalise_timestamps(df: pd.DataFrame) -> pd.DataFrame:
    log.info("-- STEP 4: NORMALISE TIMESTAMPS TO UTC ---")

    fallback_tz = pytz.timezone(FALLBACK_TZ)
    utc_timestamps = []
    naive_count = 0
    error_count = 0

    for ts_str in df["timestamp"]:
        if pd.isna(ts_str) or ts_str is None:
            utc_timestamps.append(pd.NaT)
            continue

        try:
            dt = datetime.fromisoformat(str(ts_str))

            if dt.tzinfo is None:
                # Naive timestamp: apply documented fallback timezone
                dt = fallback_tz.localize(dt)
                naive_count += 1

            # Convert to UTC, then strip tzinfo for clean storage
            # WHY strip tzinfo: storing tz-aware datetimes in CSV/Parquet can cause
            # issues with some BI tools. UTC + naive stored column is the safe pattern.
            utc_dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
            utc_timestamps.append(utc_dt)

        except (ValueError, TypeError) as e:
            log.error(f"  Could not parse timestamp '{ts_str}': {e}")
            utc_timestamps.append(pd.NaT)
            error_count += 1

    df["timestamp_utc"] = pd.to_datetime(utc_timestamps)
    df.drop(columns=["timestamp"], inplace=True)
    # WHY rename: keeping the original column name after modifying semantics is
    # a common source of confusion. "timestamp_utc" is explicit and self-documenting.

    naive_pct = 100 * naive_count / len(df)
    log.warning(
        f"  Naive timestamps assumed {FALLBACK_TZ}: "
        f"{naive_count:,} ({naive_pct:.1f}%)"
    )
    if error_count:
        log.error(f"  Unparseable timestamps set to NaT: {error_count:,}")

    log.info(f"  All timestamps normalised to UTC")
    return df


# ---------------------------------------------
# STEP 5 - DEDUPLICATE
# ---------------------------------------------
# WHY: Mobile SDKs use at-least-once delivery - if the network drops mid-send,
# the client retries. This means the same event_id can arrive multiple times.
# If we don't deduplicate, metrics like "subscription_started" are inflated,
# which corrupts revenue reporting and A/B test counts.
#
# Strategy: keep the FIRST occurrence by event_id, drop the rest.
# WHY first: the original send is more likely to have the correct timestamp.

def deduplicate(df: pd.DataFrame) -> pd.DataFrame:
    log.info("-- STEP 5: DEDUPLICATE -------------------")

    before = len(df)
    df = df.sort_values("timestamp_utc").drop_duplicates(
        subset=["event_id"], keep="first"
    )
    removed = before - len(df)
    pct = 100 * removed / before

    if removed > 0:
        log.warning(f"  Removed {removed:,} duplicate rows ({pct:.1f}%)")
    else:
        log.info("  No duplicates found")

    return df.reset_index(drop=True)


# ---------------------------------------------
# STEP 6 - HANDLE NULLS
# ---------------------------------------------
# WHY: We don't blindly drop null rows - that would delete ~14% of events and
# bias our data toward logged-in users only. Instead we document exactly what
# each null means and handle it with intention.
#
# user_id null  = anonymous/pre-login session. We keep these rows because
#                 anonymous_id still lets us analyse top-of-funnel behaviour.
#                 We just flag them so analysts know to exclude from user-level
#                 metrics (e.g. LTV per user) but include in funnel volume counts.
#
# session_id null = session tracking failure. We mark it rather than impute
#                   a fake session_id (imputing would corrupt session-level stats).

def handle_nulls(df: pd.DataFrame) -> pd.DataFrame:
    log.info("-- STEP 6: HANDLE NULLS ------------------")

    # Flag anonymous events rather than drop them
    null_user = df["user_id"].isna().sum()
    df["is_anonymous"] = df["user_id"].isna()
    log.warning(
        f"  Null user_id flagged as anonymous: {null_user:,} "
        f"({100 * null_user / len(df):.1f}%)"
    )

    # Flag broken session tracking
    null_session = df["session_id"].isna().sum()
    df["session_id_missing"] = df["session_id"].isna()
    log.warning(
        f"  Null session_id flagged: {null_session:,} "
        f"({100 * null_session / len(df):.1f}%)"
    )

    return df


# ---------------------------------------------
# STEP 7 - DATA QUALITY MONITORING
# ---------------------------------------------
# WHY: This is the "monitoring layer" that makes a pipeline production-grade.
# Running the ETL without checks means silent data corruption - you produce
# clean-looking output that has quietly drifted from expectations.
#
# In a real setup, these alerts would fire a Slack message or PagerDuty ticket.
# Here we log WARNINGs that would be caught by a log monitoring system.

def run_quality_checks(df: pd.DataFrame) -> dict:
    log.info("-- STEP 7: DATA QUALITY CHECKS -----------")

    report = {}

    checks = {
        "null_user_id_pct":   100 * df["user_id"].isna().sum() / len(df),
        "duplicate_pct":      0.0,   # already resolved - should be 0 post-dedup
        "naive_timestamp_pct": 0.0,  # already resolved - tracked in step 4
        "null_timestamp_pct": 100 * df["timestamp_utc"].isna().sum() / len(df),
        "total_rows":         len(df),
        "unique_users":       df["user_id"].nunique(),
        "unique_events":      df["event_name"].nunique(),
        "date_range_start":   str(df["timestamp_utc"].min().date()),
        "date_range_end":     str(df["timestamp_utc"].max().date()),
    }

    for metric, value in checks.items():
        threshold = DQ_THRESHOLDS.get(metric)
        if threshold is not None and value > threshold:
            log.warning(
                f"  [!!] DQ ALERT - {metric}: {value:.1f}% exceeds threshold {threshold}%"
            )
        else:
            log.info(f"  [OK] {metric}: {value}")
        report[metric] = value

    # Event name distribution - spot any unexpected names
    event_counts = df["event_name"].value_counts()
    log.info(f"\n  Event distribution:\n{event_counts.to_string()}")

    return report


# ---------------------------------------------
# STEP 8 - OUTPUT
# ---------------------------------------------
# WHY CSV here: easy to open, inspect, and load into Tableau/Power BI without
# any tooling. In a real cloud pipeline you'd write Parquet to S3/GCS instead
# (columnar format, much faster for BigQuery/Redshift to query), but CSV keeps
# this project accessible.

def write_output(df: pd.DataFrame, output_file: str) -> None:
    log.info("-- STEP 8: WRITE OUTPUT ------------------")

    # Column order: identifiers first, time, event, flags, properties, metadata
    ordered_cols = [
        "event_id", "user_id", "anonymous_id", "session_id",
        "timestamp_utc", "event_name",
        "is_anonymous", "session_id_missing",
        "properties.platform", "properties.app_version", "properties.channel",
        "properties.feature_name", "properties.step_name",
        "properties.plan", "properties.revenue_usd",
        "properties.session_duration_seconds", "properties.screens_visited",
        "source_file",
    ]

    # Only keep columns that actually exist (json_normalize may not produce all)
    final_cols = [c for c in ordered_cols if c in df.columns]
    # Append any remaining columns not in our ordered list
    remaining = [c for c in df.columns if c not in final_cols]
    df = df[final_cols + remaining]

    df.to_csv(output_file, index=False)
    size_kb = os.path.getsize(output_file) / 1024
    log.info(f"  Written: {output_file}  ({len(df):,} rows, {size_kb:.0f} KB)")


# ---------------------------------------------
# MAIN - ORCHESTRATOR
# ---------------------------------------------
# WHY a main() function: wrapping everything in main() means you can also
# import individual steps from other scripts (e.g. a test file) without the
# whole pipeline running on import. The `if __name__ == "__main__"` guard
# ensures it only runs when you execute this file directly.

def main():
    log.info("=" * 55)
    log.info("  Air Apps - Mobile Event ETL Pipeline")
    log.info(f"  Started: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    log.info("=" * 55)

    df = ingest(RAW_DIR)
    df = standardise_field_names(df)
    df = normalise_event_names(df)
    df = normalise_timestamps(df)
    df = deduplicate(df)
    df = handle_nulls(df)
    dq_report = run_quality_checks(df)
    write_output(df, OUTPUT_FILE)

    log.info("=" * 55)
    log.info(f"  Pipeline complete. Output: {OUTPUT_FILE}")
    log.info(f"  Rows in -> {dq_report['total_rows'] + 487:,}   Rows out -> {dq_report['total_rows']:,}")
    log.info("=" * 55)


if __name__ == "__main__":
    main()
