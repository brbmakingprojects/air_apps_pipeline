# Mobile Event ETL Pipeline

A production-style Python ETL pipeline that ingests raw mobile app event exports, resolves common data quality issues, and outputs a clean, analysis-ready dataset.

Built as a portfolio project targeting mobile app data analyst roles — specifically demonstrating ETL design, data quality monitoring, and handling of real-world issues found in event-driven pipelines.

---

## Project Structure

```
etl_project/
├── etl_pipeline.py     # main pipeline script
├── config.yaml         # all settings, thresholds, and mappings
├── requirements.txt    # Python dependencies
├── clean_events.csv    # pipeline output (generated on run)
└── pipeline.log        # run log (generated on run)

raw_events/
└── events_YYYY-MM-DD.json   # 14 daily raw event export files
```

---

## The Dataset

Synthetic mobile app event data modelled on exports from analytics platforms such as Amplitude and Mixpanel. Covers 320 users across 14 days (Nov 1–14 2024), generating ~12,800 raw events across 9 event types.

**Event types:**  `app_open` · `feature_used` · `paywall_viewed` · `onboarding_step_completed` · `subscription_started` · `subscription_cancelled` · `notification_received` · `notification_opened` · `session_ended`

**Injected data quality issues** (intentional, to mirror production reality):

| Issue | Volume | Root cause |
|---|---|---|
| Mixed timezones | All rows | Global user base across 6 timezones |
| Naive timestamps | ~15% | Pre-v2.0 SDK did not attach UTC offset |
| Null `user_id` | ~12% | Events fired before user authenticated |
| Null `session_id` | ~5% | Session tracking failure in SDK |
| Duplicate events | ~4% | At-least-once delivery — SDK retries on network drop |
| Schema drift (event names) | v2.1.0+ | App renamed `app_open` → `app_launched`, `feature_used` → `feature_engaged` |
| Schema drift (field names) | Day 10 (~2%) | Bad SDK version sent `userId` instead of `user_id` |

---

## Pipeline Steps

### Step 1 — Ingest
Loads all daily JSON files from `raw_events/` into a single DataFrame using `pd.json_normalize()`, which flattens the nested `properties` dict into queryable columns. Each row is tagged with its `source_file` for traceability.

### Step 2 — Standardise Field Names
Resolves camelCase or otherwise aliased field names introduced by inconsistent SDK versions. Aliases are defined in `config.yaml` under `schema.field_aliases` — adding a new alias requires no code change.

### Step 3 — Normalise Event Names
Maps renamed events back to their canonical names using `schema.event_name_map` in `config.yaml`. This ensures downstream dashboards and queries work off a single consistent event vocabulary regardless of which app version fired the event.

### Step 4 — Normalise Timestamps to UTC
Converts all timestamps to UTC. Two cases are handled:

- **Timezone-aware timestamps** — parsed and converted directly.
- **Naive timestamps** (no UTC offset) — assigned the fallback timezone defined in `config.yaml` (`Europe/Lisbon`, Air Apps HQ), with a logged warning. The assumption is documented rather than silent.

The output column is renamed `timestamp_utc` to be self-documenting.

### Step 5 — Deduplicate
Removes duplicate rows by `event_id`. The dataset is sorted by `timestamp_utc` first so the earliest send is retained — network retries typically carry a later timestamp.

### Step 6 — Handle Nulls
Null rows are flagged, not dropped.

- `is_anonymous = True` — events with no `user_id` are pre-authentication sessions. Dropping them would bias funnel volume metrics toward logged-in users only. They are valid top-of-funnel signals.
- `session_id_missing = True` — marks sessions where tracking failed. Analysts can exclude these from session-level aggregations without losing the event entirely.

### Step 7 — Data Quality Monitoring
Runs metric checks against alert thresholds defined in `config.yaml`. Any metric exceeding its threshold logs a `WARNING`, which in a production environment would trigger a Slack alert or monitoring dashboard notification. All checks pass on a clean run.

### Step 8 — Write Output
Writes the cleaned dataset to `clean_events.csv` with columns ordered by: identifiers → timestamp → event → quality flags → properties → metadata. In a cloud deployment this step would write Parquet to S3/GCS for BigQuery or Redshift ingestion.

---

## Output Schema

| Column | Type | Notes |
|---|---|---|
| `event_id` | string | Unique event identifier |
| `user_id` | string / null | Null for pre-auth events |
| `anonymous_id` | string | Device-level ID, always present |
| `session_id` | string / null | Null where session tracking failed |
| `timestamp_utc` | datetime | All events normalised to UTC |
| `event_name` | string | Canonical name (post schema-drift resolution) |
| `is_anonymous` | bool | True where `user_id` is null |
| `session_id_missing` | bool | True where `session_id` is null |
| `properties.*` | mixed | Flattened event properties |
| `source_file` | string | Origin JSON file for traceability |

---

## Configuration

All pipeline settings are externalised to `config.yaml`. No code changes are needed to:

- Point the pipeline at a different data directory
- Adjust data quality alert thresholds
- Add a new event name or field name mapping

---

## Setup & Run

```bash
# Install dependencies
pip install -r requirements.txt

# Run the pipeline
python etl_pipeline.py
```

Output files `clean_events.csv` and `pipeline.log` are written to the same directory.

---

## Requirements

- Python 3.9+
- pandas 2.2+
- pytz
- pyyaml
