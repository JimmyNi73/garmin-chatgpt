# Garmin data pipeline

Production refresh: rolling 30-day Garmin Personal API ingestion into MotherDuck, scheduled every two hours.

## Source and destination

- Garmin Personal API is the only ingestion source.
- MotherDuck database: `garmin_github`.
- The production workflow is `.github/workflows/garmin-motherdock-prod.yml`.
- No file archive or external file-storage integration is part of this pipeline.

## MotherDuck model

The loader writes fetched source records to `raw.garmin_payloads` and source-specific RAW tables such as `raw.activities`, `raw.sleep`, `raw.heart_rate`, `raw.hydration` and `raw.food_logs`. Full Garmin response envelopes and source-availability metadata are retained in RAW.

Activities are curated in `core.activities`; health measurements are curated in `core.daily_metrics`. The complete source activity JSON is retained in `core.activities.source_payload`. Workouts, devices and gear are modeled separately. SQL views publish canonical sleep, weight, HRV, VO2 max and training-performance models.

The supported ingestion set includes activity summaries/details/workouts; stress, steps, hydration, weight measurements/goals, sleep summaries, body battery, daily summaries, HRV summaries and wellness activity summaries; daily sleep, heart rate, HRV, SpO2, fitness age and food logs; plus profile settings, heart-rate zones, gear and device metadata. VO2 max is retained when supplied in activity summaries.

Training Readiness is not exposed by the documented Garmin Personal API endpoint set or supported `gc-personal` CLI. It is recorded as unsupported in source-availability metadata rather than silently represented as zero or inferred.

## Batch and restart behavior

- MotherDuck batch size is 100 records.
- Every committed health batch has a content-hash checkpoint. Activity batches checkpoint activity IDs only after activity, workout and device writes have committed.
- Checkpoints are stored in `raw.garmin_ingestion_progress` and scoped to the GitHub Actions run ID.
- A rerun of the same GitHub Actions run ID preserves committed RAW/CORE data and resumes from checkpoints.
- The workflow validates Garmin activity IDs, month and activity checkpoints, source-specific RAW versus generic RAW payload parity, and complete activity payload preservation from RAW into CORE before reporting success.
- Transient daily-endpoint failures abort the month; they are not recorded as successful empty data. Garmin no-data responses and historical HTTP 400 gaps are recorded separately as unavailable.
