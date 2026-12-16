"""Garmin Personal API client and read-only data retrieval helpers.

This module contains no archive storage or third-party file-export integration.
"""
from __future__ import annotations

import json
import logging
import os
import random
import re
import subprocess
import time
from datetime import date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from garmin_personal_api.api_keys import resolve_api_key
from garmin_personal_api.auth import PersonalApiAuthenticator
from garmin_personal_api.client import GarminPersonalApiClient

LOG = logging.getLogger("garmin_client")
TZ = ZoneInfo("Europe/Stockholm")
PAGE_SIZE = 100
REQUEST_PAUSE = float(os.getenv("GARMIN_REQUEST_PAUSE_SECONDS", "1"))
BATCH_PAUSE = float(os.getenv("GARMIN_BATCH_PAUSE_SECONDS", "20"))
MAX_RETRIES = int(os.getenv("GARMIN_MAX_RETRIES", "8"))
REQUESTS_BETWEEN_PAUSES = 50

DEVICE_MODEL_OVERRIDES = {
    "3819067544": {"device_model": "Garmin Forerunner 305"},
    "3934164543": {"device_model": "Garmin fēnix 3 HR"},
    "3359313181": {
        "device_model": "Garmin fēnix 6 Sapphire",
        "part_number": "010-02158-11",
        "model_source": "user_confirmed_purchase",
    },
    "3503792255": {"device_model": "Garmin epix Pro (Gen 2), 47 mm Sapphire"},
}

def fetch_gear_data(cli: GarminCLI) -> tuple[dict[int, dict[str, Any]], dict[str, int]]:
    """Fetch Garmin gear and gear-to-activity links through read-only Personal API endpoints."""
    profile_ok, profile = optional(cli, [], "profile-settings for gear", "profile-settings")
    if not profile_ok or not isinstance(profile, dict):
        raise RuntimeError("Cannot retrieve profile settings required for gear export")
    profile_id = profile.get("userProfilePk") or profile.get("userProfileId")
    if profile_id is None:
        for value in profile.values():
            if isinstance(value, dict):
                profile_id = value.get("userProfilePk") or value.get("userProfileId")
                if profile_id is not None:
                    break
    if profile_id is None:
        # Stable profile key confirmed in the user's Garmin Connect export.
        profile_id = 3889253

    api_key = resolve_api_key()
    with PersonalApiAuthenticator() as auth:
        token = auth.obtain_token(api_key)
        with GarminPersonalApiClient(token.access_token) as client:
            gear_response = client.get(
                "/gear-service/gear/filterGear",
                params={"userProfilePk": str(profile_id)},
            )

            # Garmin returns a wrapper containing both the gear registry and
            # the activity links. The export format is typically a one-item
            # list: [{"gearDTOS": [...], "gearActivityDTOs": {...}}].
            payload = gear_response
            if isinstance(payload, list) and len(payload) == 1 and isinstance(payload[0], dict):
                payload = payload[0]
            if isinstance(payload, dict):
                gear_rows = payload.get("gearDTOS", [])
                gear_activity_rows = payload.get("gearActivityDTOs", {})
            elif isinstance(payload, list):
                # Keep compatibility with responses containing gear rows only.
                gear_rows = payload
                gear_activity_rows = {}
            else:
                raise RuntimeError("Garmin gear endpoint returned an unexpected response")

            if not isinstance(gear_rows, list) or not isinstance(gear_activity_rows, dict):
                raise RuntimeError("Garmin gear endpoint returned an invalid gear payload")

            registry: dict[int, dict[str, Any]] = {}
            activity_to_gear: dict[str, int] = {}
            for item in gear_rows:
                if not isinstance(item, dict) or item.get("gearPk") is None:
                    continue
                gear_id = int(item["gearPk"])
                registry[gear_id] = item

            # gearActivityDTOs is keyed by gearPk and contains activityId rows.
            # Do not call the old UUID-based endpoint: it returned 404 and is
            # unnecessary when Garmin supplies the complete mapping here.
            ambiguous_activity_ids: set[str] = set()
            for gear_key, links in gear_activity_rows.items():
                if not isinstance(links, list):
                    continue
                try:
                    gear_id = int(gear_key)
                except (TypeError, ValueError):
                    continue
                for link in links:
                    if not isinstance(link, dict) or link.get("activityId") is None:
                        continue
                    link_gear_id = link.get("gearPk", gear_id)
                    try:
                        link_gear_id = int(link_gear_id)
                    except (TypeError, ValueError):
                        continue
                    aid = str(link["activityId"])
                    previous = activity_to_gear.get(aid)
                    if previous is not None and previous != link_gear_id:
                        ambiguous_activity_ids.add(aid)
                    else:
                        activity_to_gear[aid] = link_gear_id

            # A handful of Garmin exports contain conflicting assignments.
            # Leave those activities unmapped rather than attributing the wrong shoe.
            for aid in ambiguous_activity_ids:
                activity_to_gear.pop(aid, None)
    LOG.info("Fetched %d gear items and %d unambiguous activity-to-gear links "
             "(%d ambiguous assignments skipped)",
             len(registry), len(activity_to_gear), len(ambiguous_activity_ids))
    return registry, activity_to_gear

def enrich_gear_records(rows: list[dict[str, Any]],
                        registry: dict[int, dict[str, Any]],
                        activity_to_gear: dict[str, int]) -> None:
    """Enrich from the Garmin assignment map; fall back only to IDs in activity payloads."""
    for row in rows:
        summary = row.get("summary", {})
        aid = activity_id(summary) if isinstance(summary, dict) else None
        gear_id = activity_to_gear.get(aid) if aid else None
        gear_payload = registry.get(gear_id) if gear_id is not None else None
        if gear_id is None:
            # Some Garmin activity details carry a direct gear primary key even
            # when the separate gear registry endpoint is unavailable.
            for source in (row.get("detail"), summary):
                if not isinstance(source, dict):
                    continue
                candidate = source.get("gearPk", source.get("gearId", source.get("gear_id")))
                try:
                    gear_id = int(candidate) if candidate is not None else None
                except (TypeError, ValueError):
                    gear_id = None
                if gear_id is not None:
                    gear_payload = registry.get(gear_id)
                    break
        row["gear"] = (
            {"gear_id": gear_id, "gear": gear_payload}
            if gear_id is not None else None
        )

def enrich_device_ids(value: Any) -> Any:
    """Add a resolved device model wherever a Garmin payload includes deviceId."""
    if isinstance(value, list):
        return [enrich_device_ids(item) for item in value]
    if isinstance(value, dict):
        result = {key: enrich_device_ids(item) for key, item in value.items()}
        device_id = result.get("deviceId", result.get("device_id"))
        if device_id is not None:
            device_id = str(device_id)
            result["device_id"] = device_id
            result["device_model"] = DEVICE_MODEL_OVERRIDES.get(device_id, {}).get("device_model")
        return result
    return value

def device_info_for_activity(row: dict[str, Any]) -> dict[str, Any] | None:
    """Return the device identity attached to an activity, when Garmin supplies it."""
    for section in ("summary", "detail"):
        value = row.get(section)
        if not isinstance(value, dict):
            continue
        device_id = value.get("deviceId", value.get("device_id"))
        if device_id is None:
            continue
        device_id = str(device_id)
        override = DEVICE_MODEL_OVERRIDES.get(device_id, {})
        return {
            "device_id": device_id,
            "device_model": override.get("device_model"),
            "part_number": override.get("part_number"),
            "model_source": override.get("model_source", "garmin_device_registry"),
        }
    return None

def device_registry(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Build a deduplicated registry from device IDs present in exported activities."""
    devices: dict[str, dict[str, Any]] = {}
    for row in rows:
        info = device_info_for_activity(row)
        if info:
            devices[info["device_id"]] = info
    for device_id, override in DEVICE_MODEL_OVERRIDES.items():
        if device_id in devices:
            devices[device_id].update(override)
    return [devices[key] for key in sorted(devices)]

def retry_after(stderr: str) -> int | None:
    text = stderr or ""
    # Honor Garmin/Cloudflare's explicit retry_after in 5xx responses.
    for pattern in (
        r'"retryInSeconds"\s*:\s*(\d+)',
        r'"retry_after"\s*:\s*(\d+)',
    ):
        match = re.search(pattern, text, re.I)
        if match:
            return max(1, int(match.group(1)))
    if re.search(r"HTTP\s*429|Too Many Requests", text, re.I):
        return 30
    return None

class GarminCLI:
    def __init__(self) -> None:
        self.request_count = 0

    def run(self, label: str, *args: str) -> Any:
        command = ["gc-personal", "--quiet", *args]
        for attempt in range(MAX_RETRIES + 1):
            if self.request_count:
                time.sleep(REQUEST_PAUSE)
            try:
                result = subprocess.run(command, capture_output=True, text=True,
                                        encoding="utf-8", errors="replace", timeout=180)
            except subprocess.TimeoutExpired as exc:
                if attempt >= MAX_RETRIES:
                    raise RuntimeError(f"{label} timed out after {MAX_RETRIES + 1} attempts") from exc
                wait = min(60, 5 * (attempt + 1)) + random.uniform(0, 2)
                LOG.warning("%s timed out; retrying in %.0f sec (attempt %d/%d)",
                            label, wait, attempt + 1, MAX_RETRIES)
                time.sleep(wait)
                continue
            if result.returncode == 0:
                self.request_count += 1
                if self.request_count % REQUESTS_BETWEEN_PAUSES == 0:
                    LOG.info("Completed %d Garmin requests; pausing %.0f sec",
                             self.request_count, BATCH_PAUSE)
                    time.sleep(BATCH_PAUSE)
                raw = result.stdout.strip()
                if not raw:
                    return None
                try:
                    return json.loads(raw)
                except json.JSONDecodeError as exc:
                    raise RuntimeError(f"{label}: invalid JSON: {exc}") from exc
            wait = retry_after(result.stderr)
            server_error = bool(re.search(r"HTTP\\s*5\\d\\d", result.stderr or "", re.I))
            if server_error:
                # The Garmin API occasionally returns transient 5xx/Cloudflare
                # gateway errors. Give it three total attempts, 60 seconds apart.
                if attempt >= 2:
                    raise RuntimeError(f"{label} failed after 3 attempts: {result.stderr.strip()}")
                wait = 60
            else:
                transient_network_error = bool(re.search(
                    r"SSL|UNEXPECTED_EOF|EOF occurred|connection (?:reset|aborted|error)|"
                    r"remote end closed|remote disconnected|max retries exceeded|"
                    r"temporarily unavailable|timed? out|name or service not known",
                    result.stderr or "", re.I,
                ))
                if wait is None and transient_network_error:
                    wait = min(60, 5 * (attempt + 1))
            if wait is None or attempt >= MAX_RETRIES:
                raise RuntimeError(f"{label} failed: {result.stderr.strip()}")
            wait += random.uniform(0, 2)
            LOG.warning("%s transient Garmin failure; retrying in %.0f sec (%d/%d)",
                        label, wait, attempt + 1, MAX_RETRIES)
            time.sleep(wait)
        raise RuntimeError(f"{label}: retry limit reached")

def as_list(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, list):
        return value
    raise RuntimeError(f"Expected array, got {type(value).__name__}")

def activity_id(item: dict[str, Any]) -> str | None:
    v = item.get("activityId", item.get("activity_id", item.get("id")))
    return str(v) if v is not None else None

def fetch_activities(cli: GarminCLI, start: str, end: str) -> list[dict[str, Any]]:
    found: dict[str, dict[str, Any]] = {}
    offset = 0
    while True:
        page = as_list(cli.run(
            f"activities page {offset}", "activities", "--start", str(offset),
            "--limit", str(PAGE_SIZE), "--start-date", start, "--end-date", end))
        for row in page:
            if isinstance(row, dict):
                aid = activity_id(row)
                if aid:
                    found[aid] = row
        LOG.info("Activity summaries collected: %d", len(found))
        if len(page) < PAGE_SIZE:
            break
        offset += len(page)
    return list(found.values())

def date_index(value: Any) -> dict[str, Any]:
    rows: list[tuple[str | None, Any]] = []
    if isinstance(value, list):
        rows = [(None, x) for x in value]
    elif isinstance(value, dict):
        fields = ("calendarDate", "date", "startDate", "summaryDate")
        if (any(value.get(k) for k in fields)
                or (isinstance(value.get("metaData"), dict)
                    and value["metaData"].get("calendarDate"))):
            rows = [(None, value)]
        else:
            for k in ("dailySummaries", "daily_summaries", "summaries",
                      "data", "items", "values"):
                nested = value.get(k)
                if isinstance(nested, list):
                    rows = [(None, x) for x in nested]
                    break
                if isinstance(nested, dict):
                    rows = [(str(a), b) for a, b in nested.items()]
                    break
            if not rows:
                rows = [(str(k), v) for k, v in value.items() if isinstance(v, dict)]
    indexed = {}
    for supplied, row in rows:
        if not isinstance(row, dict):
            continue
        d = supplied[:10] if supplied else None
        if not d:
            for k in ("calendarDate", "date", "startDate", "summaryDate"):
                if row.get(k):
                    d = str(row[k])[:10]
                    break
        if not d and isinstance(row.get("metaData"), dict):
            value = row["metaData"].get("calendarDate")
            if value:
                d = str(value)[:10]
        if d:
            indexed[d] = row
    return {"raw": value, "by_date": indexed}

def optional(cli: GarminCLI, errors: list[dict[str, str]],
             label: str, *args: str) -> tuple[bool, Any]:
    try:
        return True, cli.run(label, *args)
    except Exception as exc:
        message = str(exc)
        # Garmin may return 404 when a date has no recorded value. Treat that
        # as an ordinary gap; genuine transport/auth/API failures remain errors.
        if re.search(r"\b404\b|no data available|no data for (?:this )?(?:date|period)", message, re.I):
            LOG.info("%s: no data available", label)
            return True, None
        LOG.error("%s failed: %s", label, exc)
        errors.append({"source": label, "error": message})
        return False, None

def optional_range(cli: GarminCLI, errors: list[dict[str, str]],
                  unavailable: list[dict[str, str]], label: str, *args: str
                  ) -> tuple[bool, Any]:
    """Fetch a documented date-range source; record Garmin 400 empty-history responses."""
    try:
        return True, cli.run(label, *args)
    except Exception as exc:
        message = str(exc)
        if re.search(r"HTTP\s*400", message, re.I):
            # Garmin returns HTTP 400 with an empty body for these daily-stat
            # endpoints when the requested historical period has no records
            # (for example, step/stress history predating compatible devices).
            # Keep this distinct from measured zero and preserve the reason.
            LOG.warning("%s unavailable for requested period: Garmin returned HTTP 400", label)
            unavailable.append({"source": label, "reason": "Garmin HTTP 400; no records returned"})
            return True, None
        if re.search(r"\b404\b|no data available|no data for (?:this )?(?:date|period)", message, re.I):
            LOG.info("%s: no data available", label)
            return True, None
        LOG.error("%s failed: %s", label, exc)
        errors.append({"source": label, "error": message})
        return False, None

def activity_records(cli: GarminCLI, summaries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    records = []
    for summary in summaries:
        aid = activity_id(summary)
        if not aid: raise RuntimeError("Activity summary missing ID")
        error = None
        for attempt in range(1, 4):
            try:
                record = {"summary": summary, "detail": cli.run(f"activity {aid}", "activity", aid),
                          "workouts": cli.run(f"activity-workouts {aid}", "activity-workouts", aid)}
                record = enrich_device_ids(record)
                device = device_info_for_activity(record)
                if device:
                    record["device"] = device
                records.append(record)
                break
            except Exception as exc:
                error = exc
                LOG.warning("Activity %s failed attempt %d/3: %s", aid, attempt, exc)
                if attempt < 3: time.sleep(5 * attempt)
        else: raise RuntimeError(f"Activity {aid} failed after 3 attempts: {error}")
    return records

def optional_daily(cli: GarminCLI, unavailable: list[dict[str, str]],
                  label: str, *args: str,
                  allow_server_error_gap: bool = False) -> tuple[bool, Any]:
    """Fetch an optional daily source; selected non-critical 5xx failures become explicit gaps."""
    for attempt in range(1, 4):
        try:
            return True, cli.run(label, *args)
        except Exception as exc:
            message = str(exc)
            if allow_server_error_gap and re.search(r"HTTP\s*5\d\d", message, re.I):
                # GarminCLI has already exhausted its own 3-attempt 5xx retry policy.
                # Do not retry that same exhausted request three more times here.
                LOG.warning("%s unavailable after Garmin server retries; continuing without this optional source: %s",
                            label, message)
                unavailable.append({
                    "source": label,
                    "reason": "Garmin HTTP 5xx after retries; optional source omitted",
                })
                return True, None
            if re.search(r"HTTP\s*5\d\d|timed out|timeout|temporar", message, re.I):
                if attempt < 3:
                    wait = 5 * attempt
                    LOG.warning("%s failed attempt %d/3; retrying in %d sec: %s",
                                label, attempt, wait, message)
                    time.sleep(wait)
                    continue
                LOG.error("%s failed after 3 transient attempts; aborting month to avoid false completeness: %s",
                           label, message)
                raise RuntimeError(
                    f"{label} failed after 3 transient attempts; month must not be checkpointed"
                ) from exc
            if re.search(r"\b404\b|no data available|no data for (?:this )?(?:date|period)", message, re.I):
                LOG.info("%s: no data available", label)
                return True, None
            if re.search(r"HTTP\s*400", message, re.I):
                LOG.info("%s: Garmin reports no historical records for this date", label)
                unavailable.append({"source": label, "reason": "Garmin HTTP 400; no records returned"})
                return True, None
            raise



def month_bounds(month: str) -> tuple[str, str]:
    """Return inclusive ISO calendar-month boundaries."""
    first = date.fromisoformat(month + "-01")
    if first.month == 12:
        next_month = date(first.year + 1, 1, 1)
    else:
        next_month = date(first.year, first.month + 1, 1)
    return first.isoformat(), (next_month - timedelta(days=1)).isoformat()


def fetch_month_health(cli: GarminCLI, month: str,
                      today: date | None = None,
                      full_month: bool = False) -> dict[str, Any]:
    """Fetch health data for a month, never requesting dates later than today."""
    month_start, month_end = month_bounds(month)
    run_date = today or datetime.now(TZ).date()
    end_date = min(date.fromisoformat(month_end), run_date)
    if month == run_date.strftime("%Y-%m") and not full_month:
        # Incremental/current export retains its rolling 30-day window.
        start_date = run_date - timedelta(days=29)
        history_scope = "rolling_30_days"
    else:
        # Full-history rebuild uses the same complete calendar-month boundary
        # for every month, including the current one.
        start_date = date.fromisoformat(month_start)
        history_scope = "full_month_all_available_dates"
    start = start_date.isoformat()
    end = end_date.isoformat()
    errors: list[dict[str, str]] = []
    unavailable: list[dict[str, str]] = []
    data: dict[str, Any] = {"range_data": {}, "source_errors": errors,
                            "unavailable_sources": unavailable}
    sources = {
        "stress": "stress",
        "steps": "steps",
        "hydration": "hydration",
        "weight_measurements": "weight-measurements",
        "weight_goals": "effective-weight-goals",
        "sleep_summaries": "sleep-summaries",
        "body_battery": "body-battery",
        "daily_summaries": "daily-summaries",
        "hrv_summaries": "hrv-summaries",
        "wellness_activity_summaries": "wellness-activity-summaries",
    }
    for field, command in sources.items():
        label = f"{command} {month}"
        if field in ("stress", "steps", "hydration"):
            # Garmin rejects date ranges that cross a calendar-month boundary.
            # Query each calendar month separately, then merge the date-indexed rows.
            merged_by_date: dict[str, Any] = {}
            raw_parts: list[Any] = []
            successful_parts = 0
            unavailable_parts = 0
            cursor = start_date
            while cursor <= end_date:
                _, segment_end_text = month_bounds(cursor.strftime("%Y-%m"))
                segment_end = min(date.fromisoformat(segment_end_text), end_date)
                segment_label = f"{command} {cursor.strftime('%Y-%m')}"
                ok, value = optional_range(
                    cli, errors, unavailable, segment_label,
                    command, "--start-date", cursor.isoformat(),
                    "--end-date", segment_end.isoformat())
                if ok and value is not None:
                    indexed = date_index(value)
                    merged_by_date.update(indexed["by_date"])
                    raw_parts.append(value)
                    successful_parts += 1
                elif any(item["source"] == segment_label for item in unavailable):
                    unavailable_parts += 1
                cursor = segment_end + timedelta(days=1)
            result = {"raw": raw_parts, "by_date": merged_by_date}
            if unavailable_parts and successful_parts:
                result["availability"] = "partial"
            elif unavailable_parts:
                result["availability"] = "unavailable"
            elif not merged_by_date:
                result["availability"] = "no_data"
            data["range_data"][field] = enrich_device_ids(result)
        else:
            args = (command, "--start-date", start, "--end-date", end)
            ok, value = optional(cli, errors, label, *args)
            data["range_data"][field] = (
                enrich_device_ids(date_index(value)) if ok and value is not None
                else {"raw": None, "by_date": {}, "availability": "no_data"})
    # Daily endpoints must be queried per date. Fetch every calendar day in the
    # archive month; an empty response is a normal data gap, not an export failure.
    data["by_date"] = {}
    first = start_date
    last = end_date
    for offset in range((last - first).days + 1):
        day = (first + timedelta(days=offset)).isoformat()
        daily_row: dict[str, Any] = {}
        for field, command in (("sleep", "sleep"), ("heart_rate", "heart-rate"),
                               ("hrv", "hrv"), ("spo2", "spo2"),
                               ("fitness_age", "fitness-age"), ("food_logs", "food-logs")):
            ok, value = optional_daily(
                cli, unavailable, f"{command} {day}",
                command, "--date", day,
                allow_server_error_gap=(field == "food_logs"))
            daily_row[field] = enrich_device_ids(value) if ok else None
        data["by_date"][day] = daily_row
    data["metadata"] = {
        "month": month, "source_error_count": len(errors),
        "unavailable_source_count": len(unavailable),
        "export_status": "complete" if not errors else "partial",
        "daily_detail_dates_queried": len(data["by_date"]),
        "start_date": start,
        "end_date": end,
        "window_days": (end_date - start_date).days + 1,
        "history_scope": history_scope,
    }
    return data
