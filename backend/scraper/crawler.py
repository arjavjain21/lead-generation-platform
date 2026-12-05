"""
Async Google Maps scraper using the scraper.tech API.

API endpoint: GET https://api.scraper.tech/searchmaps.php
Auth header:  Scraper-key: <api_key>
Params:       query, lat, lng, zoom, limit, country, lang, offset

For each job:
  - Iterates over filtered centers × [10, 11, 12] zooms
  - 8 concurrent workers (asyncio.Semaphore)
  - In-memory deduplication by place_id (fallback: hash of name+website+address)
  - Haversine radius filtering
  - Progress reported via on_progress callback
  - Returns path to output CSV
"""

from __future__ import annotations

import asyncio
import csv
import hashlib
import json
import logging
import math
import os
import random
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Coroutine

import httpx

logger = logging.getLogger(__name__)


def _is_recycled_conn_error(exc: BaseException) -> bool:
    """True when the error is fallout from recycle_db() closing this thread's
    shared connection mid-task. All 8 async crawl workers share ONE
    thread-local conn, so one sibling's busy-error recycle closes it under
    every in-flight task; without the retry in process_task those tasks were
    checkpointed FAILED ('Cannot operate on a closed database' cascade,
    2026-12-05: ~40 tasks + the whole job lost in 90 seconds)."""
    return isinstance(exc, sqlite3.ProgrammingError) and "closed database" in str(exc)

API_URL = "https://api.scraper.tech/searchmaps.php"
DEFAULT_ZOOMS = [10, 11, 12]
MAX_RETRIES = 3
BACKOFF_BASE = 1.5
REQUEST_TIMEOUT = 30
CONCURRENCY = 8
# Explicit all-class timeout (PR4, 2026-12-04): a bare float on client.get
# covers the request, but every class (connect/read/write/pool) gets its own
# bound here so no phase of an attempt can wait unbounded — one leg of the
# 16h aed4d1a3 stall was a coroutine inside gather that never resolved.
REQUEST_HTTP_TIMEOUT = httpx.Timeout(REQUEST_TIMEOUT, connect=10.0, pool=10.0)


class QuotaPausedError(RuntimeError):
    """Raised when the user's daily API allowance is exhausted mid-crawl.

    Subclasses RuntimeError so the existing runner machinery (which pattern-
    matches "was cancelled" on RuntimeError) handles it in the same family of
    handlers without touching the cancellation path.
    """

OUTPUT_COLS = [
    "dedupe_key", "query", "center_name", "center_state", "center_lat", "center_lng", "zoom",
    "place_id", "business_id", "name", "category_name", "full_address", "city", "city_state",
    "latitude", "longitude", "distance_km", "rating", "review_count",
    "website", "phone", "types", "price_level", "timezone", "working_hours",
    "is_claimed", "verified", "is_permanently_closed", "is_temporarily_closed",
    "place_link", "photo_count", "first_photo_url", "inserted_at", "center_id",
]


# ---------------------------------------------------------------------------
# Pure helpers (no I/O)
# ---------------------------------------------------------------------------

def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dlat = math.radians(lat2 - lat1)
    dlng = math.radians(lng2 - lng1)
    a = math.sin(dlat / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlng / 2) ** 2
    return r * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def choose_radius_km(query: str) -> float:
    q = query.strip().lower()
    city_heavy = {
        "doctor", "dentist", "attorney", "lawyer", "accountant", "cpa",
        "insurance agency", "marketing agency", "advertising agency",
        "software company", "public relations firm", "chiropractor",
    }
    broader_local = {
        "plumber", "electrician", "roofer", "hvac contractor",
        "pest control service", "locksmith", "towing service",
    }
    sparse_rural = {"campground", "rv park", "marina", "ranch"}

    if q in city_heavy:
        return 100.0
    if q in broader_local:
        return 125.0
    if q in sparse_rural:
        return 175.0
    return 100.0


def parse_types(item: dict[str, Any]) -> list[str]:
    types = item.get("types")
    if isinstance(types, list):
        return [str(t).strip().lower() for t in types if str(t).strip()]
    return []


def matches_expected_types(item: dict[str, Any], expected_types: list[str]) -> bool:
    if not expected_types:
        return True
    item_types = set(parse_types(item))
    expected = {t.strip().lower() for t in expected_types if t.strip()}
    return len(item_types.intersection(expected)) > 0


def dedupe_key(item: dict[str, Any]) -> str:
    place_id = (item.get("place_id") or "").strip()
    if place_id:
        return f"place_id::{place_id.lower()}"
    raw = "|".join([
        (item.get("name") or "").strip().lower(),
        (item.get("website") or "").strip().lower(),
        (item.get("full_address") or "").strip().lower(),
    ])
    return "fallback::" + hashlib.md5(raw.encode()).hexdigest()


def flatten_item(
    item: dict[str, Any],
    center: dict[str, Any],
    zoom: int,
    query: str,
    radius_km: float,
) -> dict[str, Any] | None:
    """Flatten + radius-filter one API result. Returns None if outside radius."""
    try:
        lat = float(item.get("latitude") or 0)
        lng = float(item.get("longitude") or 0)
    except (TypeError, ValueError):
        return None

    if lat == 0 and lng == 0:
        return None

    dist = haversine_km(center["lat"], center["lng"], lat, lng)
    if dist > radius_km:
        return None

    city_raw = str(item.get("city") or "")
    parts = city_raw.rsplit(",", 1)
    city_name = parts[0].strip() if parts else city_raw
    city_state = parts[1].strip() if len(parts) == 2 else ""

    types_raw = item.get("types")
    types_str = " | ".join(str(t) for t in types_raw) if isinstance(types_raw, list) else ""

    photos = item.get("photos") or []
    first_photo = photos[0]["src"] if photos and isinstance(photos[0], dict) else ""

    working_hours = item.get("working_hours")

    return {
        "dedupe_key": dedupe_key(item),
        "query": query,
        "center_name": center["name"],
        "center_state": center["state"],
        "center_lat": center["lat"],
        "center_lng": center["lng"],
        "zoom": zoom,
        "place_id": (item.get("place_id") or "").strip(),
        "business_id": (item.get("business_id") or "").strip(),
        "name": (item.get("name") or "").strip(),
        "category_name": (item.get("categoryName") or "").strip(),
        "full_address": (item.get("full_address") or "").strip(),
        "city": city_name,
        "city_state": city_state,
        "latitude": lat,
        "longitude": lng,
        "distance_km": round(dist, 2),
        "rating": str(item.get("rating") or ""),
        "review_count": str(item.get("review_count") or ""),
        "website": (item.get("website") or "").strip(),
        "phone": (item.get("phone_number") or "").strip(),
        "types": types_str,
        "price_level": str(item.get("price_level") or ""),
        "timezone": (item.get("timezone") or "").strip(),
        "working_hours": json.dumps(working_hours, ensure_ascii=False) if working_hours else "",
        "is_claimed": item.get("is_claimed"),
        "verified": item.get("verified"),
        "is_permanently_closed": item.get("is_permanently_closed"),
        "is_temporarily_closed": item.get("is_temporarily_closed"),
        "place_link": (item.get("place_link") or "").strip(),
        "photo_count": len(photos),
        "first_photo_url": first_photo,
        "inserted_at": datetime.now(timezone.utc).isoformat(),
        "center_id": f"{center['name']}_{center['state']}_{zoom}".replace(' ', '_').lower(),
    }


# ---------------------------------------------------------------------------
# Async API caller
# ---------------------------------------------------------------------------

def _should_retry(status_code: int) -> bool:
    """Determine if a request should be retried based on status code."""
    return status_code == 429 or status_code >= 500


def _backoff_delay(attempt: int, retry_after: Optional[float] = None) -> float:
    """Return seconds to wait before the next attempt."""
    if retry_after is not None:
        return min(retry_after, 30.0)
    # Exponential backoff with jitter
    cap = min(30.0, BACKOFF_BASE * (2 ** attempt))
    return BACKOFF_BASE * (2 ** attempt) + random.uniform(0, 1.0)


async def _fetch_one(
    client: httpx.AsyncClient,
    query: str,
    center: dict[str, Any],
    zoom: int,
    semaphore: asyncio.Semaphore,
    cancelled_jobs: Optional[set[str]] = None,
    job_id: Optional[str] = None,
    charge: Optional[Callable[..., Any]] = None,
) -> list[dict[str, Any]]:
    """Call the API once with retry/backoff. Returns raw item list.

    ``charge`` (PR2 quota gate): async callable invoked before EVERY upstream
    attempt (first try + retries — each is a billable request). When it
    returns False the user's daily allowance is exhausted mid-retry and the
    task gives up without dispatching.
    """
    params = {
        "query": query,
        "limit": "1000",
        "country": center.get("country", "us"),
        "lang": "en",
        "lat": str(center["lat"]),
        "lng": str(center["lng"]),
        "offset": "0",
        "zoom": str(zoom),
    }

    last_error: Exception | None = None
    for attempt in range(MAX_RETRIES + 1):
        # Check for cancellation before each retry
        if cancelled_jobs and job_id and job_id in cancelled_jobs:
            logger.info("[job %s] Job cancelled before HTTP request", job_id[:8])
            raise RuntimeError(f"Job {job_id} was cancelled")

        # Pre-dispatch capacity acquisition (PR2): must succeed before the
        # request leaves the box, never only at checkpoint time.
        if charge is not None:
            if not await charge(1):
                raise QuotaPausedError(f"Job {job_id} paused: daily allowance exhausted")

        try:
            async with semaphore:
                resp = await client.get(API_URL, params=params, timeout=REQUEST_HTTP_TIMEOUT)

            # Check for retryable status codes
            if _should_retry(resp.status_code):
                retry_after_raw = resp.headers.get("Retry-After")
                retry_after = float(retry_after_raw) if retry_after_raw else None
                delay = _backoff_delay(attempt, retry_after)

                if attempt < MAX_RETRIES:
                    logger.warning(
                        "Scraper API rate limited (429) or server error (%d) for %s zoom=%d "
                        "(attempt %d/%d), retrying in %.1fs",
                        resp.status_code, center["name"], zoom, attempt + 1, MAX_RETRIES + 1, delay,
                    )
                    await asyncio.sleep(delay)
                    continue

                # Exhausted retries
                resp.raise_for_status()

            # Success or non-retryable error
            resp.raise_for_status()
            data = resp.json()
            items = data.get("data") or []
            if not isinstance(items, list):
                raise ValueError(f"Unexpected payload shape: {type(items)}")
            return items

        except httpx.HTTPStatusError as e:
            # Don't retry client errors (4xx except 429)
            if e.response.status_code < 500 and e.response.status_code != 429:
                raise
            last_error = e
            if attempt < MAX_RETRIES:
                delay = _backoff_delay(attempt)
                logger.warning(
                    "Scraper API HTTP error (attempt %d/%d) for %s zoom=%d: %s — retrying in %.1fs",
                    attempt + 1, MAX_RETRIES + 1, center["name"], zoom, e, delay,
                )
                await asyncio.sleep(delay)

        except Exception as e:
            last_error = e
            if attempt < MAX_RETRIES:
                delay = _backoff_delay(attempt)
                logger.warning(
                    "Scraper API error (attempt %d/%d) for %s zoom=%d: %s — retrying in %.1fs",
                    attempt + 1, MAX_RETRIES + 1, center["name"], zoom, e, delay,
                )
                await asyncio.sleep(delay)

    raise last_error or RuntimeError("Unknown error")


# ---------------------------------------------------------------------------
# Main crawl function
# ---------------------------------------------------------------------------

ProgressCallback = Callable[[dict[str, Any]], Coroutine[Any, Any, None]]


async def run_crawl(
    job_id: str,
    query: str,
    centers: list[dict[str, Any]],
    api_key: str,
    output_path: Path,
    on_progress: ProgressCallback,
    zooms: list[int] | None = None,
    expected_types: list[str] | None = None,
    cancelled_jobs: Optional[set[str]] = None,
    check_cancelled: Optional[callable] = None,
    quota_gate: Optional[Any] = None,
) -> int:
    """
    Run the full crawl for a job. Writes results to output_path (CSV).
    Calls on_progress for each completed task.
    Returns total unique results written.

    Args:
        check_cancelled: Optional async function that returns True if job is cancelled.
                      This is preferred over cancelled_jobs for cross-worker compatibility.
        quota_gate: Optional pre-dispatch capacity gate (non-admin runs, PR2).
                      When the user's daily allowance exhausts, unstarted tasks
                      are skipped silently (no API call, no checkpoint) and
                      run_crawl raises QuotaPausedError after draining.
    """
    if zooms is None:
        zooms = DEFAULT_ZOOMS

    radius_km = choose_radius_km(query)
    semaphore = asyncio.Semaphore(CONCURRENCY)
    seen_keys: dict[str, bool] = {}

    tasks: list[tuple[dict[str, Any], int]] = [
        (center, zoom)
        for center in centers
        for zoom in zooms
    ]

    output_path.parent.mkdir(parents=True, exist_ok=True)

    headers = {"Scraper-key": api_key}

    # Define cancellation checker function
    async def is_cancelled() -> bool:
        """Check if job has been cancelled (supports both set and callback)."""
        if check_cancelled:
            # Use database callback (cross-worker compatible)
            result = check_cancelled(job_id)
            # If callback is async, await it
            if asyncio.iscoroutine(result):
                return await result
            return result
        elif cancelled_jobs:
            return job_id in cancelled_jobs
        return False

    async with httpx.AsyncClient(headers=headers) as client:
        # Check if file already exists (for resume scenarios with include_previous=true)
        file_exists = output_path.exists() and output_path.stat().st_size > 0

        with open(output_path, "a" if file_exists else "w", newline="", encoding="utf-8") as csv_file:
            writer = csv.DictWriter(csv_file, fieldnames=OUTPUT_COLS, extrasaction="ignore")

            # Only write header if this is a new file
            if not file_exists:
                writer.writeheader()

            write_lock = asyncio.Lock()

            # Load existing dedupe keys if appending to existing file
            if file_exists:
                try:
                    with open(output_path, "r", newline="", encoding="utf-8") as existing_file:
                        reader = csv.DictReader(existing_file)
                        for row in reader:
                            key = row.get("dedupe_key") or row.get("place_id") or ""
                            if key:
                                seen_keys[key] = True
                    logger.info("[job %s] Loaded %d existing dedupe keys from resume file", job_id[:8], len(seen_keys))
                except Exception as e:
                    logger.warning("[job %s] Failed to load existing keys: %s", job_id[:8], e)

            async def process_task(center: dict[str, Any], zoom: int, task_seq: int) -> int:
                # Quota already exhausted by a sibling task: skip without an
                # API call, checkpoint, or event — these tasks simply still
                # belong to tomorrow's allowance (PR2 pause-and-continue).
                if quota_gate is not None and quota_gate.exhausted:
                    return 0

                # Check if job was cancelled
                if await is_cancelled():
                    logger.info("[job %s] Job cancelled, stopping at task %d/%d", job_id[:8], task_seq + 1, len(tasks))
                    raise RuntimeError(f"Job {job_id} was cancelled")

                new_results = 0
                task_failed = False
                # Windowed runs count real charged attempts; window-less runs
                # (admin jobs, tests) settle exactly 1 per completed task.
                api_attempts = 0 if quota_gate is not None else 1
                charge = quota_gate.acquire if quota_gate is not None else None

                async def _charge(units: int = 1) -> bool:
                    nonlocal api_attempts
                    ok = await charge(units)
                    if ok:
                        api_attempts += units
                    return ok

                # One retry for DB-transient errors: a sibling's busy-error
                # recycle can close the shared thread-local conn mid-task
                # (see _is_recycled_conn_error). The next get_db() reconnects,
                # so a single retry recovers the task instead of permanently
                # checkpointing it FAILED (2026-12-05 cascade).
                for _db_attempt in (1, 2):
                    try:
                        if charge is not None:
                            items = await _fetch_one(
                                client, query, center, zoom, semaphore, cancelled_jobs, job_id,
                                charge=_charge,
                            )
                        else:
                            items = await _fetch_one(
                                client, query, center, zoom, semaphore, cancelled_jobs, job_id,
                            )

                        # Check for cancellation after HTTP request
                        if await is_cancelled():
                            logger.info("[job %s] Job cancelled after HTTP request, processing partial results", job_id[:8])
                            # Process what we got and then stop
                            if items:
                                rows_to_write: list[dict[str, Any]] = []
                                for item in items:
                                    flat = flatten_item(item, center, zoom, query, radius_km)
                                    if flat is None:
                                        continue
                                    if expected_types and not matches_expected_types(item, expected_types):
                                        continue
                                    key = flat["dedupe_key"]
                                    if key not in seen_keys:
                                        seen_keys[key] = True
                                        rows_to_write.append(flat)

                                if rows_to_write:
                                    async with write_lock:
                                        writer.writerows(rows_to_write)
                                        csv_file.flush()

                                new_results = len(rows_to_write)
                                logger.info(
                                    "[job %s] task %d/%d (CANCELLED): %s zoom=%d → %d results before cancellation",
                                    job_id[:8], task_seq + 1, len(tasks), center["name"], zoom, new_results,
                                )
                            raise RuntimeError(f"Job {job_id} was cancelled")

                        rows_to_write: list[dict[str, Any]] = []

                        for item in items:
                            flat = flatten_item(item, center, zoom, query, radius_km)
                            if flat is None:
                                continue
                            if expected_types and not matches_expected_types(item, expected_types):
                                continue
                            key = flat["dedupe_key"]
                            if key not in seen_keys:
                                seen_keys[key] = True
                                rows_to_write.append(flat)

                        if rows_to_write:
                            async with write_lock:
                                writer.writerows(rows_to_write)
                                csv_file.flush()

                        new_results = len(rows_to_write)
                        logger.info(
                            "[job %s] task %d/%d: %s zoom=%d → %d new results",
                            job_id[:8], task_seq + 1, len(tasks), center["name"], zoom, new_results,
                        )
                        break
                    except QuotaPausedError:
                        # Allowance ran out. If attempts were already charged for
                        # this task they settle as a failed attempt below. If NOT
                        # (a sibling exhausted the gate between our check and the
                        # first charge), the task must NOT checkpoint — it never
                        # dispatched, so it stays pending for the resume.
                        task_failed = True
                        if quota_gate is not None:
                            quota_gate.exhausted = True
                        logger.warning(
                            "[job %s] task %d/%d quota-paused mid-retry: %s zoom=%d (%d attempt(s) already charged)",
                            job_id[:8], task_seq + 1, len(tasks), center["name"], zoom, api_attempts,
                        )
                        if api_attempts == 0:
                            return 0
                        break
                    except Exception as e:
                        from shared.db import is_busy_error, recycle_db
                        if _db_attempt == 1 and (is_busy_error(e) or _is_recycled_conn_error(e)):
                            if is_busy_error(e):
                                recycle_db(f"crawler task busy error: {e}")
                            logger.warning(
                                "[job %s] task %d/%d transient DB error (%s) — retrying once on a fresh connection",
                                job_id[:8], task_seq + 1, len(tasks), e,
                            )
                            continue
                        task_failed = True
                        logger.error(
                            "[job %s] task %d/%d FAILED: %s zoom=%d — %s",
                            job_id[:8], task_seq + 1, len(tasks), center["name"], zoom, e,
                        )
                        break

                try:
                    await on_progress({
                        "task_seq": task_seq,
                        "total_tasks": len(tasks),
                        "center_name": center["name"],
                        "center_state": center["state"],
                        "zoom": zoom,
                        "new_results": new_results,
                        "total_results": len(seen_keys),
                        "task_done": True,
                        "task_failed": task_failed,
                        "api_attempts": api_attempts,
                    })
                except Exception as e:
                    # Progress/heartbeat writes must never kill the crawl.
                    # A transient SQLite "database is locked" here used to
                    # escape gather(), unwinding the client/CSV context
                    # managers under the feet of still-running sibling
                    # tasks (2026-10-30: both scraper jobs stalled 'running'
                    # with dead heartbeats and were later reaped).
                    logger.warning(
                        "[job %s] task %d/%d: on_progress failed (continuing): %s",
                        job_id[:8], task_seq + 1, len(tasks), e,
                    )
                    # 2026-11-05: a BUSY error can also leave this thread's
                    # conn holding shm locks for the process lifetime — every
                    # later write then fails until restart (9h wedge on
                    # 2026-11-04). Recycle the conn so the wedge can't start.
                    from shared.db import is_busy_error, recycle_db
                    if is_busy_error(e):
                        recycle_db(f"crawler on_progress busy error: {e}")

                return new_results

            coros = [
                process_task(center, zoom, i)
                for i, (center, zoom) in enumerate(tasks)
            ]
            # Drain every task before unwinding: a bare gather propagates the
            # first exception immediately, closing the HTTP client and CSV
            # file while sibling tasks are still in flight (they then fail
            # with "client has been closed" / "I/O operation on closed file").
            results = await asyncio.gather(*coros, return_exceptions=True)
            failures = [r for r in results if isinstance(r, BaseException)]
            if failures:
                logger.error(
                    "[job %s] %d/%d tasks raised after completion",
                    job_id[:8], len(failures), len(tasks),
                )
                raise failures[0]

    if quota_gate is not None and quota_gate.exhausted:
        # Every in-flight task drained cleanly above; raise AFTER the output
        # file context closed so partial results + checkpoints are durable.
        # The runner finalizes this as a quota pause (status='stopped',
        # quota_paused=1) that resumes from checkpoints after the reset.
        raise QuotaPausedError(f"Job {job_id} paused: daily allowance exhausted")

    return len(seen_keys)
