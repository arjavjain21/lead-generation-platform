"""
Google Maps Scraper API routes.

This module provides all scraper-related endpoints:
- Region discovery (states, cities)
- Job management (create, list, get, stream, download)
- Partial downloads for running jobs
- Contacts sync to leadsdatabase.cc
"""

from __future__ import annotations

import asyncio
import csv
import io
import json
import logging
import os
import re
import shutil
import sqlite3
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from fastapi import APIRouter, BackgroundTasks, Depends, File, Header, HTTPException, Query, UploadFile
from fastapi.responses import FileResponse, StreamingResponse
from pydantic import BaseModel

from shared import auth, db
from . import centers as centers_module
from . import crawler as crawler_module
from . import job_store
from . import quota_gate as quota_gate_module
from . import sync_contacts
from .quota_gate import QuotaGate

logger = logging.getLogger(__name__)

DATA_DIR = Path(__file__).parent.parent / "data"
OUTPUT_DIR = DATA_DIR / "outputs"
DATA_DIR.mkdir(exist_ok=True)
OUTPUT_DIR.mkdir(exist_ok=True)

router = APIRouter(prefix="/api/scraper", tags=["scraper"])

# Crawl stall watchdog (PR4, 2026-12-04): cancel a crawl whose event loop is
# alive but where no task has completed for this many minutes (incident
# aed4d1a3 sat 16h in that state). 0 disables. Normal tasks complete in
# seconds; the worst legit gap is a full retry ladder (~2 min) or a slow
# checkpoint flush — 30 min is far outside healthy variance.
CRAWL_STALL_TIMEOUT_MIN = float(os.getenv("CRAWL_STALL_TIMEOUT_MIN", "30"))

# Per-job asyncio Events to wake SSE consumers
_job_signals: dict[str, asyncio.Event] = {}
_active_jobs: set[str] = set()
_cancelled_jobs: set[str] = set()


def _regions_for_cache(regions: "dict | str | None") -> dict:
    """Return a copy of ``regions`` with the ``expected_types`` key removed.

    ``expected_types`` is persisted inside the job's regions blob (see
    ``start_job``) so that restart/resume can recover the original type filter.
    It must NOT, however, participate in ``generate_region_signature`` — it has
    its own dedicated signature via ``generate_expected_types_signature``. If it
    were left in, the region signature (and therefore cache_id) of every job
    would change, invalidating existing cache entries and breaking the
    fresh-job happy path. Stripping it here keeps the region signature
    byte-identical to a fresh job's signature.

    Accepts the regions as a dict (fresh jobs), a JSON string (the form
    ``store.get_job()`` returns from the DB), or None. A str/None/undecodable
    input returns {} so the done-path's cache write can never raise — the
    2026-07-17 regression (0892d08) passed get_job()'s JSON string straight
    through and crashed on ``.items()`` for every job for 5 weeks.
    """
    if regions is None:
        return {}
    if isinstance(regions, str):
        try:
            regions = json.loads(regions)
        except (ValueError, TypeError):
            return {}
        if not isinstance(regions, dict):
            return {}
    return {k: v for k, v in regions.items() if k != "expected_types"}


# ---------------------------------------------------------------------------
# Models
# ---------------------------------------------------------------------------

class StartJobRequest(BaseModel):
    query: str
    mode: str = "all"          # "all" | "states" | "cities" | "zips"
    country: str = "us"        # ISO 2-letter: us, gb, ie, au, ca
    states: list[str] = []
    cities: list[str] = []
    zips: list[str] = []       # US zip codes, UK postcodes, or Canada postal codes (for mode="zips")
    center_ids: list[str] = []  # For non-US: selected center names
    expected_types: list[str] = []
    # Campaign bucket (2026-09-23): optional label grouping a batch of related
    # keyword jobs (e.g. "Indonesia — Hospitality & Wellness"). Grouped jobs
    # render as one collapsible bucket in the jobs list and support a single
    # merged-CSV download across the whole group.
    group: Optional[str] = None


def _sanitize_group_name(raw: Optional[str]) -> Optional[str]:
    """Normalize a campaign group label for storage + filenames.

    Allowed: letters, digits, spaces, underscore, hyphen, ampersand (up to 80
    chars after strip). Returns None when absent/invalid-length so the column
    simply stays NULL.
    """
    if raw is None:
        return None
    cleaned = raw.strip()
    if not cleaned or len(cleaned) > 80:
        return None
    if not all(ch.isalnum() or ch in " _-&" for ch in cleaned):
        return None
    return cleaned


class ResumeJobRequest(BaseModel):
    include_previous: bool = True


# ---------------------------------------------------------------------------
# Region discovery routes
# ---------------------------------------------------------------------------

@router.get("/regions/countries")
async def list_countries():
    """Return all countries with center data."""
    return {"countries": centers_module.get_countries()}


@router.get("/regions/centers")
async def list_centers(country: str = Query(default="us", description="ISO 2-letter country code")):
    """Return all centers for a country (for center selection)."""
    centers = centers_module.get_centers_for_country(country)
    return {
        "centers": [
            {"name": c["name"], "state": c["state"], "lat": c["lat"], "lng": c["lng"]}
            for c in centers
        ]
    }


@router.get("/regions/states")
async def list_states():
    """Return all canonical state names present in the centers CSV."""
    return {"states": centers_module.CANONICAL_STATES}


@router.get("/regions/cities")
async def search_cities(q: str = Query(default="", max_length=100), country: str = Query(default="us", description="ISO 2-letter country code")):
    """Fuzzy-search anchor cities for autocomplete. Returns up to 20 results."""
    results = centers_module.search_cities(q, country)
    return {
        "cities": [
            {"name": c["name"], "state": c.get("state", ""), "lat": c["lat"], "lng": c["lng"]}
            for c in results
        ]
    }


@router.post("/regions/parse-zip-csv")
async def parse_zip_csv(
    file: UploadFile = File(...),
):
    """
    Parse a CSV file containing zip codes and return the list of zip codes found.
    Looks for any column containing 5-digit zip codes.
    """
    if not file.filename.endswith('.csv'):
        raise HTTPException(status_code=400, detail="Only CSV files are supported.")

    content = await file.read()
    try:
        text = content.decode('utf-8')
    except UnicodeDecodeError:
        raise HTTPException(status_code=400, detail="File must be UTF-8 encoded.")

    reader = csv.DictReader(io.StringIO(text))
    zips = []

    for row in reader:
        # Check each column for 5-digit zip codes
        for col_name, col_value in row.items():
            if col_value and isinstance(col_value, str):
                value = col_value.strip()
                # Check for 5-digit zip code pattern
                if len(value) == 5 and value.isdigit():
                    if value not in zips:
                        zips.append(value)
                # Check for zip code in format "ZIP - City" or "City, ST ZIP"
                elif len(value) >= 5:
                    # Find all 5-digit patterns
                    found = re.findall(r'\b(\d{5})\b', value)
                    for z in found:
                        if z not in zips:
                            zips.append(z)

    if not zips:
        raise HTTPException(status_code=400, detail="No valid 5-digit zip codes found in the file.")

    # Validate against our zip database
    valid, invalid = centers_module.validate_zip_codes(zips)

    return {
        "zips_found": zips,
        "count_found": len(zips),
        "valid_zips": valid,
        "invalid_zips": invalid,
        "count_valid": len(valid),
        "count_invalid": len(invalid),
    }


@router.post("/regions/parse-uk-postcode-csv")
async def parse_uk_postcode_csv(
    file: UploadFile = File(...),
):
    """
    Parse a CSV file containing UK postcodes and return the list of postcodes found.
    Looks for any column containing UK postcodes (format: AA9A 9AA or similar).
    """
    if not file.filename.endswith('.csv'):
        raise HTTPException(status_code=400, detail="Only CSV files are supported.")

    content = await file.read()
    try:
        text = content.decode('utf-8')
    except UnicodeDecodeError:
        raise HTTPException(status_code=400, detail="File must be UTF-8 encoded.")

    reader = csv.DictReader(io.StringIO(text))
    postcodes = []

    for row in reader:
        # Check each column for UK postcodes
        for col_name, col_value in row.items():
            if col_value and isinstance(col_value, str):
                value = col_value.strip()
                # UK postcode pattern: A(A)N(N)(A) NAA
                # Match with or without space
                matches = re.findall(r'\b[A-Z]{1,2}[0-9][A-Z0-9]? ?[0-9][A-Z]{2}\b', value.upper())
                for pc in matches:
                    # Normalize: ensure space
                    if " " not in pc and len(pc) >= 5:
                        pc = pc[:-3] + " " + pc[-3:]
                    if pc not in postcodes:
                        postcodes.append(pc)

    if not postcodes:
        raise HTTPException(status_code=400, detail="No valid UK postcodes found in the file.")

    # Validate against our postcode database
    valid, invalid = centers_module.validate_uk_postcodes(postcodes)

    return {
        "postcodes_found": postcodes,
        "count_found": len(postcodes),
        "valid_postcodes": valid,
        "invalid_postcodes": invalid,
        "count_valid": len(valid),
        "count_invalid": len(invalid),
    }


@router.post("/regions/parse-ca-postal-csv")
async def parse_ca_postal_csv(
    file: UploadFile = File(...),
):
    """
    Parse a CSV file containing Canada postal codes and return the list of postal codes found.
    Looks for any column containing Canada postal codes (format: ANA NAN).
    """
    if not file.filename.endswith('.csv'):
        raise HTTPException(status_code=400, detail="Only CSV files are supported.")

    content = await file.read()
    try:
        text = content.decode('utf-8')
    except UnicodeDecodeError:
        raise HTTPException(status_code=400, detail="File must be UTF-8 encoded.")

    reader = csv.DictReader(io.StringIO(text))
    postal_codes = []

    for row in reader:
        # Check each column for Canada postal codes
        for col_name, col_value in row.items():
            if col_value and isinstance(col_value, str):
                value = col_value.strip()
                # Canada postal code pattern: ANA NAN
                matches = re.findall(r'\b[A-Z][0-9][A-Z] ?[0-9][A-Z][0-9]\b', value.upper())
                for pc in matches:
                    # Normalize: ensure space
                    if " " not in pc:
                        pc = pc[:3] + " " + pc[3:]
                    if pc not in postal_codes:
                        postal_codes.append(pc)

    if not postal_codes:
        raise HTTPException(status_code=400, detail="No valid Canada postal codes found in the file.")

    # Validate against our postal code database
    valid, invalid = centers_module.validate_ca_postal_codes(postal_codes)

    return {
        "postal_codes_found": postal_codes,
        "count_found": len(postal_codes),
        "valid_postal_codes": valid,
        "invalid_postal_codes": invalid,
        "count_valid": len(valid),
        "count_invalid": len(invalid),
    }


@router.get("/regions/cities")
async def list_all_cities(country: str = Query(default="us", description="ISO 2-letter country code")):
    """
    Get all cities available for zip/postal code mapping.

    For US, returns all cities from the zip code database (29,546 cities).
    For other countries, returns the list of centers.
    """
    if country.lower() == "us":
        cities = centers_module.get_all_us_cities()
        # Sort by zip count (most zips first) then alphabetically
        cities.sort(key=lambda x: (-x["zip_count"], x["name"]))
        return {
            "cities": cities,
            "total": len(cities),
            "country": "us"
        }
    else:
        # For other countries, return centers
        centers = centers_module.get_centers_for_country(country)
        city_list = []
        seen_cities = set()
        for center in centers:
            city_state = f"{center.get('name', '')}, {center.get('state', '')}"
            if city_state not in seen_cities and center.get('name'):
                seen_cities.add(city_state)
                city_list.append({
                    "name": center["name"],
                    "state": center.get("state", ""),
                    "lat": center["lat"],
                    "lng": center["lng"]
                })
        city_list.sort(key=lambda x: x["name"])
        return {
            "cities": city_list,
            "total": len(city_list),
            "country": country
        }


class CitiesToZipsRequest(BaseModel):
    cities: list[str]
    country: str = "us"


@router.post("/regions/cities-to-zips")
async def cities_to_zips(req: CitiesToZipsRequest):
    """
    Convert a list of cities to their corresponding zip/postal codes.

    For US, maps cities to all zip codes in those cities.
    For UK/Canada, maps cities to available postcode/FSA areas.

    Returns mapping of cities to their codes and any errors.
    """
    if not req.cities:
        raise HTTPException(status_code=400, detail="No cities provided.")

    if req.country.lower() == "us":
        city_zips_map, errors = centers_module.get_zips_for_cities(req.cities)

        # Flatten all zips
        all_zips = []
        for zips in city_zips_map.values():
            all_zips.extend(zips)

        return {
            "city_zips_map": city_zips_map,
            "all_zips": all_zips,
            "total_zips": len(all_zips),
            "errors": errors
        }
    else:
        # For UK/Canada, try to match city names to postcode areas
        # This is a simple implementation - could be enhanced
        errors = []
        city_codes_map = {}

        if req.country.lower() == "gb":
            pc_db = centers_module._load_uk_postcode_database()
            for city_input in req.cities:
                city_input = city_input.strip().lower()
                matched_codes = []

                for postcode, data in pc_db.items():
                    if city_input in postcode.lower() or city_input in data.get('city', '').lower():
                        matched_codes.append(postcode)

                if matched_codes:
                    # Use the original city name as key
                    city_name = req.cities[req.cities.index(city_input)]
                    city_codes_map[city_name] = matched_codes
                else:
                    errors.append(f"City '{city_input}' not found in UK postcode database")

        elif req.country.lower() == "ca":
            pc_db = centers_module._load_ca_postal_code_database()
            for city_input in req.cities:
                city_input = city_input.strip().lower()
                matched_codes = []

                for postal_code, data in pc_db.items():
                    if city_input in postal_code or city_input in data.get('city', '').lower():
                        matched_codes.append(postal_code)

                if matched_codes:
                    city_name = req.cities[req.cities.index(city_input)]
                    city_codes_map[city_name] = matched_codes
                else:
                    errors.append(f"City '{city_input}' not found in Canada postal code database")

        all_codes = []
        for codes in city_codes_map.values():
            all_codes.extend(codes)

        return {
            "city_codes_map": city_codes_map,
            "all_codes": all_codes,
            "total_codes": len(all_codes),
            "errors": errors,
            "country": req.country
        }


@router.get("/regions/download-template")
async def download_template(template_type: str = Query(default="us_cities")):
    """
    Download a template CSV file for the specified type.

    Available templates:
    - us_cities: US cities template
    - us_zips: US zip codes template
    - uk_postcodes: UK postcode areas template
    - ca_postal_codes: Canada postal areas template
    """
    templates = {
        "us_cities": ("us_cities_template.csv", "text/csv", "US_Cities_Template.csv"),
        "us_zips": ("us_zips_template.csv", "text/csv", "US_Zip_Codes_Template.csv"),
        "uk_postcodes": ("uk_postcodes_template.csv", "text/csv", "UK_Postcode_Areas_Template.csv"),
        "ca_postal_codes": ("ca_postal_codes_template.csv", "text/csv", "Canada_Postal_Areas_Template.csv"),
    }

    if template_type not in templates:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid template type. Available: {list(templates.keys())}"
        )

    template_file, content_type, download_name = templates[template_type]
    template_path = DATA_DIR / "templates" / template_file

    if not template_path.exists():
        raise HTTPException(status_code=404, detail=f"Template file not found: {template_file}")

    return FileResponse(
        path=str(template_path),
        filename=download_name,
        media_type=content_type
    )


@router.post("/regions/estimate")
async def estimate_tasks(req: StartJobRequest, current_user: dict = Depends(auth.get_current_user)):
    """
    Returns the estimated number of API calls for the given region selection.
    Also validates state/city inputs and returns any errors.
    Includes quota status for non-admin users.
    """
    if not req.query.strip():
        raise HTTPException(status_code=400, detail="Query cannot be empty.")

    filtered_centers, errors = centers_module.get_centers_for_job(
        mode=req.mode,
        country=req.country,
        states=req.states,
        cities=req.cities,
        zips=req.zips,
        center_ids=req.center_ids,
    )

    # For zip codes: each zip = 1 task (zoom 12 only)
    if req.mode == "zips":
        task_count = len(filtered_centers)
    else:
        task_count = centers_module.estimate_task_count(filtered_centers)
    is_admin = current_user.get("is_admin", False)
    quota_status = db.get_user_quota_overview(current_user["user_id"], is_admin)

    # PR2: no size-based rejection — the message (if any) is informational.
    can_proceed = True
    quota_message = ""

    available = quota_status.get("remaining") or 0
    fits = bool(quota_status.get("is_admin") or task_count <= available)
    return {
        "center_count": len(filtered_centers),
        "task_count": task_count,
        "errors": errors,
        "quota": quota_status,
        "can_proceed": True,  # PR2: never rejected on size — pauses + continues
        "quota_message": "",
        "needed": task_count,
        "fits_today": fits,
        "multi_day_supported": True,
        "estimated_quota_days": 1 if fits else max(1, -(-task_count // max(available, 1))),
    }


@router.post("/cache/check")
async def check_scraper_cache(
    req: StartJobRequest,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    Check if cached results exist for the given search parameters.
    Returns cache metadata if available, null otherwise.
    """
    # Import cache module
    from . import cache as cache_module

    # Reconstruct regions dict for cache check
    regions_payload = {
        "mode": req.mode,
        "country": req.country,
        "states": req.states,
        "cities": req.cities,
        "zips": req.zips,
        "center_ids": req.center_ids,
    }

    # Check cache (using default zooms)
    cached = cache_module.check_cache(
        query=req.query,
        regions=regions_payload,
        zooms=[10, 11, 12],  # Default zooms
        expected_types=req.expected_types
    )

    if not cached:
        return {"cached": False}

    # Calculate days old and remaining
    created = datetime.fromisoformat(cached["created_at"].replace('+00:00', '')).replace(tzinfo=timezone.utc)
    expires = datetime.fromisoformat(cached["expires_at"].replace('+00:00', '')).replace(tzinfo=timezone.utc)
    now = datetime.now(timezone.utc)

    days_old = (now - created).days
    days_remaining = (expires - now).days

    return {
        "cached": True,
        "cache_id": cached["cache_id"],
        "query": cached["query"],
        "total_results": cached["total_results"],
        "is_partial": bool(cached["is_partial"]),
        "percentage_complete": cached.get("percentage_complete", 100.0),
        "created_at": cached["created_at"],
        "days_old": days_old,
        "days_remaining": days_remaining,
        "expires_at": cached["expires_at"],
        "access_count": cached.get("access_count", 1)
    }


@router.get("/cache/download/{cache_id}")
async def download_cached_result(
    cache_id: str,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """Download a cached result file."""
    from . import cache as cache_module

    file_path = cache_module.get_cache_file_path(cache_id)
    if not file_path or not file_path.exists():
        raise HTTPException(status_code=404, detail="Cached file not found")

    # Get cache metadata for filename
    conn = db.get_db()
    cache_entry = conn.execute("""
        SELECT query, total_results, is_partial, percentage_complete
        FROM scraped_cache WHERE cache_id = ?
    """, (cache_id,)).fetchone()

    if not cache_entry:
        raise HTTPException(status_code=404, detail="Cache entry not found")

    # Build filename with result count and cache status
    query = cache_entry["query"][:30].replace(" ", "_").replace("/", "_")
    count = cache_entry["total_results"]
    status = "PARTIAL" if cache_entry["is_partial"] else "CACHED"

    filename = f"{query}_cached_{count}_results_{status}.csv"

    return FileResponse(path=str(file_path), media_type="text/csv", filename=filename)


@router.post("/cache/subset-count")
async def get_subset_count(
    req: StartJobRequest,
    current_user: dict = Depends(auth.get_current_user),
):
    """
    Get count of cached results for a subset query.
    Filters by geographic centers without downloading.
    """
    from . import cache as cache_module

    # Check for exact cache match first
    regions_payload = {
        "mode": req.mode,
        "country": req.country,
        "states": req.states,
        "cities": req.cities,
        "zips": req.zips,
        "center_ids": req.center_ids,
    }

    cached = cache_module.check_cache(req.query, regions_payload, [10, 11, 12], req.expected_types)

    if not cached:
        return {"cached": False, "count": 0}

    # Get centers for the query
    filtered_centers, _ = centers_module.get_centers_for_job(
        mode=req.mode,
        country=req.country,
        states=req.states,
        cities=req.cities,
        zips=req.zips,
        center_ids=req.center_ids,
    )

    # Build center_id set for filtering
    center_ids = set()
    for center in filtered_centers:
        for zoom in [10, 11, 12]:
            center_id = f"{center['name']}_{center['state']}_{zoom}".replace(' ', '_').lower()
            center_ids.add(center_id)

    # Query subset count
    conn = db.get_db()
    center_ids_list = list(center_ids)

    if center_ids_list:
        placeholders = ','.join(['?' for _ in center_ids_list])
        subset_count = conn.execute(f"""
            SELECT COALESCE(SUM(result_count), 0) as total
            FROM cache_center_counts
            WHERE cache_id = ? AND center_id IN ({placeholders})
        """, [cached["cache_id"]] + center_ids_list).fetchone()
    else:
        subset_count = {"total": 0}

    return {
        "cached": True,
        "cache_id": cached["cache_id"],
        "total_results": cached["total_results"],
        "subset_count": subset_count["total"],
        "is_subset": subset_count["total"] < cached["total_results"]
    }


# ---------------------------------------------------------------------------
# Job routes
# ---------------------------------------------------------------------------

def _owns_job(job: dict[str, Any], current_user: dict[str, Any]) -> bool:
    # Team-shared model (2026-11-26): every member sees and can act on every
    # team job. Signature kept so existing call sites stay untouched.
    return True


def _job_output_exists(job: dict) -> bool:
    """Whether the job's result CSV is still on disk (done jobs' output_path,
    or the {job_id}.csv fallback for abandoned/partial). Drives the UI
    file-available indicator."""
    p = job.get("output_path")
    if p and Path(p).exists():
        return True
    jid = job.get("job_id")
    return bool(jid) and (OUTPUT_DIR / f"{jid}.csv").exists()


@router.get("/jobs")
async def list_scraper_jobs(current_user: dict = Depends(auth.get_current_user)):
    """List scraper jobs (all team jobs — team-shared model, 2026-11-26).

    Returns a SLIM projection: the jobs table has 60+ columns and full rows
    made this endpoint ~1 MB per poll for the UI (2026-09-20 slowness RCA —
    the frontend renders a card list and only touches the fields below).
    The single-job GET /jobs/{job_id} still returns the full row.
    """
    store = job_store.get_store()
    # Team-shared model (2026-11-26): all members see all team jobs.
    jobs = store.list_jobs(job_type="scraper", limit=200)
    # Owner attribution: one batched user_id → email lookup for the card
    # badges (user_id is already in the SELECT * row — no extra query cost).
    try:
        emails = auth.emails_for_user_ids([j.get("user_id") for j in jobs])
    except Exception as oe:
        logger.warning("scraper owner email augmentation failed: %s", oe)
        emails = {}
    slim_jobs = [
        {k: j.get(k) for k in _SCRAPER_LIST_FIELDS}
        | {
            "user_email": emails.get(j.get("user_id")),
            "regions": _compact_regions_for_list(j.get("regions")),
            "location_display": _location_display_for_list(j.get("regions")),
            "output_exists": _job_output_exists(j),
        }
        for j in jobs
    ]
    return {"jobs": slim_jobs}


def _compact_regions_for_list(regions_raw):
    """Compact a regions blob for list rows: scalars kept, long arrays capped
    at 2 entries with accurate `*_count` fields. Returns a JSON string (the
    shape the UI's getLocationDisplay expects) or the input on any error.
    Some jobs carry thousands of zip/city entries — one 295 KB blob alone
    made the list payload 3.5 MB (2026-09-20)."""
    try:
        r = json.loads(regions_raw) if isinstance(regions_raw, str) else (regions_raw or {})
    except (ValueError, TypeError):
        return regions_raw
    if not isinstance(r, dict):
        return regions_raw
    compact = {k: v for k, v in r.items() if not isinstance(v, list)}
    for key in ("states", "cities", "zips", "center_ids"):
        v = r.get(key)
        if isinstance(v, list) and v:
            compact[key] = v[:2]
            compact[key + "_count"] = len(v)
    return json.dumps(compact)


def _location_display_for_list(regions_raw) -> str:
    """Server-side twin of the UI's getLocationDisplay, computed from the
    FULL blob so counts stay accurate for multi-thousand-entry jobs."""
    try:
        r = json.loads(regions_raw) if isinstance(regions_raw, str) else (regions_raw or {})
    except (ValueError, TypeError):
        return ""
    if not isinstance(r, dict):
        return ""
    country = (r.get("country") or "").upper()
    if r.get("mode") == "all":
        return "All " + ("United States" if country == "US" else country)
    if r.get("mode") == "places":
        # Instant US Database jobs: same states/zips display logic, US-only.
        states = r.get("states") or []
        zips_ = r.get("zips") or []
        filters = r.get("filters") or {}
        geo = filters.get("states") or states
        geo_zips = filters.get("zips") or zips_
        if geo:
            shown = ", ".join(geo[:2])
            return f"{shown} +{len(geo) - 2} more (US)" if len(geo) > 2 else f"{shown} (US)"
        if geo_zips:
            return f"{len(geo_zips)} ZIPs (US)"
        return "United States"
    states = r.get("states") or []
    cities = r.get("cities") or []
    zips_ = r.get("zips") or []
    if r.get("mode") == "states" and states:
        shown = ", ".join(states[:2])
        return f"{shown} +{len(states) - 2} more ({country})" if len(states) > 2 else f"{shown} ({country})"
    if r.get("mode") == "cities" and cities:
        shown = ", ".join(cities[:2])
        return f"{shown} +{len(cities) - 2} more ({country})" if len(cities) > 2 else f"{shown} ({country})"
    if r.get("mode") == "zips" and zips_:
        return f"{len(zips_)} zip/postal code{'s' if len(zips_) > 1 else ''} ({country})"
    return country


# Exactly the fields the scraper jobs UI renders (renderScraperJobs +
# filters). Keep in sync with frontend/index.html when adding card fields.
_SCRAPER_LIST_FIELDS = (
    "job_id",
    "parent_job_id",
    "status",
    "query",
    "display_name",
    "regions",
    "created_at",
    "done_tasks",
    "total_tasks",
    "result_count",
    "error",
    "checkpoint_count",
    "is_resumable",
    "group_name",
    "source_type",
    "quota_paused",
    "user_id",
)


@router.get("/estimate")
async def estimate_scraper_job(
    mode: str = Query(default="all"),
    country: str = Query(default="us"),
    states: Optional[str] = Query(default=None),
    cities: Optional[str] = Query(default=None),
    zips: Optional[str] = Query(default=None),
    current_user: dict = Depends(auth.get_current_user),
):
    """Lightweight task estimate for the search form — centers math only.

    Deliberately does NOT run the cache/signature work that makes
    POST /cache/check take 20s+ on US-wide scopes: this stays a cheap CSV
    read so the UI can show scope ("≈ 88,638 tasks") live while the user is
    still choosing a region. Comma-separated values for states/cities/zips.
    """
    def _split_csv_param(raw: Optional[str]) -> list[str]:
        return [v.strip() for v in raw.split(",") if v.strip()] if raw else []

    filtered_centers, errors = centers_module.get_centers_for_job(
        mode=mode,
        country=country,
        states=_split_csv_param(states),
        cities=_split_csv_param(cities),
        zips=_split_csv_param(zips),
        center_ids=[],
    )
    if not filtered_centers:
        detail = "; ".join(errors) if errors else "No geographic centers found for the selected region."
        raise HTTPException(status_code=422, detail=detail)

    total_tasks = centers_module.estimate_task_count(filtered_centers)
    # Quota context (2026-12-04): the scope hint needs needed-vs-available so
    # users see quota reality BEFORE clicking Start, not in a post-failure
    # alert. Admins get is_admin (exempt). multi_day_supported is false until
    # PR2/PR3 land (pause-and-continue); the UI copy keys off it.
    quota = db.get_user_quota_overview(current_user["user_id"], is_admin=bool(current_user.get("is_admin")))
    available = quota.get("remaining") or 0
    fits = bool(quota.get("is_admin") or total_tasks <= available)
    return {
        "center_count": len(filtered_centers),
        "total_tasks": total_tasks,
        "warnings": errors or [],
        "quota": quota,
        "needed": total_tasks,
        "fits_today": fits,
        "multi_day_supported": True,
        "estimated_quota_days": 1 if fits else max(1, -(-total_tasks // max(available, 1))),
    }


@router.post("/jobs")
async def start_job(
    req: StartJobRequest,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(auth.get_current_user),
):
    if not req.query.strip():
        raise HTTPException(status_code=400, detail="Query cannot be empty.")

    api_key = os.getenv("SCRAPER_TECH_KEY", "")
    if not api_key:
        raise HTTPException(status_code=400, detail={
            "error": "provider_not_configured",
            "message": "SCRAPER_TECH_KEY is not configured on the server.",
            "action": "Ask the administrator to add SCRAPER_TECH_KEY to the backend environment.",
        })

    filtered_centers, errors = centers_module.get_centers_for_job(
        mode=req.mode,
        country=req.country,
        states=req.states,
        cities=req.cities,
        zips=req.zips,
        center_ids=req.center_ids,
    )

    # DEBUG: Log center count and task calculation
    logger.info("Job creation debug: mode=%s, country=%s, centers=%d", req.mode, req.country, len(filtered_centers))

    if errors and not filtered_centers:
        raise HTTPException(status_code=400, detail="; ".join(errors))

    if not filtered_centers:
        raise HTTPException(status_code=400, detail="No geographic centers found for the selected region.")

    total_tasks = centers_module.estimate_task_count(filtered_centers)
    logger.info("Job creation debug: total_tasks=%d (expected 88638 for US comprehensive)", total_tasks)

    # Quota admission (PR2 semantics): the daily quota is an API-consumption
    # limit, NOT a maximum extraction size. Jobs larger than a day's allowance
    # are admitted — they pause at the limit and continue after each reset
    # (checkpoint-resume, no duplicate calls). We never reject on size; we only
    # annotate when the job will span multiple quota days.
    is_admin = current_user.get("is_admin", False)
    quota_note: dict[str, Any] = {}
    if not is_admin:
        available = db.get_user_available_quota(current_user["user_id"], is_admin=False)
        quota_note = {"available_today": available}
        if total_tasks > available:
            quota_note["multi_day"] = True
            quota_note["estimated_quota_days"] = max(
                1, -(-total_tasks // max(available, 1))
            )
            quota_note["quota_resets_at"] = db.quota_resets_at().isoformat()

    job_id = str(uuid.uuid4())

    regions_payload = {
        "mode": req.mode,
        "country": req.country,
        "states": req.states,
        "cities": req.cities,
        "zips": req.zips,
        "center_ids": req.center_ids,
        # Persist expected_types inside the regions blob so restart/resume can
        # recover the original type filter. It is stripped back out before any
        # cache signature is computed (see _regions_for_cache), so it does NOT
        # alter generate_region_signature for a fresh job.
        "expected_types": req.expected_types or [],
    }

    store = job_store.get_store()
    store.create_scraper_job(
        job_id=job_id,
        user_id=current_user["user_id"],
        query=req.query.strip(),
        regions=regions_payload,
        total_tasks=total_tasks,
        group_name=_sanitize_group_name(req.group),
    )

    # Queue the job — the dispatcher (scraper/dispatch.py) claims it into
    # 'running' when a platform-wide concurrency slot frees up. Response
    # returns immediately with status 'queued'. No runner, event, or memory
    # is held while waiting (2026-08-24 freeze fix).
    message = "Job queued. It will start automatically when a slot frees up."
    if quota_note.get("multi_day"):
        message = (
            "Job queued. It needs more API requests than remain today "
            f"(~{quota_note['estimated_quota_days']} quota days) — it will run "
            "until the daily limit, pause, and continue automatically after "
            "each reset."
        )
    return {
        "job_id": job_id,
        "total_tasks": total_tasks,
        "center_count": len(filtered_centers),
        "warnings": errors,
        "status": "queued",
        "message": message,
        **quota_note,
    }


@router.get("/jobs/{job_id}")
async def get_scraper_job(job_id: str, current_user: dict = Depends(auth.get_current_user)):
    """Get a scraper job by ID."""
    store = job_store.get_store()
    job_data = store.get_job(job_id)
    if not job_data:
        raise HTTPException(status_code=404, detail="Job not found.")
    if job_data.get("job_type") != "scraper":
        raise HTTPException(status_code=404, detail="Scraper job not found.")
    if not _owns_job(job_data, current_user):
        raise HTTPException(status_code=403, detail="Access denied.")
    return job_data


@router.get("/jobs/{job_id}/stream")
async def stream_scraper_job(
    job_id: str,
    token: Optional[str] = Query(default=None),
    current_user: Optional[dict] = Depends(auth.get_current_user_optional),
):
    """
    SSE stream of scraper job progress events.
    Supports reconnection: replays all stored events then streams live.
    """
    if current_user is None:
        if token:
            current_user = auth.decode_token(token)
        else:
            raise HTTPException(status_code=401, detail="Authentication required.")

    store = job_store.get_store()
    job_data = store.get_job(job_id)
    if not job_data:
        raise HTTPException(status_code=404, detail="Job not found.")
    if job_data.get("job_type") != "scraper":
        raise HTTPException(status_code=404, detail="Scraper job not found.")
    if not _owns_job(job_data, current_user):
        raise HTTPException(status_code=403, detail="Access denied.")

    async def event_generator():
        sent = 0
        # Immediate snapshot so the client isn't blind before the first
        # crawler event — especially for 'queued' jobs, which emit nothing
        # until the dispatcher claims them (can be minutes behind a backlog).
        initial = store.get_job(job_id)
        if initial:
            snapshot = {
                "snapshot": True,
                "status": initial.get("status"),
                "done_tasks": initial.get("done_tasks", 0),
                "total_tasks": initial.get("total_tasks", 0),
                "result_count": initial.get("result_count", 0),
            }
            if snapshot["status"] == "queued":
                try:
                    row = db.get_db().execute(
                        """SELECT COUNT(*) AS n FROM jobs
                           WHERE job_type='scraper' AND status='queued'
                           AND created_at < ?""",
                        (initial.get("created_at"),),
                    ).fetchone()
                    snapshot["queue_position"] = (int(row["n"]) if row else 0) + 1
                except Exception:
                    pass
            yield f"data: {json.dumps(snapshot)}\n\n"

        while True:
            new_events = store.get_events_from(job_id, sent)
            for event in new_events:
                sent += 1
                yield f"data: {json.dumps(event)}\n\n"

            current = store.get_job(job_id)
            # Terminal check must cover every end-state, not just done/failed:
            # cancelled/abandoned/stopped jobs otherwise keep the SSE stream
            # open forever with no further events ever arriving.
            if current and current["status"] in (
                "done", "failed", "cancelled", "abandoned", "stopped",
            ):
                final = {
                    "done": True,
                    "status": current["status"],
                    "error": current.get("error"),
                    "total_tasks": current.get("total_tasks", 0),
                    "done_tasks": current.get("done_tasks", 0),
                    "result_count": current.get("result_count", 0),
                }
                yield f"data: {json.dumps(final)}\n\n"
                break

            sig = _job_signals.get(job_id)
            if sig:
                try:
                    await asyncio.wait_for(
                        asyncio.shield(asyncio.ensure_future(_wait_event(sig))),
                        timeout=2.0,
                    )
                except asyncio.TimeoutError:
                    pass
            else:
                await asyncio.sleep(2.0)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


async def _user_or_token_fallback(
    x_api_key: Optional[str] = Header(None, alias="X-API-Key"),
    authorization: Optional[str] = Header(None),
    token: Optional[str] = Query(default=None),
) -> dict:
    """Auth for file-download endpoints: API key, Bearer JWT, or ?token= JWT.

    Mirrors auth.get_current_user_with_api_key (API key first, then Bearer)
    and adds the query-param fallback: browser-native downloads (anchor
    click → download manager) cannot set Authorization headers, and
    mega-job CSVs run 100-200MB — in-memory fetch()+blob() left the UI
    button silent for ~a minute and could fail the click outright
    (2026-09-22 partial-download report). Same ?token= pattern the SSE
    stream endpoint has always used.
    """
    if x_api_key:
        user = auth.verify_api_key(x_api_key)
        if user:
            return user
    if authorization and authorization.lower().startswith("bearer "):
        return auth.decode_token(authorization[7:].strip())
    if token:
        return auth.decode_token(token)
    raise HTTPException(status_code=401, detail="Authentication required.")


@router.get("/jobs/{job_id}/download")
async def download_scraper_result(
    job_id: str,
    current_user: dict = Depends(_user_or_token_fallback),
):
    """Download the full CSV output of a completed scraper job."""
    try:
        store = job_store.get_store()
        job_data = store.get_job(job_id)
    except sqlite3.OperationalError as e:
        # Transient lock contention — return a clean 503 the UI can retry.
        logger.warning("scraper download: db lock for job %s: %s", job_id, e)
        raise HTTPException(
            status_code=503,
            detail="The platform database is briefly busy. Please retry in a few seconds.",
            headers={"Retry-After": "3"},
        )
    if not job_data:
        raise HTTPException(status_code=404, detail="Job not found.")
    if job_data.get("job_type") != "scraper":
        raise HTTPException(status_code=404, detail="Scraper job not found.")
    if not _owns_job(job_data, current_user):
        raise HTTPException(status_code=403, detail="Access denied.")

    # Allow download for done, failed, abandoned, cancelled, stopped statuses
    downloadable_statuses = ("done", "failed", "abandoned", "cancelled", "stopped")
    if job_data["status"] not in downloadable_statuses:
        raise HTTPException(status_code=202, detail="Job not finished yet.")

    # Check if job has output available
    output_path = job_data.get("output_path")
    error_msg = job_data.get("error", "")

    # If output_path is not in database, try the standard location
    if not output_path:
        output_path = OUTPUT_DIR / f"{job_id}.csv"

    # Check if file exists and has content
    output_path = Path(output_path)
    if not output_path.exists() or output_path.stat().st_size == 0:
        raise HTTPException(status_code=404, detail="Output file not found or empty.")

    # Build descriptive filename with centers, results, and status
    query_slug = job_data.get("query", "results")[:30].replace(" ", "_").replace("/", "_")

    # Get metrics for filename
    total_tasks = job_data.get("total_tasks", 0)  # Number of centers × zooms
    result_count = job_data.get("result_count", 0)
    status = job_data.get("status", "done")

    # Places jobs (Instant US Database) have no centers — label accordingly
    # so "_3_centers_" doesn't mislead.
    if job_data.get("source_type") == "getleads_places":
        filename = f"{query_slug}_{result_count}_businesses_instant_db_{status}.csv"
    else:
        filename = f"{query_slug}_{total_tasks}_centers_{result_count}_results_{status}.csv"

    return FileResponse(path=str(output_path), media_type="text/csv", filename=filename)


@router.get("/jobs/group/{group_name}/download")
async def download_scraper_group(
    group_name: str,
    current_user: dict = Depends(_user_or_token_fallback),
):
    """Merged CSV across every job in a campaign group (own jobs only).

    Streams one header + all data rows from each group job's on-disk CSV in
    creation order. Includes completed jobs and, for still-running ones, the
    incrementally-written file (same on-disk fallback the per-job partial
    download uses), so "download combined" works mid-campaign. Rows keep
    their source ``query`` column, so the merged file stays attributable
    per keyword.
    """
    try:
        store = job_store.get_store()
        # Mirror the jobs-list authorization model: admins see every user's
        # jobs, non-admins only their own.
        if current_user.get("is_admin"):
            all_jobs = store.list_scraper_jobs(limit=1000)
        else:
            all_jobs = store.list_scraper_jobs(user_id=current_user["user_id"], limit=1000)
    except sqlite3.OperationalError as e:
        logger.warning("scraper group download: db lock: %s", e)
        raise HTTPException(
            status_code=503,
            detail="The platform database is briefly busy. Please retry in a few seconds.",
            headers={"Retry-After": "3"},
        )

    group_jobs = [j for j in all_jobs if j.get("group_name") == group_name]
    group_jobs.sort(key=lambda j: j.get("created_at") or "")
    if not group_jobs:
        raise HTTPException(status_code=404, detail=f"No jobs found in group '{group_name}'.")

    csv_paths: list[Path] = []
    for j in group_jobs:
        p = j.get("output_path") or OUTPUT_DIR / f"{j['job_id']}.csv"
        p = Path(p)
        try:
            if p.exists() and p.stat().st_size > 0:
                csv_paths.append(p)
        except OSError:
            continue
    if not csv_paths:
        raise HTTPException(status_code=404, detail="No result files ready for this group yet.")

    def _merge_stream():
        header_emitted = False
        for path in csv_paths:
            try:
                with open(path, "r", encoding="utf-8", newline="") as f:
                    first = True
                    for line in f:
                        if first:
                            first = False
                            if header_emitted:
                                continue  # skip duplicate headers
                            header_emitted = True
                        if not line.strip():
                            continue
                        yield line if line.endswith("\n") else line + "\n"
            except OSError as e:
                logger.warning("group download: skipping unreadable %s: %s", path, e)

    safe_slug = "".join(ch if (ch.isalnum() or ch in "_-") else "_" for ch in group_name)[:60] or "group"
    filename = f"{safe_slug}_combined.csv"
    return StreamingResponse(
        _merge_stream(),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


# Size of each virtual download shard (rows). Tunable.
SHARD_SIZE = 10_000


def _db_busy() -> HTTPException:
    return HTTPException(
        status_code=503,
        detail="The platform database is briefly busy. Please retry in a few seconds.",
        headers={"Retry-After": "3"},
    )


# Cache for _count_csv_data_rows keyed by (path, size, mtime_ns). While a job is
# actively writing, size/mtime change every batch so the cache naturally
# invalidates (re-scan is correct); for a stable/completed file, repeated
# /shards + /partial-progress calls hit the cache instead of re-scanning the CSV.
_CSV_ROW_COUNT_CACHE: dict[tuple[str, int, int], int] = {}


def _count_csv_data_rows(path: Path) -> int:
    """Count data RECORDS in a CSV without loading it (minus the header).
    Uses csv.reader so quoted embedded newlines don't inflate the count.
    Cached by (path, size, mtime_ns) to avoid re-scanning on repeat calls."""
    try:
        st = path.stat()
    except Exception:
        return 0
    key = (str(path), st.st_size, st.st_mtime_ns)
    cached = _CSV_ROW_COUNT_CACHE.get(key)
    if cached is not None:
        return cached
    try:
        with open(path, newline="", encoding="utf-8") as f:
            n = max(0, sum(1 for _ in csv.reader(f)) - 1)
    except Exception:
        return 0
    _CSV_ROW_COUNT_CACHE[key] = n
    if len(_CSV_ROW_COUNT_CACHE) > 1000:  # bound growth across many jobs
        _CSV_ROW_COUNT_CACHE.clear()
    return n


@router.get("/jobs/{job_id}/partial-download")
async def partial_download_scraper(
    job_id: str,
    current_user: dict = Depends(_user_or_token_fallback),
):
    """
    Download partial CSV results from a running scraper job (no status guard).
    Returns whatever data has been written so far. The frontend's 'Download
    partial' button calls this; 404 if nothing has flushed yet.
    """
    try:
        store = job_store.get_store()
        job_data = store.get_job(job_id)
    except sqlite3.OperationalError:
        raise _db_busy()
    if not job_data:
        raise HTTPException(status_code=404, detail="Job not found.")
    if job_data.get("job_type") != "scraper":
        raise HTTPException(status_code=404, detail="Scraper job not found.")
    if not _owns_job(job_data, current_user):
        raise HTTPException(status_code=403, detail="Access denied.")

    output_path = OUTPUT_DIR / f"{job_id}.csv"
    if not output_path.exists():
        raise HTTPException(status_code=404, detail="No data available yet.")

    # Build descriptive filename with centers, results, and INCOMPLETE status
    query_slug = job_data.get("query", "partial")[:30].replace(" ", "_").replace("/", "_")
    total_tasks = job_data.get("total_tasks", 0)
    result_count = job_data.get("result_count", 0)
    filename = f"{query_slug}_{total_tasks}_centers_{result_count}_results_INCOMPLETE.csv"

    return FileResponse(path=str(output_path), media_type="text/csv", filename=filename)


@router.get("/jobs/{job_id}/partial-progress")
async def scraper_partial_progress(
    job_id: str,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """Progress metadata for a scraper job (no status guard — works while running).
    Powers the frontend 'Download partial (X% complete, ~Y rows)' affordance.
    Task-based percentage (centers x zooms) is the honest progress signal;
    rows_on_disk is the live CSV row count. partial_available=false if the file
    has not flushed yet."""
    try:
        store = job_store.get_store()
        job_data = store.get_job(job_id)
    except sqlite3.OperationalError:
        raise _db_busy()
    if not job_data or job_data.get("job_type") != "scraper":
        raise HTTPException(status_code=404, detail="Scraper job not found.")
    if not _owns_job(job_data, current_user):
        raise HTTPException(status_code=403, detail="Access denied.")

    total_tasks = int(job_data.get("total_tasks", 0) or 0)
    done_tasks = int(job_data.get("done_tasks", 0) or 0)
    result_count = int(job_data.get("result_count", 0) or 0)
    try:
        checkpoint_count = len(store.get_task_checkpoints(job_id))
    except Exception:
        checkpoint_count = 0

    csv_path = OUTPUT_DIR / f"{job_id}.csv"
    partial_available = csv_path.exists() and csv_path.stat().st_size > 0
    rows_on_disk = _count_csv_data_rows(csv_path) if partial_available else 0
    # Cap at 100: done_tasks can exceed total_tasks on resumed/legacy jobs
    # (done_tasks accumulates while total_tasks is the original full count).
    pct_complete = round(min(100.0, done_tasks / total_tasks * 100), 1) if total_tasks else 0.0

    return {
        "job_id": job_id,
        "status": job_data["status"],
        "query": job_data.get("query"),
        "total_tasks": total_tasks,
        "done_tasks": done_tasks,
        "checkpoint_count": checkpoint_count,
        "result_count": result_count,
        "rows_on_disk": rows_on_disk,
        "pct_complete": pct_complete,
        "partial_available": partial_available,
        "shard_size": SHARD_SIZE,
    }


@router.get("/jobs/{job_id}/shards")
async def scraper_shards(
    job_id: str,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """List virtual 10K-row download shards for a scraper job's live CSV. Works
    while the job is running — each shard becomes downloadable as its rows land.

    NOTE: the scraper shard basis is rows_on_disk (the live CSV), NOT total_tasks
    (which is a task count, not a row count — we don't know the final row count
    until the job completes). Because basis == rows_on_disk, every listed shard
    is fully available; late shards simply appear as the file grows, so re-fetch
    /shards to discover them."""
    try:
        store = job_store.get_store()
        job_data = store.get_job(job_id)
    except sqlite3.OperationalError:
        raise _db_busy()
    if not job_data or job_data.get("job_type") != "scraper":
        raise HTTPException(status_code=404, detail="Scraper job not found.")
    if not _owns_job(job_data, current_user):
        raise HTTPException(status_code=403, detail="Access denied.")

    csv_path = OUTPUT_DIR / f"{job_id}.csv"
    rows_on_disk = _count_csv_data_rows(csv_path) if (csv_path.exists() and csv_path.stat().st_size > 0) else 0
    total_tasks = int(job_data.get("total_tasks", 0) or 0)
    num_shards = (rows_on_disk + SHARD_SIZE - 1) // SHARD_SIZE if rows_on_disk else 0
    shards = []
    for i in range(num_shards):
        start = i * SHARD_SIZE
        end = min(start + SHARD_SIZE, rows_on_disk)
        ready = max(0, end - start)
        shards.append({
            "shard": i,
            "start_row": start,
            "end_row": end,
            "rows_available": ready,
            "complete": (end - start) > 0 and ready >= (end - start),
        })
    return {
        "job_id": job_id,
        "shard_size": SHARD_SIZE,
        "rows_on_disk": rows_on_disk,
        "total_tasks": total_tasks,
        "shards": shards,
    }


@router.get("/jobs/{job_id}/shard/{shard}")
async def scraper_shard_download(
    job_id: str,
    shard: int,
    current_user: dict = Depends(_user_or_token_fallback),
):
    """Stream one 10K-row shard of the live CSV (no status guard — works while
    the job is still running). Reads the file sequentially so a multi-hundred-MB
    job is never loaded into memory."""
    try:
        store = job_store.get_store()
        job_data = store.get_job(job_id)
    except sqlite3.OperationalError:
        raise _db_busy()
    if not job_data or job_data.get("job_type") != "scraper":
        raise HTTPException(status_code=404, detail="Scraper job not found.")
    if not _owns_job(job_data, current_user):
        raise HTTPException(status_code=403, detail="Access denied.")
    if shard < 0:
        raise HTTPException(status_code=400, detail="Invalid shard index.")
    csv_path = OUTPUT_DIR / f"{job_id}.csv"
    if not csv_path.exists() or csv_path.stat().st_size == 0:
        raise HTTPException(status_code=404, detail="No data written yet.")
    start = shard * SHARD_SIZE

    def iter_shard():
        import csv as _csv
        with open(csv_path, newline="", encoding="utf-8") as f:
            reader = _csv.reader(f)
            try:
                header = next(reader)
            except StopIteration:
                return
            buf = _csv.StringIO()
            writer = _csv.writer(buf)
            writer.writerow(header)
            # skip to the shard's start row
            for _ in range(start):
                try:
                    next(reader)
                except StopIteration:
                    break
            count = 0
            for row in reader:
                if count >= SHARD_SIZE:
                    break
                writer.writerow(row)
                count += 1
                if count % 1000 == 0:
                    yield buf.getvalue()
                    buf.seek(0)
                    buf.truncate(0)
            if buf.getvalue():
                yield buf.getvalue()

    query_slug = (str(job_data.get("query", "results")) or "results")[:30].replace(" ", "_").replace("/", "_")
    return StreamingResponse(
        iter_shard(),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="shard_{shard}_{query_slug}_{job_id[:8]}.csv"'},
    )


@router.post("/jobs/{job_id}/sync-to-contacts")
async def sync_scraper_job_to_contacts(
    job_id: str,
    current_user: dict = Depends(auth.get_current_user),
):
    """
    Sync scraper job results to the Contacts DB (leadsdatabase.cc).
    Uses place_id for deduplication — existing records are not replaced.
    """
    store = job_store.get_store()
    job_data = store.get_job(job_id)
    if not job_data:
        raise HTTPException(status_code=404, detail="Job not found.")
    if job_data.get("job_type") != "scraper":
        raise HTTPException(status_code=404, detail="Scraper job not found.")
    if not _owns_job(job_data, current_user):
        raise HTTPException(status_code=403, detail="Access denied.")
    if job_data["status"] != "done":
        raise HTTPException(status_code=400, detail="Job must be complete before syncing.")
    output_path = job_data.get("output_path")
    if not output_path or not Path(output_path).exists():
        raise HTTPException(status_code=404, detail="Output file not found.")

    try:
        result = sync_contacts.sync_job_to_contacts(Path(output_path))
        return {"ok": True, **result}
    except RuntimeError as e:
        raise HTTPException(status_code=500, detail=str(e))


def _cancel_scraper_job_core(job_id: str, current_user: dict) -> dict:
    """Shared cancel core: ownership + status validation, store.set_cancelled,
    in-process cancel/active set maintenance, SSE wake. Returns the response
    dict. Used by /api/scraper/jobs/{id}/cancel and the external/MCP cancel
    paths — behavior identical to the original inline handler."""
    store = job_store.get_store()
    job = store.get_job(job_id)

    if not job:
        raise HTTPException(status_code=404, detail="Job not found.")
    if job.get("job_type") != "scraper":
        raise HTTPException(status_code=404, detail="Scraper job not found.")
    if not _owns_job(job, current_user):
        raise HTTPException(status_code=403, detail="Access denied.")
    if job["status"] not in ("queued", "running"):
        raise HTTPException(status_code=400, detail="Only queued or running jobs can be cancelled.")

    # Mark job as cancelled (not failed) - this is critical for is_job_cancelled() check to work
    store.set_cancelled(job_id)

    # Add to cancelled set so background task knows to stop
    _cancelled_jobs.add(job_id)

    # Remove from active jobs set
    _active_jobs.discard(job_id)

    # Wake up any SSE listeners
    sig = _job_signals.pop(job_id, None)
    if sig:
        sig.set()

    logger.info("Scraper job %s cancelled by user %s", job_id, current_user.get("user_id"))
    return {"ok": True, "message": "Job cancelled successfully"}


@router.post("/jobs/{job_id}/cancel")
async def cancel_scraper_job(
    job_id: str,
    current_user: dict = Depends(auth.get_current_user),
):
    """Cancel a running or queued scraper job."""
    return _cancel_scraper_job_core(job_id, current_user)


@router.get("/jobs/{job_id}/resume-info")
async def get_resume_info(
    job_id: str,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """Get resume eligibility and statistics for a job."""
    store = job_store.get_store()
    job = store.get_job(job_id)

    if not job or job.get("job_type") != "scraper":
        raise HTTPException(status_code=404, detail="Job not found")
    if not _owns_job(job, current_user):
        raise HTTPException(status_code=403, detail="Access denied")

    # Get checkpoint statistics
    checkpoints = store.get_task_checkpoints(job_id)
    checkpoint_count = len(checkpoints)

    # Calculate completion percentage
    total_tasks = job.get("total_tasks", 0)
    completion_pct = (checkpoint_count / total_tasks * 100) if total_tasks else 0

    return {
        "can_resume": checkpoint_count > 0,
        "checkpoint_count": checkpoint_count,
        "total_tasks": total_tasks,
        "completion_pct": round(completion_pct, 1),
        "result_count": job.get("result_count", 0),
        "original_query": job.get("query"),
        "original_regions": json.loads(job.get("regions", "{}")),
        "is_resumable": job.get("is_resumable", 1) == 1
    }


class ResumeJobRequest(BaseModel):
    include_previous: bool = True


@router.post("/jobs/{job_id}/resume")
async def resume_scraper_job(
    job_id: str,
    req: ResumeJobRequest,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """Resume a stopped job from its last checkpoint."""
    store = job_store.get_store()
    original_job = store.get_job(job_id)

    if not original_job or original_job.get("job_type") != "scraper":
        raise HTTPException(status_code=404, detail="Scraper job not found")
    if not _owns_job(original_job, current_user):
        raise HTTPException(status_code=403, detail="Access denied")
    if original_job["status"] not in ("cancelled", "abandoned", "failed", "stopped"):
        raise HTTPException(status_code=400, detail="Only cancelled, abandoned, failed, or stopped jobs can be resumed")

    if original_job.get("is_resumable", 1) != 1:
        raise HTTPException(status_code=400, detail="Job is not marked as resumable")

    # Get original regions
    try:
        original_regions = json.loads(original_job["regions"])
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to parse regions: {str(e)}")

    # Recover the original expected_types filter (persisted in regions at
    # creation time). get_centers_for_job does not accept expected_types, so we
    # pull it out before unpacking the rest of the region kwargs.
    resume_expected_types = original_regions.get("expected_types", []) or []
    centers_kwargs = {
        k: v for k, v in original_regions.items() if k != "expected_types"
    }

    # Get filtered centers
    filtered_centers, errors = centers_module.get_centers_for_job(**centers_kwargs)

    if errors and not filtered_centers:
        raise HTTPException(status_code=400, detail="; ".join(errors))

    # Create all tasks (center × zoom combinations)
    all_tasks = [(center, zoom) for center in filtered_centers for zoom in [10, 11, 12]]

    # Get completed tasks from checkpoints - aggregate from entire job chain
    # Walk up the parent chain to find the root job and get all checkpoints
    all_checkpoints = []
    current_job_id = job_id
    visited_jobs = set()

    while current_job_id:
        if current_job_id in visited_jobs:
            break  # Prevent infinite loops
        visited_jobs.add(current_job_id)

        # Get checkpoints from this job
        job_checkpoints = store.get_task_checkpoints(current_job_id)
        all_checkpoints.extend(job_checkpoints)

        # Move to parent job
        current_job_data = store.get_job(current_job_id)
        if not current_job_data:
            break
        current_job_id = current_job_data.get("parent_job_id")

    completed = {(cp["center_name"], cp["center_state"], cp["zoom"]) for cp in all_checkpoints}
    logger.info("Resume: Found %d total checkpoints across job chain", len(completed))

    # Filter to pending tasks only
    pending_tasks = [(center, zoom) for center, zoom in all_tasks
                    if (center["name"], center["state"], zoom) not in completed]

    if not pending_tasks:
        raise HTTPException(status_code=400, detail="All tasks already completed")

    # Create new job for resume
    new_job_id = str(uuid.uuid4())
    output_path = OUTPUT_DIR / f"{new_job_id}.csv"

    # Calculate correct total_tasks: should be original full count, not pending count
    # Find root job to get original total_tasks
    root_job_id = job_id
    root_job = original_job
    while root_job.get("parent_job_id"):
        root_job_id = root_job.get("parent_job_id")
        root_job = store.get_job(root_job_id)
        if not root_job:
            break
    original_total_tasks = root_job.get("total_tasks", len(all_tasks))

    logger.info("Resume: Original job had %d total tasks, %d checkpoints, %d pending",
                original_total_tasks, len(completed), len(pending_tasks))

    # Create job record with CORRECT total_tasks (original full count, not pending)
    store.create_scraper_job(
        job_id=new_job_id,
        user_id=current_user["user_id"],
        query=original_job["query"],
        regions=original_regions,
        total_tasks=original_total_tasks,
        parent_job_id=job_id,
        # Campaign bucket membership survives a pause/resume cycle
        group_name=original_job.get("group_name"),
    )

    # Optionally copy original results
    # Calculate original path dynamically if not in database
    original_path = None
    previous_result_count = 0
    previous_done_tasks = 0
    if req.include_previous:
        stored_path = original_job.get("output_path")
        if stored_path:
            original_path = Path(stored_path)
        else:
            # Fallback: calculate from job_id
            original_path = OUTPUT_DIR / f"{job_id}.csv"

        if original_path and original_path.exists():
            import shutil
            shutil.copy(original_path, output_path)
            file_size = original_path.stat().st_size
            logger.info(f"Copied {file_size:,} bytes from {original_path} to {output_path}")

            # Count rows in copied file to update result_count
            import csv
            try:
                with open(original_path, 'r', encoding='utf-8') as f:
                    reader = csv.DictReader(f)
                    previous_result_count = sum(1 for row in reader)
                logger.info(f"Resume: Set initial result_count to {previous_result_count:,} from previous results")
            except Exception as e:
                logger.warning(f"Failed to count previous results: {e}")

            # Get the original job's done_tasks count from the job chain
            try:
                # Walk up to the root job to get the original done_tasks
                root_job = original_job
                while root_job.get("parent_job_id"):
                    parent = store.get_job(root_job.get("parent_job_id"))
                    if not parent:
                        break
                    root_job = parent
                previous_done_tasks = root_job.get("done_tasks", 0)
                logger.info(f"Resume: Root job had {previous_done_tasks:,} done tasks")
            except Exception as e:
                logger.warning(f"Failed to get original done_tasks: {e}")

            # Update the new job with cumulative counters (previous + new will be added)
            # Set result_count to the previous count (new results will be added on top)
            # Set done_tasks to the previous count (new done tasks will be added on top)
            try:
                store.conn.execute(
                    "UPDATE jobs SET result_count = ?, done_tasks = ? WHERE job_id = ?",
                    (previous_result_count, previous_done_tasks, new_job_id)
                )
                store.conn.commit()
                logger.info(
                    f"Resume: Set initial counters - done_tasks={previous_done_tasks:,}, result_count={previous_result_count:,}"
                )
            except Exception as e:
                logger.warning(f"Failed to update initial counters: {e}")
        else:
            logger.warning(f"Original results not found for resume: {original_path}")

    # Queue through the dispatcher — same path as fresh jobs. The claimed-job
    # runner (_launch_claimed_job → _run_job_with_tasks) re-derives the
    # pending task list from the job chain's checkpoints at claim time, so
    # nothing is lost between this endpoint returning and the job starting.
    logger.info("Job %s queued for resume from %s, %d pending tasks", new_job_id[:8], job_id[:8], len(pending_tasks))

    return {
        "job_id": new_job_id,
        "resumed_from": job_id,
        "pending_tasks": len(pending_tasks),
        "skipped_tasks": len(all_tasks) - len(pending_tasks),
        "status": "queued",
        "message": "Resume queued. It will start automatically when a slot frees up.",
    }


@router.post("/jobs/{job_id}/restart")
async def restart_scraper_job(
    job_id: str,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(auth.get_current_user),
):
    """Restart a failed scraper job with the same configuration."""
    store = job_store.get_store()
    job = store.get_job(job_id)

    if not job:
        raise HTTPException(status_code=404, detail="Job not found.")
    if job.get("job_type") != "scraper":
        raise HTTPException(status_code=404, detail="Scraper job not found.")
    if not _owns_job(job, current_user):
        raise HTTPException(status_code=403, detail="Access denied.")
    if job["status"] not in ("failed", "abandoned", "cancelled", "stopped"):
        raise HTTPException(status_code=400, detail="Only failed, abandoned, cancelled, or stopped jobs can be restarted.")

    # Get the original job configuration
    query = job.get("query")
    regions_json = job.get("regions")

    if not query or not regions_json:
        raise HTTPException(status_code=500, detail="Original job configuration not found.")

    try:
        regions = json.loads(regions_json)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to parse regions configuration: {str(e)}")

    # Get the filtered centers for the regions
    filtered_centers, errors = centers_module.get_centers_for_job(
        mode=regions.get("mode", "all"),
        country=regions.get("country", "us"),
        states=regions.get("states", []),
        cities=regions.get("cities", []),
        zips=regions.get("zips", []),
        center_ids=regions.get("center_ids", []),
    )

    if errors and not filtered_centers:
        raise HTTPException(status_code=400, detail="; ".join(errors))

    if not filtered_centers:
        raise HTTPException(status_code=400, detail="No geographic centers found for the selected region.")

    total_tasks = centers_module.estimate_task_count(filtered_centers)

    # Quota admission for restarts (PR2): charge only the REMAINING work —
    # checkpoints already done are skipped by the resume machinery and must
    # not demand headroom (the old full-total check double-changed restarts
    # of nearly-finished jobs). Like fresh jobs, restarts are never rejected
    # on size: a restart larger than today's allowance pauses and continues.
    is_admin = current_user.get("is_admin", False)
    remaining_estimate = max(
        0, total_tasks - int(job.get("checkpoint_count") or 0)
    )
    quota_note: dict[str, Any] = {}
    if not is_admin:
        available = db.get_user_available_quota(current_user["user_id"], is_admin=False)
        quota_note = {
            "remaining_estimate": remaining_estimate,
            "available_today": available,
        }
        if remaining_estimate > available:
            quota_note["multi_day"] = True
            quota_note["estimated_quota_days"] = max(
                1, -(-remaining_estimate // max(available, 1))
            )
            quota_note["quota_resets_at"] = db.quota_resets_at().isoformat()

    # Create new job
    new_job_id = str(uuid.uuid4())
    # Carry forward zips AND expected_types from the original job config.
    # zips is part of generate_region_signature, so omitting it here would give
    # the restarted job a different cache_id than the original (cache never hits).
    # expected_types is persisted in the regions blob (see start_job) and drives
    # both the type filter and generate_expected_types_signature.
    regions_payload = {
        "mode": regions.get("mode", "all"),
        "country": regions.get("country", "us"),
        "states": regions.get("states", []),
        "cities": regions.get("cities", []),
        "zips": regions.get("zips", []),
        "center_ids": regions.get("center_ids", []),
        "expected_types": regions.get("expected_types", []),
    }

    # Recover the original expected_types filter (stored in regions at creation)
    restart_expected_types = regions.get("expected_types", []) or []

    store.create_scraper_job(
        job_id=new_job_id,
        user_id=current_user["user_id"],
        query=query,
        regions=regions_payload,
        total_tasks=total_tasks,
        parent_job_id=job_id,  # Link to original job
    )

    # Job created above with status='queued' (create_scraper_job default).
    # The dispatcher claims it when a platform-wide slot frees up; the
    # claimed-job runner re-derives centers from the regions blob.
    logger.info("Scraper job %s restarted by user %s, new job: %s (queued)", job_id, current_user.get("user_id"), new_job_id)
    message = "Restart queued. It will start automatically when a slot frees up."
    if quota_note.get("multi_day"):
        message = (
            "Restart queued — remaining work exceeds today's allowance "
            f"(~{quota_note['estimated_quota_days']} quota days); it pauses at "
            "the daily limit and continues after each reset."
        )
    return {
        "job_id": new_job_id,
        "total": total_tasks,
        "remaining_estimate": remaining_estimate,
        "restarted_from": job_id,
        "status": "queued",
        "message": message,
        **quota_note,
    }


# ---------------------------------------------------------------------------
# Background job runner
# ---------------------------------------------------------------------------

def _derive_pending_tasks(
    original_job: dict[str, Any],
    job_id: str,
) -> tuple[list[dict[str, Any]], list[tuple[dict[str, Any], int]], list[str]]:
    """Re-derive (all_centers, pending_tasks, expected_types) for a claimed job.

    Reconstructs the center list from the job's stored regions blob, rebuilds
    every (center, zoom) task, and subtracts the checkpoints of the whole job
    chain (walks parent_job_id to the root — same logic as the resume
    endpoint). Fresh jobs have no checkpoints, so they get every task.

    Returns ([], [], []) only when the config itself is unrecoverable; the
    caller marks the job failed in that case.
    """
    store = job_store.get_store()

    try:
        regions = json.loads(original_job.get("regions") or "{}")
    except (ValueError, TypeError):
        regions = {}

    expected_types = regions.get("expected_types", []) or []
    centers_kwargs = {k: v for k, v in regions.items() if k != "expected_types"}
    filtered_centers, errors = centers_module.get_centers_for_job(**centers_kwargs)
    if errors and not filtered_centers:
        logger.error("Claimed job %s: centers unrecoverable: %s", job_id[:8], errors)
        return [], [], expected_types
    if not filtered_centers:
        logger.error("Claimed job %s: no centers for regions %s", job_id[:8], list(centers_kwargs.keys()))
        return [], [], expected_types

    all_tasks = [(center, zoom) for center in filtered_centers for zoom in [10, 11, 12]]

    # Subtract checkpoints across the whole chain (resume semantics).
    all_checkpoints = []
    current_job_id = original_job.get("parent_job_id")
    visited = set()
    while current_job_id and current_job_id not in visited:
        visited.add(current_job_id)
        all_checkpoints.extend(store.get_task_checkpoints(current_job_id))
        parent_row = store.get_job(current_job_id)
        if not parent_row:
            break
        current_job_id = parent_row.get("parent_job_id")

    completed = {
        (cp["center_name"], cp["center_state"], cp["zoom"])
        for cp in all_checkpoints
    }
    pending_tasks = [
        (center, zoom)
        for center, zoom in all_tasks
        if (center["name"], center["state"], zoom) not in completed
    ]
    logger.info(
        "Claimed job %s: %d centers, %d/%d tasks pending after %d chain checkpoints",
        job_id[:8], len(filtered_centers), len(pending_tasks), len(all_tasks), len(completed),
    )
    return filtered_centers, pending_tasks, expected_types


async def _launch_claimed_job(job_id: str) -> None:
    """Launch the runner for a job the dispatcher just claimed (queued→running).

    Single funnel for fresh jobs, resumes, restarts, and auto-resume. The job
    row is already 'running' (the dispatcher's atomic claim did that); this
    reconstructs the inputs from the DB and hands off to the existing
    _run_job / _run_job_with_tasks runners, which handle heartbeat, events,
    checkpoints, partial output, and all terminal statuses.

    Failure safety: any exception here marks the job failed (it is 'running'
    in the DB and nothing else will ever run it) and logs loudly.
    """
    store = job_store.get_store()
    job = store.get_job(job_id)
    if not job or job.get("job_type") != "scraper":
        logger.error("Dispatch: claimed job %s not found / not scraper — releasing", job_id)
        try:
            store.set_failed(job_id, "Dispatcher: job row disappeared before launch")
        except Exception:
            pass
        return

    if store.is_job_cancelled(job_id) or job.get("status") == "cancelled":
        logger.info("Dispatch: claimed job %s is cancelled — not launching", job_id[:8])
        return

    user_id = job.get("user_id") or ""
    is_admin = False
    try:
        user_row = db.get_db().execute(
            "SELECT is_admin FROM users WHERE user_id = ?", (user_id,)
        ).fetchone()
        is_admin = bool(user_row["is_admin"]) if user_row else False
    except Exception as adm_err:
        logger.warning("Dispatch: is_admin lookup failed for %s (%s) — assuming False", job_id[:8], adm_err)

    api_key = os.getenv("SCRAPER_TECH_KEY", "")
    output_path = OUTPUT_DIR / f"{job_id}.csv"

    # Crash reconciliation (PR3): a resume child whose parent DIED mid-run
    # inherits the parent's claimed-but-unsettled capacity window — units the
    # worker held in memory when it was killed. Refund them to the owner's
    # allowance as *uncertain* (we cannot know whether the upstream API
    # consumed them) before this child starts claiming fresh capacity.
    parent_id = job.get("parent_job_id")
    if parent_id and not is_admin:
        try:
            parent = store.get_job(parent_id)
            if parent and parent.get("status") == "abandoned":
                refunded = db.release_quota_capacity(user_id, parent_id, reconcile=True)
                if refunded:
                    logger.info(
                        "Quota reconcile: job %s refunded %d uncertain units from crashed parent %s",
                        job_id[:8], refunded, parent_id[:8],
                    )
        except Exception as recon_err:
            logger.warning(
                "Quota reconcile failed for %s (non-fatal): %s", job_id[:8], recon_err
            )

    try:
        has_parent = bool(job.get("parent_job_id"))
        if has_parent:
            # Resume/restart chain: run only tasks not checkpointed up the chain.
            _, pending_tasks, expected_types = _derive_pending_tasks(job, job_id)
            if not pending_tasks:
                # Everything already done (crash between last checkpoint and
                # set_done) — finalize from existing output instead of failing.
                if output_path.exists() and output_path.stat().st_size > 0:
                    # 2026-11-11 RCA (production E): resumed children inherit
                    # the claim-time done_tasks snapshot; when every task is
                    # already checkpointed (duplicate center names collapse
                    # the key space), finalize with truthful counters instead
                    # of freezing "49/195" on a fully-done job.
                    try:
                        conn = store.conn if hasattr(store, "conn") else None
                        if conn is not None:
                            conn.execute(
                                "UPDATE jobs SET done_tasks = total_tasks, "
                                "updated_at = ? WHERE job_id = ?",
                                (datetime.now(timezone.utc).isoformat(), job_id),
                            )
                            conn.commit()
                    except Exception as counter_err:
                        logger.warning(
                            "Dispatch: job %s counter sync failed: %s",
                            job_id[:8], counter_err,
                        )
                    store.set_done(job_id, str(output_path))
                    logger.info("Dispatch: job %s had no pending tasks — marked done from existing output (counters synced to total)", job_id[:8])
                else:
                    store.set_failed(job_id, "No pending tasks and no output file")
                return
            await _run_job_with_tasks(
                job_id=job_id,
                user_id=user_id,
                is_admin=is_admin,
                query=job.get("query", ""),
                tasks=pending_tasks,
                api_key=api_key,
                output_path=output_path,
                expected_types=expected_types,
                cancelled_jobs=_cancelled_jobs,
            )
        else:
            # Fresh job: full center list, no checkpoints to subtract.
            regions = json.loads(job.get("regions") or "{}")
            expected_types = regions.get("expected_types", []) or []
            centers_kwargs = {k: v for k, v in regions.items() if k != "expected_types"}
            filtered_centers, errors = centers_module.get_centers_for_job(**centers_kwargs)
            if errors and not filtered_centers:
                store.set_failed(job_id, f"Centers unrecoverable: {'; '.join(errors)}")
                return
            if not filtered_centers:
                store.set_failed(job_id, "No geographic centers found for the stored region.")
                return
            await _run_job(
                job_id=job_id,
                user_id=user_id,
                is_admin=is_admin,
                query=job.get("query", ""),
                filtered_centers=filtered_centers,
                api_key=api_key,
                output_path=output_path,
                expected_types=expected_types,
                cancelled_jobs=_cancelled_jobs,
            )
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.exception("Dispatch: launch failed for job %s", job_id)
        try:
            store.set_failed(job_id, f"Dispatcher launch failure: {exc}")
        except Exception:
            pass


async def _finalize_quota_pause(
    job_id: str,
    output_path: Path,
    quota_gate: "QuotaGate | None",
) -> None:
    """Finalize a run that hit the daily allowance (PR2 pause-and-continue).

    - refunds the unused tail of the last claimed window (clean, not uncertain)
    - marks the job ``stopped`` + ``quota_paused=1`` with an actionable message
      (status literals unchanged; the flag distinguishes quota pauses from
      manual stops everywhere — UI, restart gate, PR3 auto-continuation)
    - keeps checkpoints + partial CSV durable (already on disk; nothing lost)
    - stores the partial result in the 90-day cache, like cancellations
    """
    if quota_gate is not None:
        try:
            await quota_gate.release()
        except Exception as rel_err:
            logger.warning("Quota pause %s: window release failed: %s", job_id[:8], rel_err)

    reset_label = db.quota_resets_at().strftime("%I:%M %p").lstrip("0")
    message = (
        "Paused — daily API quota exhausted for today. All results so far are "
        f"saved and downloadable; remaining tasks continue automatically after "
        f"the quota reset at {reset_label} {db.QUOTA_TZ_NAME.split('/')[-1]} time."
    )
    try:
        conn = db.get_db()
        conn.execute(
            "UPDATE jobs SET status='stopped', quota_paused=1, error=?, updated_at=? "
            "WHERE job_id=? AND status='running'",
            (message, datetime.now(timezone.utc).isoformat(), job_id),
        )
        conn.commit()
        logger.info("Scraper job %s quota-paused (stopped + quota_paused=1)", job_id[:8])
    except Exception as e:
        logger.exception("Failed to finalize quota pause for %s", job_id[:8])
        job_store.get_store().set_failed(job_id, message)
        return

    # Partial-cache the results (mirrors the cancellation path) so re-runs of
    # the same scope can reuse whatever was gathered today.
    try:
        if output_path.exists() and output_path.stat().st_size > 0:
            from . import cache as cache_module
            cache_job_store = job_store.get_store()
            job = cache_job_store.get_job(job_id)
            total_tasks = job.get("total_tasks", 0) if job else 0
            done_tasks = job.get("done_tasks", 0) if job else 0
            percentage = (done_tasks / total_tasks * 100) if total_tasks > 0 else 0
            regions_dict = job.get("regions", {}) if job else {}
            cache_module.store_cache(
                job_id=job_id,
                user_id=(job or {}).get("user_id", ""),
                query=(job or {}).get("query", ""),
                regions=_regions_for_cache(regions_dict),
                zooms=[10, 11, 12],
                expected_types=None,
                result_file_path=output_path,
                total_results=(job or {}).get("result_count", 0),
                is_partial=True,
                percentage_complete=percentage,
            )
    except Exception as cache_err:
        logger.warning("Quota pause %s: partial cache write failed: %s", job_id[:8], cache_err)


async def _run_job(
    job_id: str,
    user_id: str,
    is_admin: bool,
    query: str,
    filtered_centers: list[dict[str, Any]],
    api_key: str,
    output_path: Path,
    expected_types: list[str] | None = None,
    cancelled_jobs: Optional[set[str]] = None,
) -> None:
    store = job_store.get_store()
    store.set_running(job_id)
    seq = [0]
    # Pre-dispatch capacity gate (PR2): non-admin runs acquire quota units
    # BEFORE each scraper.tech request. Admins stay exempt (no gate, no ledger).
    quota_gate = None if is_admin else QuotaGate(user_id, job_id)
    # Initialize result_count up-front so the cancelled-job partial-cache path
    # (which runs in the `except RuntimeError` branch below) can safely reference
    # it even when run_crawl raised before returning. Without this, a cancelled
    # job with partial output hits UnboundLocalError and never caches its results.
    result_count = 0

    # Start heartbeat task (updates last_heartbeat every 30s).
    # Without this, any sibling-worker boot (max-requests recycle or a
    # WORKER TIMEOUT elsewhere) runs cleanup_stale_jobs() and reaps this live
    # job as 'abandoned' even though it is running fine in another worker. The
    # heartbeat lets the heartbeat-aware reaper see the job is still alive.
    # Mirrors enrichment/routes.py and phone_enrichment/routes.py.
    store.heartbeat(job_id)  # initial heartbeat so last_heartbeat is non-NULL immediately

    # Stall watchdog state (PR4): the 2026-12-03 incident (aed4d1a3) had the
    # crawl's event loop ALIVE (heartbeats flowing) but one coroutine inside
    # gather awaiting something that never resolved for 16 hours — runner
    # wedged between the last checkpoint and finalization. on_progress
    # refreshes last_progress_monotonic; the heartbeat loop cancels the crawl
    # task when no task completes for CRAWL_STALL_TIMEOUT_MIN minutes.
    last_progress = {"t": time.monotonic()}
    crawl_task: "asyncio.Task[int] | None" = None
    stall_cancelled = False

    async def heartbeat_loop():
        nonlocal stall_cancelled
        try:
            while True:
                await asyncio.sleep(30)
                try:
                    heartbeat_store = job_store.get_store()
                    heartbeat_store.heartbeat(job_id)
                except Exception as hb_err:
                    logger.warning("Heartbeat failed for %s: %s", job_id, hb_err)
                if (
                    crawl_task is not None
                    and not crawl_task.done()
                    and CRAWL_STALL_TIMEOUT_MIN > 0
                    and (time.monotonic() - last_progress["t"])
                    > CRAWL_STALL_TIMEOUT_MIN * 60
                ):
                    logger.error(
                        "Scraper job %s: crawl stalled — no task completion for %.0f min. "
                        "Cancelling the crawl; checkpoints preserved and auto-resume "
                        "will continue the remaining work.",
                        job_id[:8], CRAWL_STALL_TIMEOUT_MIN,
                    )
                    crawl_task.cancel()
                    stall_cancelled = True
        except asyncio.CancelledError:
            pass

    heartbeat_task = asyncio.create_task(heartbeat_loop())

    async def on_progress(event: dict[str, Any]) -> None:
        # Get FRESH store instance for this thread
        # This fixes the progress counter bug where background tasks couldn't commit
        progress_store = job_store.get_store()
        progress_store.append_event(job_id, seq[0], event)
        last_progress["t"] = time.monotonic()

        # Write task checkpoint when task completes
        if event.get("task_done"):
            try:
                progress_store.write_task_checkpoint(
                    job_id=job_id,
                    center_name=event.get("center_name"),
                    center_state=event.get("center_state"),
                    zoom=event.get("zoom"),
                    result_count=event.get("new_results", 0),
                    # Atomic usage settlement joins the checkpoint commit
                    # (2026-12-04): one transaction per task, exact under
                    # crash, attributed per job. Admins are exempt (None).
                    quota_user_id=None if is_admin else user_id,
                    task_failed=bool(event.get("task_failed")),
                    api_attempts=int(event.get("api_attempts") or 1),
                    windowed=quota_gate is not None,
                )
            except Exception as e:
                logger.warning(f"Failed to write checkpoint for {job_id[:8]}: {e}")
        if quota_gate is not None and event.get("task_done"):
            quota_gate.settle_snapshot(int(event.get("api_attempts") or 1))

        seq[0] += 1
        sig = _job_signals.get(job_id)
        if sig:
            sig.set()
            sig.clear()

    try:
        # Create database-based cancellation checker for cross-worker compatibility.
        # Abandoned-aware (2026-12-06): the stale-reaper marks heartbeat-dead
        # jobs 'abandoned' and auto-resume starts a child — the OLD worker,
        # if it was merely stalled (event-loop freeze) and later recovers,
        # must fence itself off instead of double-crawling the remaining
        # tasks next to the child (duplicate quota spend + interleaved
        # checkpoints). Enrichment pipelines already used the abandoned-aware
        # variant; the crawler checked 'cancelled' only.
        def check_cancelled_db(jid: str) -> bool:
            return store.is_job_cancelled_or_abandoned(jid)

        store.set_runner_phase(job_id, "crawling")
        crawl_task = asyncio.create_task(crawler_module.run_crawl(
            job_id=job_id,
            query=query,
            centers=filtered_centers,
            api_key=api_key,
            output_path=output_path,
            on_progress=on_progress,
            expected_types=expected_types or [],
            cancelled_jobs=cancelled_jobs,  # Pass for backward compatibility
            check_cancelled=check_cancelled_db,  # Database check (cross-worker)
            quota_gate=quota_gate,
        ))
        result_count = await crawl_task

        # Clean finish: hand the unused tail of the last claimed window back.
        if quota_gate is not None:
            await quota_gate.release()

        store.set_runner_phase(job_id, "finalizing")
        store.set_done(job_id, str(output_path))
        logger.info("Scraper job %s done — %d unique results", job_id[:8], result_count)

        # Store results in cache for future use
        store.set_runner_phase(job_id, "caching")
        logger.info("Job %s attempting cache write (path=%s, exists=%s)", job_id[:8], output_path, output_path.exists())
        try:
            from . import cache as cache_module
            # Get actual regions from job for proper cache key
            job_data = store.get_job(job_id)
            regions_dict = job_data.get("regions", {
                "mode": "all",
                "country": "us",
                "states": [],
                "cities": [],
                "zips": [],
                "center_ids": [],
            }) if job_data else {
                "mode": "all",
                "country": "us",
                "states": [],
                "cities": [],
                "zips": [],
                "center_ids": [],
            }

            cache_module.store_cache(
                job_id=job_id,
                user_id=user_id,
                query=query,
                regions=_regions_for_cache(regions_dict),
                zooms=[10, 11, 12],
                expected_types=expected_types,
                result_file_path=output_path,
                total_results=result_count,
                is_partial=False
            )
            logger.info(f"Job {job_id[:8]} results cached ({result_count} results)")
        except Exception as e:
            logger.warning(f"Failed to cache job {job_id[:8]}: {e}")

    except asyncio.CancelledError:
        if stall_cancelled:
            # Watchdog fired: the crawl was wedged with zero task completions
            # past CRAWL_STALL_TIMEOUT_MIN. Checkpoints + partial CSV are
            # durable; mark failed-but-resumable so PR3 auto-resume continues
            # (bounded by the crash-retry cap).
            if quota_gate is not None:
                try:
                    await quota_gate.reconcile()
                except Exception as rel_err:
                    logger.warning("Stall reconcile %s failed: %s", job_id[:8], rel_err)
            store.set_failed(job_id, (
                f"Crawl stalled — no task completed for {CRAWL_STALL_TIMEOUT_MIN:.0f} "
                "minutes (watchdog cancelled it). Results so far are saved; the job "
                "resumes automatically from its checkpoints."
            ))
        else:
            raise  # external cancellation (worker shutdown) — let it propagate

    except crawler_module.QuotaPausedError:
        # Daily allowance exhausted mid-run (PR2). Finalize as a quota pause:
        # status 'stopped' + quota_paused=1 — distinct from manual stop/cancel/
        # fail/abandon — with checkpoints and partial CSV durable for the
        # post-reset continuation (auto from PR3, manual Resume button before).
        await _finalize_quota_pause(job_id, output_path, quota_gate)

    except RuntimeError as e:
        # Handle job cancellation
        if "was cancelled" in str(e):
            logger.info("Scraper job %s was cancelled by user", job_id[:8])
            # Job already marked as 'cancelled' by cancel endpoint
            # Cache partial results if available
            if output_path.exists():
                partial_size = output_path.stat().st_size
                if partial_size > 0:
                    logger.info("Cancelled job %s has partial output available: %d bytes", job_id[:8], partial_size)
                    try:
                        from . import cache as cache_module
                        from shared import job_store_base
                        cache_job_store = job_store.get_store()
                        job = cache_job_store.get_job(job_id)
                        total_tasks = job.get("total_tasks", 0) if job else 0
                        done_tasks = job.get("done_tasks", 0) if job else 0

                        # Calculate percentage complete
                        percentage = (done_tasks / total_tasks * 100) if total_tasks > 0 else 0

                        # Get actual regions from job for proper cache key
                        regions_dict = job.get("regions", {
                            "mode": "all",
                            "country": "us",
                            "states": [],
                            "cities": [],
                            "zips": [],
                            "center_ids": [],
                        }) if job else {
                            "mode": "all",
                            "country": "us",
                            "states": [],
                            "cities": [],
                            "zips": [],
                            "center_ids": [],
                        }

                        # Store partial results in cache
                        cache_module.store_cache(
                            job_id=job_id,
                            user_id=user_id,
                            query=query,
                            regions=_regions_for_cache(regions_dict),
                            zooms=[10, 11, 12],
                            expected_types=expected_types,
                            result_file_path=output_path,
                            total_results=result_count if result_count else 0,
                            is_partial=True,
                            percentage_complete=percentage
                        )
                        logger.info(f"Cancelled job {job_id[:8]} partial results cached ({percentage:.1f}% complete)")
                    except Exception as cache_e:
                        logger.warning(f"Failed to cache partial results for {job_id[:8]}: {cache_e}")
        else:
            # Other RuntimeErrors should be handled as normal failures
            logger.exception("Scraper job %s failed with RuntimeError: %s", job_id[:8], e)
            store.set_failed(job_id, f"Job failed: {str(e)}")
    except Exception as e:
        logger.exception("Scraper job %s failed: %s", job_id[:8], e)
        store.set_failed(job_id, str(e))

    finally:
        # Cancel heartbeat task
        if 'heartbeat_task' in locals():
            heartbeat_task.cancel()
        _active_jobs.discard(job_id)
        sig = _job_signals.pop(job_id, None)
        if sig:
            sig.set()


async def _wait_event(event: asyncio.Event) -> None:
    await event.wait()
    event.clear()


async def _run_job_with_tasks(
    job_id: str,
    user_id: str,
    is_admin: bool,
    query: str,
    tasks: list,
    api_key: str,
    output_path: Path,
    expected_types: list | None = None,
    cancelled_jobs: set | None = None,
) -> None:
    """Run job with pre-filtered task list (for resume)."""
    store = job_store.get_store()
    store.set_running(job_id)
    seq = [0]
    # Pre-dispatch capacity gate (PR2) — same semantics as fresh jobs.
    quota_gate = None if is_admin else QuotaGate(user_id, job_id)

    # Start heartbeat task (updates last_heartbeat every 30s). See _run_job for
    # the rationale — prevents sibling-worker boots from reaping this live job.
    store.heartbeat(job_id)  # initial heartbeat so last_heartbeat is non-NULL immediately

    last_progress = {"t": time.monotonic()}
    bucket_task: "asyncio.Task[int] | None" = None
    stall_cancelled = False

    async def heartbeat_loop():
        nonlocal stall_cancelled
        try:
            while True:
                await asyncio.sleep(30)
                try:
                    heartbeat_store = job_store.get_store()
                    heartbeat_store.heartbeat(job_id)
                except Exception as hb_err:
                    logger.warning("Heartbeat failed for %s: %s", job_id, hb_err)
                if (
                    bucket_task is not None
                    and not bucket_task.done()
                    and CRAWL_STALL_TIMEOUT_MIN > 0
                    and (time.monotonic() - last_progress["t"])
                    > CRAWL_STALL_TIMEOUT_MIN * 60
                ):
                    logger.error(
                        "Resumed job %s: crawl stalled — no task completion for %.0f min. "
                        "Cancelling; checkpoints preserved, auto-resume continues.",
                        job_id[:8], CRAWL_STALL_TIMEOUT_MIN,
                    )
                    bucket_task.cancel()
                    stall_cancelled = True
        except asyncio.CancelledError:
            pass

    heartbeat_task = asyncio.create_task(heartbeat_loop())

    async def on_progress(event: dict) -> None:
        progress_store = job_store.get_store()
        progress_store.append_event(job_id, seq[0], event)
        last_progress["t"] = time.monotonic()

        if event.get("task_done"):
            center_name = event.get("center_name")
            center_state = event.get("center_state")
            zoom = event.get("zoom")
            result_count = event.get("new_results", 0)

            progress_store.write_task_checkpoint(
                job_id, center_name, center_state, zoom, result_count,
                # Atomic usage settlement joins the checkpoint commit
                # (2026-12-04). Admins are exempt (None).
                quota_user_id=None if is_admin else user_id,
                task_failed=bool(event.get("task_failed")),
                api_attempts=int(event.get("api_attempts") or 1),
                windowed=quota_gate is not None,
            )

        if quota_gate is not None and event.get("task_done"):
            quota_gate.settle_snapshot(int(event.get("api_attempts") or 1))

        seq[0] += 1
        sig = _job_signals.get(job_id)
        if sig:
            sig.set()
            sig.clear()

    try:
        # Group pending (center, zoom) tasks by the exact set of zooms each
        # center still needs. run_crawl() takes a single `zooms` list applied
        # to every center (it computes centers × zooms internally), so we cannot
        # express "center A needs zoom 10 only while center B needs all three"
        # in one call. Instead we bucket centers that share the same pending-
        # zoom set and make one run_crawl call per bucket. With zooms in
        # {10,11,12} there are at most 7 non-empty buckets, and the common
        # resume case (a few partially-done centers + many untouched ones that
        # need all three) collapses to just 1-2 calls.
        #
        # This fixes "resume re-runs already-completed zoom levels": the prior
        # code collapsed pending tasks to unique centers and re-applied ALL of
        # [10,11,12] to each, so a center whose zoom-10 was already checkpointed
        # complete got zoom-10 re-executed (a wasted paid scraper.tech call).
        # By passing only the still-pending zooms per center, completed
        # (center, zoom) pairs are never re-run.
        #
        # Dedupe across buckets: run_crawl re-loads the output file's dedupe
        # keys at the start of every call (append mode) and flushes after each
        # write, so a place written by bucket N is seen as duplicate by bucket
        # N+1. Sequential calls preserve global uniqueness.
        from collections import defaultdict

        zooms_by_center: dict[tuple[str, str], set[int]] = defaultdict(set)
        first_center_by_key: dict[tuple[str, str], dict[str, Any]] = {}
        for center, zoom in tasks:
            center_key = (center.get("name", ""), center.get("state", ""))
            zooms_by_center[center_key].add(zoom)
            if center_key not in first_center_by_key:
                first_center_by_key[center_key] = center

        # Bucket centers by their pending-zoom set, preserving first-seen order.
        buckets: dict[tuple[int, ...], list[dict[str, Any]]] = {}
        for center_key, zoom_set in zooms_by_center.items():
            bucket_key = tuple(sorted(zoom_set))
            buckets.setdefault(bucket_key, []).append(first_center_by_key[center_key])

        # run_crawl returns TOTAL unique keys seen (dedupe keys loaded from the
        # output file + new ones), not just the new ones — so across multiple
        # zoom-set buckets the values must NOT be summed: each bucket's return
        # already includes everything before it (2026-09-22 RCA: 7 buckets ×
        # ~168K loaded keys reported 1,176,860 "results" for a 169K-row job).
        # The CSV was always correct; only this counter inflated. Buckets run
        # sequentially against the same file, so the running max IS the true
        # cumulative unique count.
        result_count = 0
        store.set_runner_phase(job_id, "crawling")
        for bucket_zooms, bucket_centers in buckets.items():
            bucket_task = asyncio.create_task(crawler_module.run_crawl(
                job_id=job_id,
                query=query,
                centers=bucket_centers,
                api_key=api_key,
                output_path=output_path,
                on_progress=on_progress,
                expected_types=expected_types,
                cancelled_jobs=cancelled_jobs,
                zooms=list(bucket_zooms),
                check_cancelled=store.is_job_cancelled,
                quota_gate=quota_gate,
            ))
            result_count = max(result_count, await bucket_task)
            # Quota exhaustion raises QuotaPausedError from run_crawl itself —
            # remaining buckets belong to the next quota day.

        # Persist final result_count before marking done
        store.update_result_count(job_id, result_count)

        if quota_gate is not None:
            await quota_gate.release()
        store.set_runner_phase(job_id, "finalizing")
        store.set_done(job_id, str(output_path))
        store.set_runner_phase(job_id, "done")
        logger.info("Resumed job %s done — %d results", job_id[:8], result_count)

        # Store results in cache for future use (mirrors _run_job behavior).
        # Previously missing — resumed jobs never populated scraped_cache.
        try:
            from . import cache as cache_module
            job_data = store.get_job(job_id)
            regions_dict = job_data.get("regions", {
                "mode": "all",
                "country": "us",
                "states": [],
                "cities": [],
                "zips": [],
                "center_ids": [],
            }) if job_data else {
                "mode": "all",
                "country": "us",
                "states": [],
                "cities": [],
                "zips": [],
                "center_ids": [],
            }

            cache_module.store_cache(
                job_id=job_id,
                user_id=user_id,
                query=query,
                regions=_regions_for_cache(regions_dict),
                zooms=[10, 11, 12],
                expected_types=expected_types,
                result_file_path=output_path,
                total_results=result_count,
                is_partial=False,
            )
            logger.info(f"Resumed job {job_id[:8]} results cached ({result_count} results)")
        except Exception as e:
            logger.warning(f"Failed to cache resumed job {job_id[:8]}: {e}")

    except asyncio.CancelledError:
        if stall_cancelled:
            if quota_gate is not None:
                try:
                    await quota_gate.reconcile()
                except Exception as rel_err:
                    logger.warning("Stall reconcile %s failed: %s", job_id[:8], rel_err)
            store.set_failed(job_id, (
                f"Crawl stalled — no task completed for {CRAWL_STALL_TIMEOUT_MIN:.0f} "
                "minutes (watchdog cancelled it). Results so far are saved; the job "
                "resumes automatically from its checkpoints."
            ))
        else:
            raise

    except crawler_module.QuotaPausedError:
        # Allowance exhausted mid-resume (PR2): pause-and-continue, same as
        # fresh jobs — checkpoints + partial CSV carry to the next quota day.
        await _finalize_quota_pause(job_id, output_path, quota_gate)

    except RuntimeError as e:
        if "was cancelled" in str(e):
            logger.info("Resumed job %s was cancelled", job_id[:8])
        else:
            logger.exception("Resumed job %s failed: %s", job_id[:8], e)
            store.set_failed(job_id, f"Job failed: {str(e)}")

    except Exception as e:
        logger.exception("Resumed job %s failed: %s", job_id[:8], e)
        store.set_failed(job_id, str(e))

    finally:
        # Cancel heartbeat task
        if 'heartbeat_task' in locals():
            heartbeat_task.cancel()
        _active_jobs.discard(job_id)
        sig = _job_signals.pop(job_id, None)
        if sig:
            sig.set()


def cleanup_stale_jobs() -> None:
    """Mark jobs as abandoned if they were running when server restarted.

    This status distinguishes from jobs that failed due to errors (user can retry).
    """
    store = job_store.get_store()
    # Heartbeat-aware: a job actively heartbeating (running in another worker)
    # is NOT reaped — only jobs whose heartbeat is stale (>2 min) get abandoned.
    # This prevents the max-requests/WORKER-TIMEOUT worker churn from abandoning
    # live scraper jobs. Mirrors enrichment/phone cleanup behavior.
    stale = store.get_stale_running_jobs_by_heartbeat()
    for job_id in stale:
        store.set_abandoned(
            job_id,
            "Job was interrupted by a server restart. Your results so far are saved — "
            "use Resume/Restart to continue from where it stopped."
        )
        logger.warning("Marked stale scraper job %s as abandoned", job_id)
