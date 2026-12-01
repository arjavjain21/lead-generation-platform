"""
Domain Enrichment API routes.

This module provides all enrichment-related endpoints:
- CSV upload for enrichment
- Job management (create, list, get, stream, download)
- Partial downloads for running jobs (with incremental pipeline writes)
- Default cascade configuration
- List Building Tool endpoints (Flow 1, 2, 3)
"""

from __future__ import annotations

import asyncio
import csv
import inspect
import io
import json
import logging
import os
import re
import time
import sqlite3
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pandas as pd
import httpx
from fastapi import APIRouter, BackgroundTasks, Depends, Header, HTTPException, Query, Request, UploadFile
from fastapi.responses import FileResponse, StreamingResponse
from pydantic import BaseModel, field_validator

from shared import auth, db
from . import blitz_client
from . import contacts_client
from . import job_store
from . import title_filter
from .chain_info import chain_attempt_counts, chain_roots_for_jobs
from . import pipeline
from . import list_builder
from . import better_enrich_client
from . import wizleads_client
from . import getleads_client
from . import smartprospect_client
from . import quickenrich_client
from . import leadocean_client
from . import moltsets_client
from . import mailtester_client
from . import providers
from . import identifier_utils
from . import contacts_writer
from . import seg
from . import webscrape_dash_client
from . import webscrape_followup
from .raw_contact_collector import RawContactCollector
import sys
sys.path.insert(0, str(Path(__file__).parent.parent))
import sync_contacts
from shared.env_utils import env_float

logger = logging.getLogger(__name__)


def _extract_linkedin_username(url: str) -> str:
    """
    Extract LinkedIn username from a full URL or return as-is if already just a username.

    Examples:
    - https://www.linkedin.com/in/johndoe/ -> johndoe
    - https://www.linkedin.com/in/john-doe-123/ -> john-doe-123
    - johndoe -> johndoe
    """
    if not url:
        return ""

    # If no linkedin.com, assume it's already just a username
    if "linkedin.com" not in url.lower():
        return url.strip()

    # Extract username from URL
    match = re.search(r'linkedin\.com/in/([^/]+)', url)
    if match:
        return match.group(1).strip()

    # Fallback: return original
    return url.strip()


def _titles_to_cascade(titles: str) -> list[dict]:
    """
    Convert comma-separated titles to cascade format.

    Args:
        titles: Comma-separated titles (e.g., "CEO,CTO,HR")

    Returns:
        List of cascade tier objects for Blitz API

    Example:
        "CEO,CTO,HR" -> [{"include_title": ["CEO", "CTO", "HR"], "exclude_title": ["assistant", "intern", "junior"], "location": ["WORLD"]}]
    """
    if not titles:
        return []

    # Parse titles from comma-separated string
    title_list = [t.strip() for t in titles.split(",") if t.strip()]
    if not title_list:
        return []

    # Create a single-tier cascade with the specified titles
    return [{
        "include_title": title_list,
        "exclude_title": ["assistant", "intern", "junior", "associate"],
        "location": ["WORLD"],
        "include_headline_search": True,
    }]


def _build_contacts_writer_payloads(
    contacts: list[dict],
    domain: str,
    *,
    job_id: Optional[str] = None,
) -> list[dict]:
    """Map routes.py contact dicts (email/full_name/title/linkedin_url) to
    contacts_writer payloads (dm_email/dm_full_name/dm_title/dm_linkedin_url).
    Skips contacts without a meaningful email."""
    payloads: list[dict] = []
    for idx, c in enumerate(contacts):
        email = (c.get("email") or "").strip()
        if not email or "@" not in email or email.lower() in {"no_email", "n/a", "none"}:
            continue
        payloads.append({
            "dm_email": email,
            "dm_full_name": (c.get("full_name") or "").strip(),
            "dm_first_name": (c.get("first_name") or "").strip(),
            "dm_last_name": (c.get("last_name") or "").strip(),
            "dm_title": (c.get("title") or "").strip(),
            "dm_linkedin_url": (c.get("linkedin_url") or "").strip(),
            # Stored phone (2026-10-28) — preserves the contacts_db phone on
            # the idempotent write-back upsert.
            "dm_phone": (c.get("phone") or "").strip(),
            "domain": domain,
            "company_industry": (c.get("company_industry") or "").strip(),
            "job_id": job_id,
            "row_index": idx,
            "source_path": (c.get("email_source") or "").strip(),
        })
    return payloads


def _csv_rows_to_payloads(output_path: Path) -> list[dict]:
    """Read an enrichment job's output CSV and convert each row to a
    contacts_writer payload. CSV columns already use dm_ prefix."""
    payloads: list[dict] = []
    if not output_path.exists():
        return payloads
    with open(output_path, newline="", encoding="utf-8") as f:
        for idx, row in enumerate(csv.DictReader(f)):
            email = (row.get("dm_email") or "").strip()
            if not email or "@" not in email or email.lower() in {"no_email", "n/a", "none"}:
                continue
            payloads.append({
                "dm_email": email,
                "dm_full_name": (row.get("dm_full_name") or "").strip(),
                "dm_first_name": (row.get("dm_first_name") or "").strip(),
                "dm_last_name": (row.get("dm_last_name") or "").strip(),
                "dm_title": (row.get("dm_title") or "").strip(),
                "dm_linkedin_url": (row.get("dm_linkedin_url") or "").strip(),
                "domain": (row.get("domain") or "").strip(),
                "company_industry": (row.get("company_industry") or "").strip(),
                "job_id": (row.get("job_id") or "").strip() or None,
                "row_index": idx,
                "source_path": (row.get("dm_email_source") or row.get("source_path") or "").strip(),
            })
    return payloads


async def _run_contacts_writer_v2(
    contacts: list[dict],
    domain: str,
    *,
    job_id: Optional[str] = None,
) -> tuple[dict, str]:
    """Call contacts_writer.write_enrichment_result_batch and translate its
    WriteResult into the legacy {synced, skipped, failed} response shape
    plus a new records_queued field. LoudFailure is re-raised so callers'
    outer try/except does not swallow operator-facing signals.

    Returns (sync_result_dict, sync_status_string).
    """
    payloads = _build_contacts_writer_payloads(contacts, domain, job_id=job_id)
    if not payloads:
        return {"synced": 0, "skipped": 0, "failed": 0, "records_queued": 0}, "no_contacts_to_sync"
    result = await contacts_writer.write_enrichment_result_batch(payloads, job_id=job_id)
    synced = result.inserted + result.updated
    sync_result = {
        "synced": synced,
        "skipped": result.skipped,
        "failed": result.failed,
        "records_queued": result.queued,
    }
    if result.failed == 0:
        sync_status = "success"
    elif synced == 0:
        sync_status = "failed"
    else:
        sync_status = "partial"
    return sync_result, sync_status


# Valid provider values for force_provider / selected_providers parameter
VALID_PROVIDERS = frozenset({"contacts_db", "blitz", "getleads", "smartprospect", "quickenrich", "leadocean", "wizleads", "better_enrich", "moltsets", "email_finder"})


def _should_skip_provider(
    provider: str,
    force_provider: Optional[str] = None,
    selected_providers: Optional[list[str]] = None,
) -> bool:
    """
    Determine if a provider should be skipped.

    Args:
        provider: The current provider being considered (e.g., "contacts_db", "blitz")
        force_provider: The forced provider from request (or None for normal cascade)
        selected_providers: Optional allowlist from request (or None for all enabled).
            Mirrors list_builder.py semantics — contacts_db is always allowed
            even if not in the list.

    Returns:
        True if the provider should be skipped, False otherwise

    Checks (in priority order):
      1. Global ENABLED_PROVIDERS kill switch (beats everything below)
      2. force_provider (if set) — only that provider passes
      3. selected_providers (if set) — only those providers pass; contacts_db
         is always allowed
    """
    # Global enablement check — beats force_provider and selected_providers.
    # If a provider is globally disabled, no per-request override re-enables it.
    if not providers.is_provider_enabled(provider):
        logger.debug("_should_skip_provider: %s disabled in ENABLED_PROVIDERS", provider)
        return True

    # Interactive request budget exhausted (2026-10-15 RCA): stop cascading
    # and let the executor return partial results. Background jobs never arm
    # a budget (enrichment/request_budget.py), so their deep cascades are
    # unaffected.
    from . import request_budget as _request_budget

    if _request_budget.budget_expired():
        logger.debug("_should_skip_provider: %s skipped (request budget expired)", provider)
        return True

    # force_provider takes precedence over selected_providers - if set, only
    # use that provider.
    if force_provider:
        return provider != force_provider

    # selected_providers is an allowlist. contacts_db is always allowed
    # (mandatory first step), matching list_builder.py convention.
    if selected_providers is not None:
        if provider == "contacts_db":
            return False
        return provider not in selected_providers

    return False


def _build_routing_response(
    route: dict[str, Any],
    route_result: dict[str, Any],
    *,
    debug: bool = False,
) -> dict[str, Any]:
    """Build the `routing` block of the unified enrich response.

    When `debug=False` (the default), the response is compact: only the
    source_path, no_email_reason, and the legacy provider_attempts list
    (human-readable strings) are returned. This keeps the default response
    size small for production traffic.

    When `debug=True`, the response includes the full structured
    `provider_attempts_json`, `providers_called`, `providers_skipped`,
    `final_email_status`, and `final_email_verification_source` fields
    so callers can inspect every provider call in detail.
    """
    # Extract provider errors from provider_attempts_json
    provider_errors = []
    attempts_json = route_result.get("provider_attempts_json", [])
    for attempt in attempts_json:
        if attempt.get("error_type"):
            provider_errors.append({
                "provider": attempt.get("provider", ""),
                "method": attempt.get("method", ""),
                "error_type": attempt.get("error_type", ""),
                "message": _get_error_message_from_attempt(attempt),
            })

    base = {
        "mode": route.get("mode", ""),
        "source_path": route_result.get("source_path", ""),
        "provider_attempts": route_result.get("provider_attempts", []),
        "no_email_reason": route_result.get("no_email_reason", ""),
        "provider_errors": provider_errors,  # Always include for visibility
    }
    if not debug:
        return base

    return {
        **base,
        "provider_attempts_json": route_result.get("provider_attempts_json", []),
        "providers_called": route_result.get("providers_called", []),
        "providers_skipped": route_result.get("providers_skipped", []),
        "final_email_status": route_result.get("final_email_status", ""),
        "final_email_verification_source": route_result.get(
            "final_email_verification_source", ""
        ),
    }


def _build_domain_only_fallback_route_result(
    data_sources: dict[str, str],
    company_linkedin_url: str,
) -> dict[str, Any]:
    """Synthesize a route_result for domain_only mode showing what was tried.

    The domain_only cascade doesn't use ``route_enrichment`` (which produces
    the structured attempts list automatically for the per-person cascades).
    Instead it uses ``_enrich_domain`` (POST endpoint) or inline helpers
    (GET endpoint) that try Contacts DB and Blitz at the company level before
    falling back to per-DM lookups.

    Without this helper, domain_only responses with 0 contacts show
    ``provider_attempts=[]``, which looks like the system didn't try
    anything. That's misleading — we DID try Contacts DB and Blitz, we
    just couldn't surface it through the routing layer.

    This helper reconstructs the attempts list from the ``data_sources``
    signals (which ARE populated by the domain_only handlers) so the
    response accurately reflects what was attempted.

    Args:
        data_sources: The ``data_sources`` dict from the response. Must
            include ``company_linkedin`` and ``contacts`` keys.
        company_linkedin_url: The resolved company LinkedIn URL (empty
            string when not found).

    Returns:
        A synthetic route_result dict with ``mode``, ``source_path``,
        ``provider_attempts``, and ``no_email_reason`` populated to
        reflect the actual domain_only cascade attempts.
    """
    company_source = data_sources.get("company_linkedin", "")
    contacts_source = data_sources.get("contacts", "")

    attempts: list[str] = []

    # Company LinkedIn URL resolution: Contacts DB is always tried first.
    attempts.append("company_by_domain@contacts_db")
    # Blitz domain_to_linkedin is tried when Contacts DB missed or errored.
    # We can infer this: if company_source is "blitz" or "not_found", Contacts
    # DB didn't return a usable URL, so Blitz was attempted as the fallback.
    if company_source in ("blitz", "not_found"):
        attempts.append("domain_to_linkedin@blitz")

    # Decision-maker discovery.
    # Contacts DB company_contacts_enriched runs unconditionally (it doesn't
    # need a LinkedIn URL). Blitz waterfall_icp_search DOES need one.
    attempts.append("company_contacts_enriched@contacts_db")
    if company_linkedin_url:
        attempts.append("waterfall_icp_search@blitz")

    # Determine the most-specific no_email_reason.
    if not company_linkedin_url:
        no_email_reason = pipeline.NO_EMAIL_REASON_DOMAIN_ONLY_NO_LINKEDIN
        source_path = (
            "domain -> contacts_db.company_by_domain (no match) -> "
            "blitz.domain_to_linkedin (no match) -> no company LinkedIn URL -> "
            "cascade cannot proceed (Blitz waterfall requires LinkedIn URL)"
        )
    elif contacts_source == "not_found":
        no_email_reason = pipeline.NO_EMAIL_REASON_DOMAIN_ONLY_NO_CONTACTS
        source_path = (
            "domain -> company LinkedIn found -> "
            "contacts_db.company_contacts_enriched (no DMs) -> "
            "blitz.waterfall_icp_search (no DMs) -> no decision makers"
        )
    else:
        # DMs were found but none yielded an email — per-DM cascades ran
        # and would have populated last_route_result normally. This branch
        # is a defensive fallback and should rarely trigger.
        no_email_reason = ""
        source_path = "domain -> company found -> DMs found -> per-DM cascade ran"

    return {
        "mode": "domain_only",
        "source_path": source_path,
        "provider_attempts": attempts,
        "no_email_reason": no_email_reason,
        "provider_attempts_json": [],
        "providers_called": [],
        "providers_skipped": [],
    }


def _get_error_message_from_attempt(attempt: dict[str, Any]) -> str:
    """Generate a user-friendly error message from a provider attempt record."""
    provider = attempt.get("provider", "")
    error_type = attempt.get("error_type", "")

    # Map error types to user-friendly messages
    error_messages = {
        "insufficient_credits": f"{provider}: Insufficient credits. Please top up to continue.",
        "authentication_failed": f"{provider}: Authentication failed. Check API key.",
        "rate_limited": f"{provider}: Rate limited. Please try again later.",
        "service_unavailable": f"{provider}: Service temporarily unavailable. Please try again.",
    }

    return error_messages.get(error_type, f"{provider}: An error occurred.")


DATA_DIR = Path(__file__).parent.parent / "data"
UPLOAD_DIR = DATA_DIR / "uploads"
OUTPUT_DIR = DATA_DIR / "outputs"
DATA_DIR.mkdir(exist_ok=True)
UPLOAD_DIR.mkdir(exist_ok=True)
OUTPUT_DIR.mkdir(exist_ok=True)

# Upper bound on how many jobs the `file_ready` filter scans for on-disk output.
# output_exists is a per-job filesystem check (not a DB column), so the filter
# fetches candidates then keeps only those whose file is present; this caps that
# scan. Enrichment jobs are in the hundreds today — the cap is a backstop, and a
# log line fires if it's ever reached.
FILE_READY_SCAN_CAP = 2000

router = APIRouter(prefix="/api/enrichment", tags=["enrichment"])

# In-memory set of job_ids currently being actively processed
_active_jobs: set[str] = set()
# Per-job asyncio Event to wake SSE consumers
_job_signals: dict[str, asyncio.Event] = {}
# Set of jobs that have been cancelled by user
_cancelled_jobs: set[str] = set()
# Per-job dedupe_by_domain flag (memoized) — gates domain-checkpoint WRITES
_JOB_DEDUPE_CACHE: dict[str, bool] = {}


def _forward_compat_kwargs(fn, **wanted) -> dict[str, Any]:
    """Return only the kwargs the installed ``fn`` signature accepts.

    Bridges the staged rollout of ``exact_titles`` / ``include_phone`` /
    ``phone_for_all``: routes.py threads these request fields into the
    pipeline / list_builder entry points, whose signatures gain the
    same-named keyword params in a parallel change. Filtering here keeps
    both trees working — pre-merge the extras are dropped (callee defaults
    preserve behavior), post-merge they pass straight through. Remove this
    helper once the callee params are on master.
    """
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return {}
    if any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()):
        return dict(wanted)
    return {key: value for key, value in wanted.items() if key in params}


# ---------------------------------------------------------------------------
# Enrichment concurrency & HTTP-client hardening (2026-07-28)
#
# The /enrich hot path previously had NO process-global bound on concurrent
# cascades: every request built its own per-request semaphores AND two fresh
# httpx.AsyncClient()s with no connection limits, so aggregate fan-in scaled
# linearly with request count — the OOM driver under the 2026-07-27 AWS flood.
#
# _ENRICH_SEMAPHORE caps concurrent in-flight cascades PER WORKER. With N
# gunicorn workers the effective app-wide ceiling is N x ENRICH_MAX_CONCURRENT.
# Requests that cannot acquire within ENRICH_QUEUE_TIMEOUT get a fast 429
# (cheap) instead of piling up in memory. Both are env-tunable (no redeploy).
#
# The shared cascade httpx clients (Limits + Timeout, mirroring the batch path
# at pipeline.py ~L2902) are reused across requests — caps connection memory
# and kills per-request TLS/pool churn. They are NOT closed per-request.
ENRICH_MAX_CONCURRENT = int(os.getenv("ENRICH_MAX_CONCURRENT", "16"))
ENRICH_QUEUE_TIMEOUT = env_float("ENRICH_QUEUE_TIMEOUT", "5.0")
_ENRICH_SEMAPHORE = asyncio.Semaphore(ENRICH_MAX_CONCURRENT)

_ENRICH_HTTP_LIMITS = httpx.Limits(
    max_keepalive_connections=20,
    max_connections=100,
    keepalive_expiry=30.0,
)
_ENRICH_HTTP_TIMEOUT = httpx.Timeout(30.0, connect=10.0)
_shared_blitz_http: Optional[httpx.AsyncClient] = None
_shared_contacts_http: Optional[httpx.AsyncClient] = None


def _get_blitz_http() -> httpx.AsyncClient:
    """Lazy shared cascade client (one per worker). Do NOT close per-request."""
    global _shared_blitz_http
    if _shared_blitz_http is None:
        _shared_blitz_http = httpx.AsyncClient(
            limits=_ENRICH_HTTP_LIMITS, timeout=_ENRICH_HTTP_TIMEOUT
        )
    return _shared_blitz_http


def _get_contacts_http() -> httpx.AsyncClient:
    """Lazy shared cascade client (one per worker). Do NOT close per-request."""
    global _shared_contacts_http
    if _shared_contacts_http is None:
        _shared_contacts_http = httpx.AsyncClient(
            limits=_ENRICH_HTTP_LIMITS, timeout=_ENRICH_HTTP_TIMEOUT
        )
    return _shared_contacts_http


async def _acquire_enrich_slot() -> None:
    """Acquire a global cascade slot, or fail fast with HTTP 429 if saturated.

    Raises HTTPException(429, Retry-After) on timeout so the client backs off
    instead of the request piling up in worker memory.
    """
    try:
        await asyncio.wait_for(_ENRICH_SEMAPHORE.acquire(), ENRICH_QUEUE_TIMEOUT)
    except asyncio.TimeoutError:
        raise HTTPException(
            status_code=429,
            detail="Enrichment API at capacity, please retry shortly.",
            headers={"Retry-After": "3"},
        )


# ---------------------------------------------------------------------------
# /enrich response cache (2026-07-28)
#
# Measured on live traffic: ~60% of /enrich requests are repeat queries for the
# same domain within 5 minutes. This short-TTL cache serves those instantly,
# skipping the whole cascade (contacts_db -> blitz -> mailtester -> sync). Cache
# HITS also bypass the concurrency semaphore entirely (so they never 429 and
# consume no slot). Net effect at the current rate: ~60% fewer provider calls.
# Gated by ENRICH_RESPONSE_CACHE (default on); TTL/maxsize env-tunable. Bypassed
# when debug=True. GET path only (that is 100% of Clay's traffic).
ENRICH_RESPONSE_CACHE = os.getenv("ENRICH_RESPONSE_CACHE", "true").lower() in ("1", "true", "yes", "on")
ENRICH_CACHE_TTL = env_float("ENRICH_CACHE_TTL", "300")
ENRICH_CACHE_MAX = int(os.getenv("ENRICH_CACHE_MAX", "10000"))
_enrich_response_cache: dict[str, tuple[float, Any]] = {}


def _enrich_cache_key(req: Any) -> str:
    """Stable cache key from the request fields that affect the result.

    Domain is scheme/slash-normalized so `http://x.com/` and `x.com` share an
    entry. Uses getattr defensively so an unexpected request shape can never
    500 the endpoint (worst case: a cache miss).
    """
    dom = (getattr(req, "domain", None) or "").strip().lower()
    for pref in ("https://", "http://"):
        if dom.startswith(pref):
            dom = dom[len(pref):]
    dom = dom.strip("/")
    sp = getattr(req, "selected_providers", None) or []
    sp = ",".join(sorted(sp))
    titles = getattr(req, "titles", None)
    if isinstance(titles, (list, tuple)):
        titles = ",".join(str(t) for t in titles)
    else:
        titles = str(titles or "")
    cascade = getattr(req, "cascade", None)
    cascade = json.dumps(cascade, sort_keys=True, default=str) if cascade else ""
    return "|".join((
        "v1",
        dom,
        (getattr(req, "full_name", None) or "").strip().lower(),
        (getattr(req, "first_name", None) or "").strip().lower(),
        (getattr(req, "last_name", None) or "").strip().lower(),
        (getattr(req, "linkedin_url", None) or "").strip(),
        (getattr(req, "company_linkedin_url", None) or "").strip(),
        getattr(req, "force_provider", None) or "",
        sp,
        str(getattr(req, "max_results", None)),
        titles,
        getattr(req, "source", None) or "",
        cascade,
    ))


def _enrich_cache_get(key: str) -> Optional[Any]:
    """Return a cached response if present and unexpired, else None."""
    if not ENRICH_RESPONSE_CACHE:
        return None
    entry = _enrich_response_cache.get(key)
    if entry is None:
        return None
    expiry, value = entry
    if expiry > time.monotonic():
        return value
    _enrich_response_cache.pop(key, None)
    return None


def _enrich_cache_set(key: str, value: Any) -> None:
    """Store a response with a TTL; evict the soonest-expiring entry when full."""
    if not ENRICH_RESPONSE_CACHE:
        return
    if len(_enrich_response_cache) >= ENRICH_CACHE_MAX:
        try:
            oldest = min(_enrich_response_cache, key=lambda k: _enrich_response_cache[k][0])
            _enrich_response_cache.pop(oldest, None)
        except ValueError:
            pass
    _enrich_response_cache[key] = (time.monotonic() + ENRICH_CACHE_TTL, value)


# Hit/miss counters for the response cache (per-worker). Mutated via helpers so
# no `global` declaration is needed; increments are single statements with no
# await -> safe under concurrency within one worker's event loop. Logged every
# 100 lookups so all 4 workers aggregate in journald for live hit-rate reading.
_ENRICH_CACHE_STATS: dict[str, int] = {"hits": 0, "misses": 0}


def _enrich_cache_record_hit() -> None:
    _ENRICH_CACHE_STATS["hits"] += 1
    _enrich_cache_maybe_log()


def _enrich_cache_record_miss() -> None:
    _ENRICH_CACHE_STATS["misses"] += 1
    _enrich_cache_maybe_log()


def _enrich_cache_maybe_log() -> None:
    s = _ENRICH_CACHE_STATS
    lookups = s["hits"] + s["misses"]
    if lookups > 0 and lookups % 100 == 0:
        logger.info(
            "enrich_cache: hits=%d misses=%d hit_rate=%.1f%% size=%d",
            s["hits"], s["misses"], 100.0 * s["hits"] / lookups,
            len(_enrich_response_cache),
        )


# ---------------------------------------------------------------------------
# JSON Response Freeze (Option C Phase 3, 2026-07-07)
#
# These 6 fields are populated internally by Phase 2's cascade collector
# wiring but must NOT appear in the JSON API response. External consumers
# (Clay, Zapier, custom scripts) must see byte-for-byte identical JSON
# before and after Phase 2.
#
# CSV downloads intentionally include these fields (separate code path).
#
# See: docs/RESPONSE_SHAPE_BASELINE_2026-07-07.md for the full allowlist.
# ---------------------------------------------------------------------------

# Row-level fields that get stripped from contact objects in JSON responses.
# NOTE: routing.provider_errors is a DIFFERENT concept (built by
# _build_routing_response at the routing-block level) and is NOT stripped.
_ROW_LEVEL_INTERNAL_FIELDS: frozenset[str] = frozenset({
    "company_name",
    "company_industry",
    "company_employee_count",
    "dm_job_level",
    "dm_job_function",
    "provider_errors",  # row-level only; routing.provider_errors stays
})


def _strip_internal_fields_from_response(response: Any) -> Any:
    """
    Remove the 6 internal-only fields from contact objects in the response.

    Applies to:
    - response["contacts"][*]  (the contact object list)

    Does NOT touch:
    - response["routing"]["provider_errors"]  (different concept, different location)
    - Top-level keys, data_sources, sync_to_contacts_db
    - CSV column data (CSV is generated separately, not from this response)

    Idempotent: running twice == running once. O(n) over contacts list.
    Returns the response unchanged if it's not a dict or has no contacts list.
    """
    if not isinstance(response, dict):
        return response

    # Shallow copy so we don't mutate the caller's dict.
    response = dict(response)

    contacts = response.get("contacts")
    if isinstance(contacts, list):
        response["contacts"] = [
            {
                k: v
                for k, v in c.items()
                if k not in _ROW_LEVEL_INTERNAL_FIELDS
            }
            if isinstance(c, dict)
            else c
            for c in contacts
        ]

    return response


# ---------------------------------------------------------------------------
# SEG (Secure Email Gateway) classification — response hydration
#
# Domain-level MX classification surfaced as TOP-LEVEL response keys
# (`seg_classification`, `seg_provider`) on the single-domain enrich
# endpoints. Flag-gated by ENABLE_SEG_CLASSIFICATION (default off): when the
# flag is off the keys are ABSENT, not null — the JSON Response Freeze
# contract (docs/RESPONSE_SHAPE_BASELINE_2026-07-07.md) promises external
# consumers byte-for-byte identical JSON while the feature is dark, and
# absent keys keep that promise exactly. When the flag is ON but the domain
# could not be classified, both keys are present with "" (blank) values so
# consumers can distinguish "feature off" from "no verdict" without a probe.
#
# NEVER placed inside contacts[*] — `_strip_internal_fields_from_response`
# pins the per-contact shape and the freeze tests assert it; top-level keys
# pass through untouched.
# ---------------------------------------------------------------------------


async def _seg_fields_for_domain(domain: str) -> dict[str, str]:
    """Classify one domain and return the top-level seg response keys.

    Returns {} when the flag is off or the domain is empty/absent (keys
    absent from the response), else {"seg_classification": ..., "seg_provider": ...}
    with "" values for an unclassifiable domain. Defensive try/except only —
    ``seg.classify_domains`` never raises by contract; this guards a future
    regression from ever blocking an enrichment response.
    """
    if not domain:
        return {}
    if not seg.is_seg_enabled():
        return {}
    try:
        seg_map = await seg.classify_domains([domain])
        seg_entry = seg_map.get(seg.normalize_seg_key(domain), {})
    except Exception:
        seg_entry = {}
    return {
        "seg_classification": str(seg_entry.get("seg_classification", "") or ""),
        "seg_provider": str(seg_entry.get("seg_provider", "") or ""),
    }


async def _hydrate_people_with_seg(people: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Hydrate /search/employees people rows with per-person seg fields.

    The contacts-DB people payload carries no domain column, so the domain is
    derived from the person's best email (``email.split('@')[-1]``); people
    without an email-domain get "" fields rather than being dropped. One
    batched ``classify_domains`` call covers the whole page.

    Returns NEW person dicts (immutability — the caller's list from the
    contacts API is never mutated). People rows that are not dicts pass
    through unchanged. When the flag is off, the input list is returned as-is.
    """
    if not people or not seg.is_seg_enabled():
        return people

    # Derive per-person domains (first-seen order, deduped). The people
    # payload has no domain column today, so the domain comes from the
    # person's best email; an explicit `domain` field is preferred if the
    # contacts API ever adds one. normalize_seg_key is applied to the
    # DERIVED domain — never to a full address (stage-1 hygiene rejects
    # emails outright).
    person_domains: list[Optional[str]] = []
    unique_domains: list[str] = []
    seen: set[str] = set()
    for person in people:
        if not isinstance(person, dict):
            person_domains.append(None)
            continue
        explicit = str(person.get("domain") or "").strip()
        email = str(person.get("email") or "").strip()
        raw_domain = explicit or (email.rsplit("@", 1)[-1] if "@" in email else "")
        domain = seg.normalize_seg_key(raw_domain) if raw_domain else ""
        person_domains.append(domain or None)
        if domain and domain not in seen:
            seen.add(domain)
            unique_domains.append(domain)

    # Cap guard: the request model caps limit at 200 (the platform UI uses
    # <=100), so >500 unique domains on a page cannot occur in practice;
    # skip classification entirely rather than chunk if it ever does.
    seg_map: dict[str, dict] = {}
    if unique_domains and len(unique_domains) <= 500:
        try:
            seg_map = await seg.classify_domains(unique_domains)
        except Exception:
            seg_map = {}

    # Every dict row gets the keys — a person without a derivable domain
    # gets blanks — so the row shape is uniform across the page.
    hydrated: list[dict[str, Any]] = []
    for person, domain in zip(people, person_domains):
        if not isinstance(person, dict):
            hydrated.append(person)
            continue
        entry = seg_map.get(domain, {}) if domain else {}
        hydrated.append({
            **person,
            "seg_classification": str(entry.get("seg_classification", "") or ""),
            "seg_provider": str(entry.get("seg_provider", "") or ""),
        })
    return hydrated


# ---------------------------------------------------------------------------
# Enrichment Providers
# ---------------------------------------------------------------------------

@router.get("/providers")
async def get_enrichment_providers(
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    Return list of currently enabled enrichment providers.

    Used by frontend to dynamically render the data sources list
    without needing to update HTML when providers change.

    Returns:
        {"providers": ["contacts_db", "blitz", "better_enrich"]}
    """
    return {"providers": providers.get_enabled_providers()}


# ---------------------------------------------------------------------------
# Website-scrape sync status (Phase 3 UI "data as of" + freshness flag)
# ---------------------------------------------------------------------------

_WEBSITE_SCRAPE_FRESH_HOURS = 48.0


def _website_scrape_status_payload(store: Any) -> dict[str, Any]:
    """Build the /website-scrape/status response from the sync state store.

    Pure read — safe to call with any SyncStateStore (tests pass a temp one).
    """
    from datetime import datetime, timezone

    watermark = store.get_watermark()
    state = store.get_state()
    last_run_at = state.get("last_run_at")

    synced_within_hours = False
    if watermark:
        try:
            # last_run_at is SQLite datetime('now') → 'YYYY-MM-DD HH:MM:SS' UTC
            dt = datetime.strptime(str(last_run_at), "%Y-%m-%d %H:%M:%S").replace(
                tzinfo=timezone.utc
            )
            age_h = (datetime.now(timezone.utc) - dt).total_seconds() / 3600.0
            synced_within_hours = age_h <= _WEBSITE_SCRAPE_FRESH_HOURS
        except (TypeError, ValueError):
            synced_within_hours = False

    return {
        "enabled": os.getenv("WEBSITE_SCRAPE_SYNC_ENABLED", "false").lower() == "true",
        "source_tag": "website_scrape",
        "watermark": (
            {"completed_at": watermark[0], "row_id": watermark[1]} if watermark else None
        ),
        "last_run": {
            "at": last_run_at,
            "status": state.get("last_run_status"),
            "rows_pulled": state.get("rows_pulled", 0),
            "rows_pushed": state.get("rows_pushed", 0),
            "skipped_junk": state.get("skipped_junk", 0),
            "errors": state.get("errors", 0),
        },
        "fresh_hours": _WEBSITE_SCRAPE_FRESH_HOURS,
        "synced_within_hours": synced_within_hours,
    }


@router.get("/website-scrape/status")
async def website_scrape_status(
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """Website-scrape nightly-sync status — powers the Flow 1 'Website data
    only' toggle's 'data as of' display and freshness warning."""
    from . import website_scrape_sync as wss

    try:
        store = wss.open_state_store()
        return _website_scrape_status_payload(store)
    except Exception as exc:  # noqa: BLE001 — degrade gracefully in the UI
        logger.warning("website-scrape status read failed: %s", exc)
        return {
            "enabled": os.getenv("WEBSITE_SCRAPE_SYNC_ENABLED", "false").lower() == "true",
            "source_tag": "website_scrape",
            "watermark": None,
            "last_run": None,
            "fresh_hours": _WEBSITE_SCRAPE_FRESH_HOURS,
            "synced_within_hours": False,
        }


# ---------------------------------------------------------------------------
# In-API documentation (mirror of docs/LIST_BUILDING_API_2026-07-05.md)
# ---------------------------------------------------------------------------

# Explicit cascade-order truth for /flows/help (PR-0.2, 2026-11-11). The
# ORDER + per-tier copy mirror the executors (pipeline.py / list_builder.py);
# each tier's live enabled/disabled status is derived from
# providers.get_enabled_providers() so env kill switches (e.g.
# ENABLE_BETTER_ENRICH=false in prod) are reflected without a second
# hand-maintained enable list. Evaluated at import time — equivalent to
# request-time because env flips require a service restart, which re-imports.
_HELP_CASCADE_TIERS: list[tuple[str, str, str]] = [
    ("contacts_db", "75 RPS", "Internal PostgreSQL DB, always first, free"),
    ("smartprospect", "shared cross-process RPM (SMARTPROSPECT_RATE_LIMIT_RPM; account cap 2000/min)", "SmartLead Find Emails — self-verifying person-email finder, batch up to 10. Gates on firstName+lastName+domain."),
    ("quickenrich", f"{int(quickenrich_client._RATE_LIMIT_RPM)}/{int(quickenrich_client._DATASET_RATE_LIMIT_RPM)} RPM (two shared lanes: person-search / dataset-search; global plan cap shared by both)", "QuickEnrich — person email via employee-search + domain decision-makers via dataset-search (tier since 2026-10-10)."),
    ("leadocean", "150 RPS shared cross-process (LEADOCEAN_RATE_LIMIT_RPS; plan 200 account-wide)", "LeadOcean (tier since 2026-11-06) — work email + personal fallback by LinkedIn URL; domain→people discovery as the terminal discovery tier."),
    ("getleads", "batch 100 (plan ~10k/min, fair-use metered)", "Verified DM emails + bonus phones; from-linkedin fallback in the LinkedIn arm; decision-makers domain fallback when the whole arm misses."),
    ("blitz", "50 RPS per endpoint (per-lane caps BLITZ_RPS family; FUP 15M records/mo)", "LinkedIn-based enrichment with title waterfall. Billing: search bills per returned result; email/phone bill per call; person/domain-to-linkedin success-only."),
    ("moltsets", "30 RPM shared cross-process (MOLTSETS_RATE_LIMIT_RPM; fair-use windows 15k/5h + 75k/wk)", "MoltSets (tier since 2026-10-14) — best person email incl. personal fallback; person misses negative-cached 14d."),
    ("better_enrich", "10/5 RPS", "Person email + company-email fallback — code-present; env kill switch ENABLE_BETTER_ENRICH (off in prod since the 2026-09-29 credit incident; global kill switch beats force_provider/selected_providers)."),
    ("wizleads", "10 RPS", "Catch-all verified email enrichment (terminal tier)."),
    ("prospeo", "n/a", "DISABLED end-to-end — code present, never called."),
]


def _cascade_help_table() -> list[dict[str, str]]:
    """Build the /flows/help cascade rows with live enabled/disabled status.

    Uses providers.is_provider_enabled() per tier — NOT
    get_enabled_providers(), which ignores the per-provider env kill
    switches (ENABLE_BETTER_ENRICH etc.) that prod relies on.
    """
    return [
        {
            "name": name,
            "rate": rate,
            "role": role,
            "status": "enabled" if providers.is_provider_enabled(name) else "disabled",
        }
        for name, rate, role in _HELP_CASCADE_TIERS
    ]



_LIST_BUILDING_HELP_PAYLOAD: dict[str, Any] = {
    "generated_at": "2026-07-05",
    "document_version": "1.0",
    "base_url": "https://listbuilding.eagleinfoservice.com",
    "local_backend": "http://localhost:8765",
    "markdown_file": "docs/LIST_BUILDING_API_2026-07-05.md",
    "auth": {
        "credentials": [
            {
                "type": "JWT bearer",
                "header": "Authorization: Bearer <token>",
                "obtained_from": "POST /api/auth/login",
                "expiry": "7 days",
                "accepted_on": "all endpoints",
            },
            {
                "type": "API key",
                "header": "X-API-Key: <key>  OR  Authorization: Bearer <key>",
                "obtained_from": "POST /api/api-keys",
                "expiry": "does not expire until revoked",
                "accepted_on": "all /api/enrichment/* endpoints except GET /jobs/{job_id}/stream (SSE — JWT only; poll GET /jobs/{job_id} instead)",
            },
        ],
        "note": "Since 2026-09-07 every /api/enrichment/* endpoint accepts JWT Bearer OR X-API-Key, except the SSE stream (GET /jobs/{job_id}/stream), which stays JWT-only — API-key clients poll GET /jobs/{job_id}. API keys are created/revoked with a JWT at POST /api/api-keys (a key cannot mint keys); phone enrichment is a separate JWT-only surface.",
    },
    "providers": {
        # Live truth (PR-0.2, 2026-11-11): membership/status is computed from
        # providers.get_enabled_providers() at request time; the ORDER and
        # per-tier copy are the explicit cascade truth mirroring the executors
        # (pipeline.py / list_builder.py). No second hand-maintained enable
        # list — env kill switches (e.g. ENABLE_BETTER_ENRICH=false in prod)
        # are reflected automatically. Previously this table omitted leadocean
        # and moltsets and carried a stale better_enrich label.
        "cascade_order": _cascade_help_table(),
        "cascade_behavior": "Stop on first provider that returns a usable contact. Later providers are skipped for that row.",
        "cascade_arms": "order above = person arm (name+domain) · linkedin_url arm: contacts_db -> quickenrich -> leadocean -> getleads -> blitz -> moltsets · domain-only DM discovery arm: contacts_db -> quickenrich(dataset-search) -> blitz(waterfall) -> getleads(decision-makers fallback) -> leadocean(domain->people, terminal)",
        "title_tiers_default": {
            "tier_1": ["Owner", "CEO", "Founder", "Co-Founder", "President"],
            "tier_2": ["CMO", "CTO", "COO", "VP-level"],
            "tier_3": ["Director of Marketing", "Director of Sales", "Head of Marketing"],
        },
        "domain_normalization": "Raw URLs like https://mesterh-service.de/?utm_source=gmb are normalized to mesterh-service.de before any provider call.",
        "email_verification": "Contacts DB emails run through MailTester (validation.hyperke.org). Invalid emails are marked and cascade continues.",
    },
    "endpoints": [
        {
            "method": "GET",
            "path": "/api/enrichment/flows/help",
            "auth": "none",
            "summary": "This documentation as JSON.",
            "response_shape": "{ generated_at, base_url, auth, providers, endpoints[], examples, errors }",
        },
        {
            "method": "GET",
            "path": "/api/enrichment/website-scrape/status",
            "auth": "jwt or api key",
            "summary": "Website-scrape nightly-sync freshness (watermark, last run, synced_within_hours).",
            "response_shape": '{"enabled","source_tag","watermark","last_run","fresh_hours","synced_within_hours"}',
        },
        {
            "method": "GET",
            "path": "/api/enrichment/providers",
            "auth": "jwt or api key",
            "summary": "List currently enabled providers.",
            "response_shape": '{"providers": ["contacts_db","blitz","smartprospect","wizleads","getleads","quickenrich"]}',
            "note": "Membership only — the response order is NOT the cascade order; see providers.cascade_order above.",
        },
        {
            "method": "GET",
            "path": "/api/enrichment/default-cascade",
            "auth": "none",
            "summary": "Default 3-tier title cascade used by Blitz.",
            "response_shape": '{"cascade": [{include_title, exclude_title, location, include_headline_search}, ...]}',
        },
        {
            "method": "GET",
            "path": "/api/enrichment/search/options",
            "auth": "jwt or api key",
            "summary": "Industries, employee ranges, company types, countries, job levels/functions, sales regions.",
        },
        {
            "method": "GET",
            "path": "/api/enrichment/stats/sources",
            "auth": "jwt or api key",
            "summary": "Email-source aggregation (admin sees all, users see own).",
            "query_params": [
                {"name": "start_date", "type": "ISO date", "required": "no"},
                {"name": "end_date", "type": "ISO date", "required": "no"},
            ],
        },
        {
            "method": "GET",
            "path": "/api/enrichment/enrich/{domain}",
            "auth": "jwt or api key",
            "summary": "Quick single-domain lookup with cascade.",
            "query_params": [
                {"name": "max_results", "type": "int", "default": "5"},
                {"name": "cascade_json", "type": "string (URL-encoded JSON)", "required": "no"},
                {"name": "force_provider", "type": "string", "required": "no", "values": ["contacts_db", "smartprospect", "quickenrich", "getleads", "blitz", "wizleads", "better_enrich"]},
            ],
        },
        {
            "method": "GET",
            "path": "/api/enrichment/enrich",
            "auth": "jwt or api key",
            "summary": "Unified single lookup (GET form). Same params as POST below, plus debug=bool.",
        },
        {
            "method": "POST",
            "path": "/api/enrichment/enrich",
            "auth": "jwt or api key",
            "summary": "Unified single lookup with provider cascade + sync to Contacts DB. Auto-detects mode: domain_only / linkedin_only / enhanced.",
            "body_fields": [
                {"name": "domain", "type": "string", "required": "one of domain|linkedin_url"},
                {"name": "linkedin_url", "type": "string", "required": "one of domain|linkedin_url"},
                {"name": "full_name", "type": "string"},
                {"name": "first_name", "type": "string", "notes": "use with last_name"},
                {"name": "last_name", "type": "string", "notes": "use with first_name"},
                {"name": "phone", "type": "string"},
                {"name": "company_name", "type": "string"},
                {"name": "existing_email", "type": "string"},
                {"name": "max_results", "type": "int", "default": "5", "range": "1-10"},
                {"name": "titles", "type": "string", "notes": "comma-separated, e.g. 'CEO,CTO', max 50"},
                {"name": "cascade", "type": "array<dict>", "notes": "advanced — overrides titles"},
                {"name": "force_provider", "type": "string", "values": ["contacts_db", "smartprospect", "quickenrich", "getleads", "blitz", "wizleads", "better_enrich"]},
            ],
            "query_params": [{"name": "debug", "type": "bool", "default": "false", "notes": "adds routing block"}],
            "modes": {
                "domain_only": "domain only — full cascade, all decision makers",
                "linkedin_only": "linkedin_url only — specific person via cascade",
                "enhanced": "domain + full_name/linkedin_url — specific person only; 0 results if not found",
            },
        },
        {
            "method": "POST",
            "path": "/api/enrichment/quickenrich",
            "auth": "jwt or api key",
            "summary": "QuickEnrich-only fast path (added 2026-10-13; GET + POST): unified /enrich executor with force_provider=quickenrich — internal contacts_db NOT consulted, every result fresh from QE (QE-verified). Normalized contacts + contacts_writer sync. POST: single lookup or batch of <=25 domains (standard envelope). GET: query params + FLAT Clay-friendly output (emails array, primary object) for spreadsheet/Clay column mapping.",
            "body_fields": [
                {"name": "domain", "type": "string", "required": "exactly one of domain|linkedin_url|domains"},
                {"name": "linkedin_url", "type": "string", "required": "exactly one of domain|linkedin_url|domains"},
                {"name": "domains", "type": "array<string>", "notes": "batch mode — deduplicated, max 25 (QUICKENRICH_ENDPOINT_MAX_DOMAINS); cannot combine with domain/linkedin_url"},
                {"name": "full_name", "type": "string", "notes": "with domain only — specific person"},
                {"name": "titles", "type": "string", "notes": "comma-separated DM titles (domain mode); default cascade tiers apply; local strict-title gate filters results"},
                {"name": "max_results", "type": "int", "default": "5"},
                {"name": "validate_emails", "type": "bool", "default": "false", "notes": "MailTester on every email; non-accepted codes dropped, 'ko' also marked invalid in the Contacts DB; fails open on validator outage"},
            ],
            "response_shape": 'single: /enrich envelope {contacts, contact_count, data_sources, routing, sync_to_contacts_db} + optional validation block · batch: {success, batch:{total,succeeded,failed,contacts_found}, results:[per-domain envelope | {domain,error,error_status}]}',
            "concurrency": "batch fan-out bounded at QUICKENRICH_BATCH_CONCURRENCY=5 concurrent domains",
            "errors": [
                "503 — QuickEnrich disabled (kill switch) or missing API key.",
                "400 — 'domains' combined with 'domain'/'linkedin_url'; 'full_name' without 'domain'; no input.",
                "422 — batch larger than 25 domains.",
            ],
        },
        {
            "method": "POST",
            "path": "/api/enrichment/upload",
            "auth": "jwt or api key",
            "summary": "Upload CSV, returns upload_id + column preview.",
            "content_type": "multipart/form-data",
            "form_field": "file (must end in .csv)",
            "response_shape": '{"upload_id","columns","preview","row_count","filename"}',
        },
        {
            "method": "POST",
            "path": "/api/enrichment/jobs",
            "auth": "jwt or api key",
            "summary": "Start basic enrichment job (legacy — prefer /flows/domain-enrich).",
            "body_fields": [
                {"name": "upload_id", "type": "string", "required": True},
                {"name": "domain_col", "type": "string", "required": True},
                {"name": "name_col", "type": "string"},
                {"name": "first_name_col", "type": "string"},
                {"name": "last_name_col", "type": "string"},
                {"name": "linkedin_url_col", "type": "string"},
                {"name": "phone_col", "type": "string"},
                {"name": "company_name_col", "type": "string"},
                {"name": "existing_email_col", "type": "string"},
                {"name": "cascade", "type": "array<dict>"},
                {"name": "max_results", "type": "int", "default": "5"},
                {"name": "force_provider", "type": "string"},
                {"name": "validate_email", "type": "bool", "default": "true"},
            ],
            "response_shape": '{"job_id","total"}',
        },
        {
            "method": "GET",
            "path": "/api/enrichment/jobs",
            "auth": "jwt or api key",
            "summary": "List my jobs (admin sees all).",
            "response_shape": '{"jobs": [{job_id, status, total, processed, emails_found, ...}]}',
        },
        {
            "method": "GET",
            "path": "/api/enrichment/jobs/{job_id}",
            "auth": "jwt or api key",
            "summary": "Job status + config.",
            "status_values": ["queued", "running", "done", "failed", "cancelled", "partial", "abandoned"],
        },
        {
            "method": "GET",
            "path": "/api/enrichment/jobs/{job_id}/stream",
            "auth": "jwt only",
            "summary": "SSE progress stream with replay; closes on terminal status. API-key clients: poll GET /jobs/{job_id} instead.",
            "content_type": "text/event-stream",
        },
        {
            "method": "GET",
            "path": "/api/enrichment/jobs/{job_id}/download",
            "auth": "jwt or api key",
            "summary": "Full enriched CSV (works for completed/failed/partial).",
            "content_type": "text/csv",
        },
        {
            "method": "GET",
            "path": "/api/enrichment/jobs/{job_id}/partial-download",
            "auth": "jwt or api key",
            "summary": "Whatever has been written so far for running jobs.",
            "content_type": "text/csv",
        },
        {
            "method": "POST",
            "path": "/api/enrichment/jobs/{job_id}/restart",
            "auth": "jwt or api key",
            "summary": "Restart failed/abandoned job. Re-reads original CSV, skips processed rows, dedupes.",
            "response_shape": '{"job_id","total","restarted_from","deduped_count"}',
        },
        {
            "method": "POST",
            "path": "/api/enrichment/jobs/{job_id}/cancel",
            "auth": "jwt or api key",
            "summary": "Cancel running/queued job. Partial results remain downloadable.",
            "response_shape": '{"job_id","status":"cancelled","message"}',
        },
        {
            "method": "POST",
            "path": "/api/enrichment/flows/domain-enrich",
            "auth": "jwt or api key",
            "summary": "FLOW 1 (recommended): domains → generic emails + decision makers, with provider selection, fuzzy titles, dedupe.",
            "body_fields": [
                {"name": "upload_id", "type": "string", "required": True},
                {"name": "domain_col", "type": "string", "required": True},
                {"name": "name_col", "type": "string"},
                {"name": "first_name_col", "type": "string"},
                {"name": "last_name_col", "type": "string"},
                {"name": "linkedin_url_col", "type": "string"},
                {"name": "phone_col", "type": "string"},
                {"name": "company_name_col", "type": "string"},
                {"name": "existing_email_col", "type": "string"},
                {"name": "max_results", "type": "int", "default": "5"},
                {"name": "providers", "type": "array<string>", "values": ["blitz", "wizleads", "better_enrich"], "notes": "contacts_db always runs first and cannot be disabled"},
                {"name": "titles", "type": "string", "notes": "comma-separated fuzzy titles, max 50, e.g. 'dentist,orthodontist,dmd'"},
                {"name": "normalize_domains", "type": "bool", "default": "true"},
                {"name": "dedupe_by_domain", "type": "bool", "default": "true"},
            ],
            "response_shape": '{"job_id","total"}',
            "concurrency": "25 domains in parallel",
            "errors": [
                "404 — Upload not found.",
                "400 — Column '<name>' not found in CSV.",
                "400 — Titles cannot be empty",
                "400 — Maximum 50 titles allowed.",
                "400 — Invalid providers: [...].",
            ],
        },
        {
            "method": "POST",
            "path": "/api/enrichment/search/companies",
            "auth": "jwt or api key",
            "summary": "FLOW 2: search companies by criteria (returns matches only).",
            "body_fields": [
                {"name": "name", "type": "string"},
                {"name": "industry", "type": "array<string>"},
                {"name": "employee_range", "type": "array<string>", "examples": ["11-50", "51-200"]},
                {"name": "company_type", "type": "array<string>", "examples": ["Privately Held", "Public Company"]},
                {"name": "country_code", "type": "string", "format": "ISO 3166-1 alpha-2"},
                {"name": "limit", "type": "int", "default": "100"},
                {"name": "offset", "type": "int", "default": "0"},
            ],
            "response_shape": '{"count","total","results":[{domain, linkedin_url, name}]}',
        },
        {
            "method": "POST",
            "path": "/api/enrichment/search/companies/enrich",
            "auth": "jwt or api key",
            "summary": "FLOW 2 legacy: search + start enrichment job in one call.",
            "extra_fields": [
                {"name": "max_decision_makers", "type": "int", "default": "5"},
                {"name": "include_generic_emails", "type": "bool", "default": "true"},
            ],
            "response_shape": '{"job_id","total","companies_found"}',
        },
        {
            "method": "POST",
            "path": "/api/enrichment/search/employees",
            "auth": "jwt or api key",
            "summary": "Find People: search the internal contacts DB by role/function/geo/industry (free, index-backed).",
            "body_fields": [
                {"name": "seniority", "type": "array<string>", "examples": ["C-Team", "VP", "Director", "Manager"]},
                {"name": "function", "type": "array<string>", "examples": ["Sales", "Marketing", "Engineering"]},
                {"name": "geo_country", "type": "array<string>", "examples": ["United States", "United Kingdom"]},
                {"name": "industry", "type": "array<string>"},
                {"name": "title_keywords", "type": "string"},
                {"name": "name_contains", "type": "string"},
                {"name": "has_email", "type": "bool"},
                {"name": "universe", "type": "string", "examples": ["local_business", "b2b_agency", "saas", "ecom"], "note": "one of the 4 lead-universe values; anything else is 422"},
                {"name": "limit", "type": "int", "default": "50"},
                {"name": "offset", "type": "int", "default": "0"},
            ],
            "response_shape": '{"total","limit","offset","people":[{person_id, full_name, headline, seniority, company_name, email, lead_universe, ...}],"flow":"people_search"}',
        },
        {
            "method": "POST",
            "path": "/api/enrichment/by-linkedin-v2",
            "auth": "jwt or api key",
            "summary": "FLOW 3 (recommended): unified LinkedIn enrichment for personal AND/OR company URLs.",
            "body_fields": [
                {"name": "upload_id", "type": "string", "required": True},
                {"name": "personal_linkedin_col", "type": "string", "notes": "column with linkedin.com/in/..."},
                {"name": "company_linkedin_col", "type": "string", "notes": "column with linkedin.com/company/..."},
                {"name": "max_dms", "type": "int", "default": "5"},
                {"name": "include_company", "type": "bool", "default": "true"},
            ],
            "constraint": "At least one of personal_linkedin_col or company_linkedin_col must be supplied and must exist in the CSV.",
            "response_shape": '{"job_id","total","flow":"linkedin_v2_enrichment"}',
        },
        {
            "method": "POST",
            "path": "/api/enrichment/by-linkedin",
            "auth": "jwt or api key",
            "summary": "FLOW 3 legacy: personal LinkedIn URLs only.",
            "body_fields": [
                {"name": "upload_id", "type": "string", "required": True},
                {"name": "linkedin_col", "type": "string", "required": True},
                {"name": "include_company", "type": "bool", "default": "true"},
            ],
        },
        {
            "method": "POST",
            "path": "/api/enrichment/by-domains",
            "auth": "jwt or api key",
            "summary": "Legacy alias for /jobs — prefer /flows/domain-enrich.",
        },
    ],
    "output_csv_columns": [
        "company_linkedin_url", "company_name", "company_industry", "company_employee_count",
        "dm_first_name", "dm_last_name", "dm_full_name", "dm_title", "dm_job_level", "dm_job_function",
        "dm_linkedin_url", "dm_email", "dm_email_source", "dm_email_verified",
        "mailtester_code", "mailtester_message", "dm_phone", "dm_headline",
        "dm_location_city", "dm_location_country", "dm_icp_tier", "row_status",
        "input_domain", "input_full_name", "input_linkedin_url", "normalized_linkedin_url",
        "source_path", "provider_attempts", "providers_called", "providers_skipped",
        "final_email", "final_email_level",
    ],
    "errors": {
        "400": "Bad request (bad CSV, bad column, invalid provider, too many titles)",
        "401": "Missing/invalid token or API key",
        "403": "Authenticated but not allowed (e.g. another user's job)",
        "404": "Upload/job/domain not found",
        "429": "Daily API quota exceeded (non-admin only; 50K/day)",
        "500": "Internal error (see journalctl -u lead-generation-platform.service)",
        "503": "SQLite database locked (auto-retry with Retry-After header)",
    },
    "rate_limits": {
        "user_facing": "No per-user throttle on the enrichment API itself.",
        "upstream_rates_managed_internally": "Sliding window + exponential backoff",
        "daily_quota": "Non-admin: 50,000 requests/day tracked in daily_api_requests. Admin: unlimited.",
    },
    "examples": {
        "login": 'curl -X POST <base>/api/auth/login -H "Content-Type: application/json" -d \'{"email":"...","password":"..."}\'',
        "upload_csv": 'curl -X POST <base>/api/enrichment/upload -H "Authorization: Bearer $TOKEN" -F "file=@leads.csv"',
        "flow1_minimal": 'curl -X POST <base>/api/enrichment/flows/domain-enrich -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -d \'{"upload_id":"<uuid>","domain_col":"domain"}\'',
        "flow1_dental": 'curl -X POST <base>/api/enrichment/flows/domain-enrich -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -d \'{"upload_id":"<uuid>","domain_col":"domain","titles":"dentist,orthodontist,dmd,dds","max_results":3,"providers":["blitz","better_enrich"]}\'',
        "single_enrich": 'curl -X POST <base>/api/enrichment/enrich -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -d \'{"domain":"google.com","titles":"CEO,CTO"}\'',
        "quickenrich_single": 'curl -X POST <base>/api/enrichment/quickenrich -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -d \'{"domain":"google.com","titles":"CEO,CTO","validate_emails":true}\'',
        "quickenrich_batch": 'curl -X POST <base>/api/enrichment/quickenrich -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -d \'{"domains":["google.com","stripe.com","linear.app"]}\'',
        "poll_status": "curl <base>/api/enrichment/jobs/$JOB_ID -H \"Authorization: Bearer $TOKEN\"",
        "download": "curl <base>/api/enrichment/jobs/$JOB_ID/download -H \"Authorization: Bearer $TOKEN\" -o enriched.csv",
        "sse_stream": "curl -N <base>/api/enrichment/jobs/$JOB_ID/stream -H \"Authorization: Bearer $TOKEN\"",
    },
    "support": {
        "logs": "journalctl -u lead-generation-platform.service -f",
        "health": "curl http://localhost:8765/api/health",
        "db_lock_fix": 'cd backend && sqlite3 data/jobs.db "PRAGMA wal_checkpoint(TRUNCATE);"',
        "postgres_companion": "sudo -u postgres psql -p 5433 lead_gen",
        "contact": "arjav@eagleinfoservice.com",
    },
}


@router.get(
    "/flows/help",
    summary="List Building API self-documentation",
    description=(
        "Returns a structured JSON description of every List Building API endpoint: "
        "auth scheme, provider cascade, request/response schemas, defaults, errors, "
        "and ready-to-use curl examples. Mirror of docs/LIST_BUILDING_API_2026-07-05.md. "
        "No authentication required — intentionally public for client discovery."
    ),
)
async def get_list_building_help():
    """Return the in-API documentation payload."""
    return _LIST_BUILDING_HELP_PAYLOAD


# ---------------------------------------------------------------------------
# Helper functions for stats recording
# ---------------------------------------------------------------------------

def _record_unified_enrich_stats(
    contacts: list[dict],
    domain: str,
    current_user: dict,
) -> None:
    """
    Record source statistics for API-only enrichment calls.

    This helper aggregates email sources from contacts and records them
    in the enrichment_stats table for tracking purposes.

    Args:
        contacts: List of contact dictionaries with email_source field
        domain: The domain being enriched (used in job_id)
        current_user: Current authenticated user dict
    """
    try:
        from . import stats_store

        raw_sources = [c.get("email_source", "") for c in contacts if c.get("email")]
        if not raw_sources:
            return

        source_counts = stats_store.EnrichmentStatsStore.aggregate_by_provider(raw_sources)
        if not source_counts:
            return

        # Build a job_id that identifies this API call
        # Use domain + mode indicator for uniqueness
        identifier = domain.replace(".", "_") if domain else "no_domain"
        job_id = f"api_unified_{identifier}"

        stats_store.EnrichmentStatsStore.record_stats(
            job_id=job_id,
            user_id=current_user.get("user_id"),
            source_counts=source_counts,
            contacts_count=len(contacts),
        )
    except Exception:
        # Silently ignore stats recording errors - don't break the API response
        pass


# ---------------------------------------------------------------------------
# Configuration: SMTP and cleanup settings
# ---------------------------------------------------------------------------

# SMTP Configuration
SMTP_SERVER = os.getenv("SMTP_SERVER", "smtp.gmail.com")
SMTP_PORT = int(os.getenv("SMTP_PORT", "465"))
SMTP_USER = os.getenv("SMTP_USER", "")
SMTP_PASSWORD = os.getenv("SMTP_PASSWORD", "")
SENDER_EMAIL = os.getenv("SENDER_EMAIL", "")

def get_notification_recipients() -> list[str]:
    """Get list of notification email recipients from environment variables."""
    recipients = []
    # Primary recipient
    primary = os.getenv("DEFAULT_RECIPIENT", "arjav@eagleinfoservice.com")
    if primary:
        recipients.append(primary)
    # Secondary recipient (for Slack channel integration)
    secondary = os.getenv("SECONDARY_RECIPIENT", "")
    if secondary:
        recipients.append(secondary)
    return recipients

# Cleanup settings
UPLOAD_RETENTION_DAYS = 7
OUTPUT_RETENTION_DAYS = 30
# Enrichment-job retention cap per user (oldest deleted beyond it). Raised
# 100 → 1000 and made env-tunable for the multi-user rollout (2026-11-26):
# per-person accounts fragment usage, and deleting a person's oldest jobs
# at 100 would quietly destroy their download history. Admins are exempt
# (see enforce_job_limit) — management@ alone owns 5,000+ jobs.
MAX_JOBS_PER_USER = int(os.getenv("MAX_JOBS_PER_USER", "1000"))

# BetterEnrich - no per-user rate limiting (use freely)
# Rate limiting is handled by the BetterEnrich API itself


# ---------------------------------------------------------------------------
# Email notification function
# ---------------------------------------------------------------------------

async def send_job_notification(
    recipients: list[str],
    job_type: str,
    filename: str,
    status: str,
    total: int,
    processed: int,
    emails_found: int,
    error_message: Optional[str] = None
) -> None:
    """Send email notification when a job completes or fails."""
    if not SMTP_USER or not SENDER_EMAIL:
        logger.debug("SMTP not configured, skipping email notification")
        return

    if not recipients:
        logger.debug("No recipients configured, skipping email notification")
        return

    import smtplib
    from email.mime.text import MIMEText
    from email.mime.multipart import MIMEMultipart

    subject = f"List Building Tool: {status.upper()} - {filename}"
    status_color = "#10b981" if status == "done" else "#ef4444"

    html_body = f"""
    <html>
    <body style="font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;">
        <div style="max-width: 600px; margin: 0 auto; padding: 20px;">
            <h2 style="color: #1a315d;">List Building Tool - Job {status.upper()}</h2>
            <table style="width: 100%; border-collapse: collapse; margin-top: 20px;">
                <tr>
                    <td style="padding: 10px; border-bottom: 1px solid #e5e7eb;"><strong>Status:</strong></td>
                    <td style="padding: 10px; border-bottom: 1px solid #e5e7eb; color: {status_color}; font-weight: bold;">{status.upper()}</td>
                </tr>
                <tr>
                    <td style="padding: 10px; border-bottom: 1px solid #e5e7eb;"><strong>File:</strong></td>
                    <td style="padding: 10px; border-bottom: 1px solid #e5e7eb;">{filename}</td>
                </tr>
                <tr>
                    <td style="padding: 10px; border-bottom: 1px solid #e5e7eb;"><strong>Job Type:</strong></td>
                    <td style="padding: 10px; border-bottom: 1px solid #e5e7eb;">{job_type}</td>
                </tr>
                <tr>
                    <td style="padding: 10px; border-bottom: 1px solid #e5e7eb;"><strong>Processed:</strong></td>
                    <td style="padding: 10px; border-bottom: 1px solid #e5e7eb;">{processed} / {total}</td>
                </tr>
                <tr>
                    <td style="padding: 10px; border-bottom: 1px solid #e5e7eb;"><strong>Emails Found:</strong></td>
                    <td style="padding: 10px; border-bottom: 1px solid #e5e7eb;">{emails_found}</td>
                </tr>
    """

    if error_message:
        html_body += f"""
                <tr>
                    <td style="padding: 10px; border-bottom: 1px solid #e5e7eb;"><strong>Error:</strong></td>
                    <td style="padding: 10px; border-bottom: 1px solid #e5e7eb; color: #ef4444;">{error_message}</td>
                </tr>
        """

    html_body += """
            </table>
            <p style="margin-top: 20px; color: #6b7280; font-size: 12px;">
                This is an automated notification from the List Building Tool.
            </p>
        </div>
    </body>
    </html>
    """

    try:
        msg = MIMEMultipart()
        msg["From"] = SENDER_EMAIL
        msg["To"] = ", ".join(recipients)
        msg["Subject"] = subject
        msg.attach(MIMEText(html_body, "html"))

        with smtplib.SMTP_SSL(SMTP_SERVER, SMTP_PORT) as server:
            server.login(SMTP_USER, SMTP_PASSWORD)
            server.sendmail(SENDER_EMAIL, recipients, msg.as_string())

        logger.info("Job notification email sent to %s", recipients)
    except Exception as e:
        logger.error("Failed to send job notification email: %s", e)

    # Direct Slack post (2026-09-29): second channel independent of SMTP —
    # credentials for email were rotated out after a suspected account
    # compromise, so Slack carries notifications until they are restored
    # (and stays as a durable channel after). Never blocks or raises.
    from . import slack_notifier

    try:
        await slack_notifier.send_slack_message(
            slack_notifier.job_message(
                job_type=job_type,
                status=status,
                filename=filename,
                total=total,
                processed=processed,
                emails_found=emails_found,
            )
        )
    except Exception as slack_err:  # noqa: BLE001 — belt over the module's own guard
        logger.warning("Slack notification failed: %s", slack_err)


# ---------------------------------------------------------------------------
# Cleanup functions for old uploads and outputs
# ---------------------------------------------------------------------------

def cleanup_old_files() -> dict[str, int]:
    """Remove uploads older than 7 days and outputs older than 30 days."""
    import time

    now = time.time()
    upload_cutoff = now - (UPLOAD_RETENTION_DAYS * 24 * 60 * 60)
    output_cutoff = now - (OUTPUT_RETENTION_DAYS * 24 * 60 * 60)

    removed = {"uploads": 0, "outputs": 0}

    # Cleanup uploads
    if UPLOAD_DIR.exists():
        for f in UPLOAD_DIR.iterdir():
            if f.is_file():
                try:
                    if f.stat().st_mtime < upload_cutoff:
                        f.unlink()
                        removed["uploads"] += 1
                except Exception as e:
                    logger.warning("Failed to remove old upload %s: %s", f, e)

    # Cleanup outputs
    if OUTPUT_DIR.exists():
        for f in OUTPUT_DIR.iterdir():
            if f.is_file():
                try:
                    if f.stat().st_mtime < output_cutoff:
                        f.unlink()
                        removed["outputs"] += 1
                except Exception as e:
                    logger.warning("Failed to remove old output %s: %s", f, e)

    if removed["uploads"] > 0 or removed["outputs"] > 0:
        logger.info("Cleaned up old files: %s", removed)

    return removed


# Helper functions for response formatting
def _friendly_source(source: str) -> str:
    """Map technical source values to user-friendly names.

    Both `wizleads` and the legacy `wizleads_email` source label map to the
    canonical UI label `wizleads` so historical rows display correctly.
    """
    source_map = {
        "blitz_email": "blitz",
        "blitz_linkedin": "blitz",
        "blitz_contacts": "blitz",
        "contacts_db_linkedin": "contacts_db",
        "contacts_db_name": "contacts_db",
        "contacts_db_email": "contacts_db",
        "better_enrich_company": "better_enrich",
        "better_enrich_person": "better_enrich",
        "wizleads": "wizleads",
        "wizleads_email": "wizleads",
        # SmartProspect — collapse both labels to the canonical UI label
        "smartprospect": "smartprospect",
        "smartprospect_email": "smartprospect",
    }
    return source_map.get(source, source or "unknown")


def _map_validation_status(code: str) -> str:
    """Map mailtester codes to validation status.

    Under the default ok-only accept policy, 'mb' is treated as invalid
    (policy-rejected). The raw code is still preserved on the row for audit.
    """
    code_map = {
        "ok": "valid_ok",
        "mb": "invalid",
        "ko": "invalid",
    }
    return code_map.get(code, "unknown")


def enforce_job_limit(user_id: str, is_admin: bool = False) -> None:
    """Delete oldest jobs if user has more than MAX_JOBS_PER_USER.

    Admins are exempt (2026-11-26): the service account (management@) owns
    the team's accumulated history and must never be silently trimmed."""
    if is_admin:
        return
    store = job_store.get_store()
    jobs = store.list_enrichment_jobs(user_id=user_id, limit=1000)

    if len(jobs) >= MAX_JOBS_PER_USER:
        # Sort by created_at and delete oldest
        jobs_sorted = sorted(jobs, key=lambda j: j.get("created_at", ""))
        excess = len(jobs_sorted) - MAX_JOBS_PER_USER + 1

        for job in jobs_sorted[:excess]:
            try:
                store.delete_job(job["job_id"])
                logger.info("Deleted old job %s for user %s (enforcing limit)", job["job_id"], user_id)
            except Exception as e:
                logger.warning("Failed to delete old job %s: %s", job["job_id"], e)


# ---------------------------------------------------------------------------
# Models
# ---------------------------------------------------------------------------

class StartJobRequest(BaseModel):
    upload_id: str
    domain_col: str
    name_col: Optional[str] = None
    first_name_col: Optional[str] = None
    last_name_col: Optional[str] = None
    cascade: Optional[list[dict[str, Any]]] = None
    titles: Optional[str] = None
    # strict_titles=False disables the LOCAL title gate (escape hatch).
    strict_titles: bool = True
    max_results: int = 5
    # Force a specific provider: "contacts_db", "blitz", "better_enrich"
    # If None, uses normal cascade
    force_provider: Optional[str] = None
    # Enable email verification with mailtester for Contacts DB emails
    # If True, Contacts DB emails are verified before being returned
    # Invalid emails are marked in Contacts DB and cascade continues to Blitz
    validate_email: bool = True
    # Optional column mappings for high-value identifiers. All optional and
    # backward-compatible: when omitted, the request behaves as before.
    linkedin_url_col: Optional[str] = None
    phone_col: Optional[str] = None
    company_name_col: Optional[str] = None
    existing_email_col: Optional[str] = None
    # Optional human-readable name shown on the Jobs page (jobs.display_name).
    # Sanitized server-side; empty = fall back to filename display.
    job_name: Optional[str] = None


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@router.get("/default-cascade")
async def get_default_cascade():
    return {"cascade": blitz_client.DEFAULT_CASCADE}


async def _merge_by_company_into_contacts(
    contacts: list[dict[str, Any]],
    domain: str,
    force_provider: Optional[str],
    source: Optional[str] = None,
    limit: int = 25,
) -> list[dict[str, Any]]:
    """Phase 1c (2026-07-21): augment a response contacts list with every
    Contacts DB person filed under the company, emails preserved as stored
    (no mailtester). Shared by the single-row endpoints (POST /enrich, GET
    /enrich, GET /enrich/{domain}). Gated by ENABLE_COMPANY_LOOKUP; skipped
    when force_provider is set. Additive + deduped by email/name; a cascade
    contact is replaced only if its email was stripped/empty (validated
    emails are never overwritten -> no data loss).

    Phase 2 (2026-07-22): optional ``source`` (e.g. "outscraper") narrows the
    internal-DB lookup to contacts tagged with that source only. ``None`` →
    all sources (today's behavior — no regression).
    """
    if force_provider:
        return contacts
    if os.getenv("ENABLE_COMPANY_LOOKUP", "").strip().lower() not in ("1", "true", "yes"):
        return contacts
    try:
        async with httpx.AsyncClient() as bc_http:
            by_company = await contacts_client.company_persons_by_domain(
                bc_http, domain, limit=limit, exclude_source=source
            )
    except Exception as bc_err:
        logger.warning("by-company lookup failed for %s: %s", domain, bc_err)
        return contacts
    if not by_company:
        return contacts
    logger.info("by-company %s: fetched=%d cascade=%d", domain, len(by_company), len(contacts))
    seen_emails = {(c.get("email") or "").strip().lower() for c in contacts if c.get("email")}
    seen_names = {(c.get("full_name") or "").strip().lower() for c in contacts if c.get("full_name")}
    merged = list(contacts)
    for bc in by_company:
        em = (bc.get("email") or "").strip()
        nm = (bc.get("full_name") or "").strip()
        if not em and not nm:
            continue
        key_em = em.lower() if em else ""
        key_nm = nm.lower() if nm else ""
        if key_em and key_em in seen_emails:
            continue
        if key_nm and key_nm in seen_names:
            existing = next((c for c in merged if (c.get("full_name") or "").strip().lower() == key_nm), None)
            if existing and (existing.get("email") or "").strip():
                continue
            merged = [c for c in merged if (c.get("full_name") or "").strip().lower() != key_nm]
        if key_em:
            seen_emails.add(key_em)
        if key_nm:
            seen_names.add(key_nm)
        merged.append({
            "full_name": nm,
            "first_name": bc.get("first_name", "") or "",
            "last_name": bc.get("last_name", "") or "",
            "title": bc.get("title", "") or "",
            "email": em,
            "linkedin_url": bc.get("linkedin_url", "") or "",
            "headline": bc.get("headline", "") or "",
            "location_city": bc.get("city", "") or "",
            "location_country": bc.get("country", "") or "",
            "icp_tier": 0,
            # Stored phone from core.phone (2026-10-28).
            "phone": bc.get("phone") or "",
            "email_source": "contacts_db",
            "validation_status": "preserved",
            "email_verified": "unverified",
            "verification_message": "",
        })
    return merged


@router.get(
    "/enrich/{domain}",
    summary="Enrich a single domain with decision-maker contacts",
    description="""
## Overview
Enrich a domain with decision-maker contacts by:
1. Checking the internal Contacts DB first
2. Falling back to Blitz API if not found
3. Resolving emails via Contacts DB then Blitz
4. Writing back found contacts to Contacts DB

## Decision Maker Priority (Cascade)
The system searches for decision makers in this order:
- **Tier 1**: Owner, CEO, Founder, Co-Founder, President
- **Tier 2**: CMO, VP Marketing, VP Sales, Chief Revenue Officer
- **Tier 3**: Director of Marketing, Director of Sales, Head of Marketing

## Data Sources
The response includes `data_sources` showing where each piece of data came from:
- `contacts_db`: Data found in the internal database
- `blitz`: Data found via Blitz API (external)
- `not_found`: No data found

## Write-back
All found contacts are automatically synced back to the internal Contacts DB.
    """,
    response_description="Enriched domain data with contacts, sources, and sync status",
)
async def enrich_single_domain(
    domain: str,
    max_results: int = 5,
    cascade_json: Optional[str] = None,
    force_provider: Optional[str] = None,
    source: Optional[str] = None,
    validate_email: bool = True,  # 2026-11-25: real query param (was `req.validate_email` — a
    # NameError shipped 2026-11-07 in 2617add2 that 500'd every call to this
    # endpoint; default True mirrors the POST /enrich model).
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """Enrich a single domain with decision-maker contacts."""
    # Parse cascade from JSON if provided
    cascade = blitz_client.DEFAULT_CASCADE
    if cascade_json:
        try:
            cascade = json.loads(cascade_json)
        except json.JSONDecodeError:
            raise HTTPException(status_code=400, detail="Invalid cascade JSON")

    # Normalize domain: strip protocol/www/path/query, reject emails/non-domains.
    # Prevents deep URLs and emails from reaching providers (Blitz 422, contacts 404).
    domain = identifier_utils.normalize_domain(domain)
    if not domain:
        raise HTTPException(status_code=400, detail="Invalid domain format")

    logger.info("Enriching single domain: %s (user: %s)", domain, current_user.get("email"))

    # Prepare input row (just the domain)
    input_row = {"domain": domain}
    rows = [input_row]

    # Run enrichment using the pipeline directly
    # We'll use asyncio directly to call the internal functions
    domain_semaphore = asyncio.Semaphore(pipeline.DOMAIN_CONCURRENCY)
    email_semaphore = asyncio.Semaphore(pipeline.EMAIL_CONCURRENCY)

    await _acquire_enrich_slot()
    blitz_http = _get_blitz_http()
    contacts_http = _get_contacts_http()

    try:
        # Call _enrich_domain directly for single domain
        output_rows = await pipeline._enrich_domain(
            blitz_http,
            contacts_http,
            input_row,
            domain,
            "",  # no full_name provided
            cascade,
            max_results,
            domain_semaphore,
            email_semaphore,
            force_provider=force_provider,
            validate_email=validate_email,
        )
    finally:
        # Shared cascade clients are reused across requests — do NOT close here.
        _ENRICH_SEMAPHORE.release()

    # Extract contacts from output rows
    contacts = []
    sources = {
        "company_linkedin": None,
        "contacts": None,
        "emails": None,
    }

    for row in output_rows:
        if row.get("row_status") in (pipeline.STATUS_ENRICHED, pipeline.STATUS_NO_CONTACTS):
            # Track email source with user-friendly names
            email_source = row.get("dm_email_source", "")
            if email_source:
                friendly = _friendly_source(email_source)
                if friendly != "unknown":
                    sources["emails"] = friendly

            # Track contacts source - check if this row has data from Contacts DB or Blitz
            # We infer from the data presence
            if row.get("company_linkedin_url"):
                # Company LinkedIn found - determine source
                # Since we don't explicitly track company source in output, check row_status
                if row.get("row_status") == pipeline.STATUS_NO_LINKEDIN:
                    sources["company_linkedin"] = "not_found"
                else:
                    # Has company LinkedIn - could be from either source
                    # Default to contacts_db as it's checked first
                    sources["company_linkedin"] = "contacts_db" if not sources["company_linkedin"] else sources["company_linkedin"]

            if row.get("dm_email") or row.get("dm_full_name"):
                if not sources["contacts"]:
                    sources["contacts"] = "contacts_db"

            contacts.append({
                "full_name": row.get("dm_full_name", ""),
                "first_name": row.get("dm_first_name", ""),
                "last_name": row.get("dm_last_name", ""),
                "title": row.get("dm_title", ""),
                "email": row.get("dm_email", ""),
                "linkedin_url": row.get("dm_linkedin_url", ""),
                "headline": row.get("dm_headline", ""),
                "location_city": row.get("dm_location_city", ""),
                "location_country": row.get("dm_location_country", ""),
                "icp_tier": row.get("dm_icp_tier", 0),
                "company_industry": row.get("company_industry", ""),
                # Stored phone (2026-10-28): contacts_db dm_phone fill.
                "phone": row.get("dm_phone", "") or "",
                "email_source": _friendly_source(row.get("dm_email_source", "")),
                "validation_status": _map_validation_status(row.get("mailtester_code", "")),
                "email_verified": row.get("dm_email_verified", "unknown"),
                "verification_message": row.get("mailtester_message", ""),
            })

    # If we found contacts from Blitz (no email_source indicates Blitz source for contacts)
    # Update sources based on what we actually found
    if contacts:
        # Check if any contact has no email_source (meaning Blitz provided it)
        blitz_contacts = [c for c in contacts if not c.get("email_source")]
        if blitz_contacts:
            sources["contacts"] = "blitz"
            sources["emails"] = "blitz"

    # Get company LinkedIn URL from first row if available
    company_linkedin_url = output_rows[0].get("company_linkedin_url", "") if output_rows else ""

    # Now sync back to Contacts DB
    sync_result = {"synced": 0, "skipped": 0, "failed": 0}
    sync_status = "no_contacts_to_sync"
    if contacts:
        if contacts_writer.is_v2_enabled():
            try:
                sync_result, sync_status = await _run_contacts_writer_v2(
                    contacts, domain
                )
                logger.info("contacts_writer v2 sync result for %s: %s",
                            domain, sync_result)
            except contacts_writer.LoudFailure:
                raise
            except Exception as sync_err:
                logger.error("contacts_writer v2 failed for %s: %s",
                             domain, sync_err)
                sync_result = {"synced": 0, "skipped": 0, "failed": 1,
                               "error": str(sync_err), "records_queued": 0}
                sync_status = "failed"
        else:
            try:
                # Create a temporary CSV with the enriched data for sync
                import tempfile

                with tempfile.NamedTemporaryFile(mode='w', suffix='.csv', delete=False, newline='', encoding='utf-8') as tmpfile:
                    fieldnames = ["domain", "dm_full_name", "dm_first_name", "dm_last_name",
                                  "dm_title", "dm_email", "dm_linkedin_url"]
                    writer = csv.DictWriter(tmpfile, fieldnames=fieldnames)
                    writer.writeheader()
                    for contact in contacts:
                        if contact.get("email") and "@" in contact.get("email", ""):
                            writer.writerow({
                                "domain": domain,
                                "dm_full_name": contact.get("full_name", ""),
                                "dm_first_name": contact.get("first_name", ""),
                                "dm_last_name": contact.get("last_name", ""),
                                "dm_title": contact.get("title", ""),
                                "dm_email": contact.get("email", ""),
                                "dm_linkedin_url": contact.get("linkedin_url", ""),
                            })
                    tmp_path = Path(tmpfile.name)

                # Sync to Contacts DB
                sync_result = sync_contacts.sync_enrichment_to_contacts(tmp_path)
                tmp_path.unlink()  # Clean up temp file

                logger.info("Sync result for domain %s: %s", domain, sync_result)
            except Exception as sync_err:
                logger.error("Failed to sync domain %s to Contacts DB: %s", domain, sync_err)
                sync_result = {"synced": 0, "skipped": 0, "failed": 1, "error": str(sync_err)}

    # Determine overall sync status (legacy path only — v2 already set sync_status)
    if not contacts_writer.is_v2_enabled():
        if sync_result.get("failed", 0) > 0:
            sync_status = "failed"
        elif sync_result.get("synced", 0) > 0:
            sync_status = "success"
        else:
            sync_status = "no_contacts_to_sync"

    # Record source stats for API-only call
    try:
        from . import stats_store

        raw_sources = [c.get("email_source", "") for c in contacts if c.get("email")]
        if raw_sources:
            source_counts = stats_store.EnrichmentStatsStore.aggregate_by_provider(raw_sources)
            if source_counts:
                stats_store.EnrichmentStatsStore.record_stats(
                    job_id=f"api_direct_{domain}",
                    user_id=current_user.get("user_id"),
                    source_counts=source_counts,
                    contacts_count=len(contacts),
                )
    except Exception as stats_err:
        logger.warning("Failed to record source stats for enrich_single_domain: %s", stats_err)

    # Phase 1 (2026-07-21): by-company lookup — augment the RESPONSE with ALL
    # persons filed under this company in the Contacts DB, with emails preserved
    # AS-STORED (no mailtester re-validation; mailtester strips valid .mil/.gov
    # emails as "No MX"). Runs AFTER the write-back sync on purpose: by-company
    # rows already live in the Contacts DB, so re-syncing them is redundant and
    # slow. Non-disruptive: the cascade + sync above ran unchanged. Same-name
    # cascade contacts (emails possibly stripped) are replaced by the preserved
    # by-company version. Gated by ENABLE_COMPANY_LOOKUP (default off). Skipped
    # when force_provider is set, so a user forcing one provider gets only that.
    if os.getenv("ENABLE_COMPANY_LOOKUP", "").strip().lower() in ("1", "true", "yes") and not force_provider:
        try:
            async with httpx.AsyncClient() as bc_http:
                by_company = await contacts_client.company_persons_by_domain(
                    bc_http, domain, limit=max_results, exclude_source=source
                )
            if by_company:
                logger.info("by-company %s: fetched=%d cascade=%d", domain, len(by_company), len(contacts))
                # Include every by-company row with an email and/or name (the
                # loaded data includes nameless role/group emails — still "data
                # in the table"). Dedup by email (primary) and name (secondary).
                seen_emails: set[str] = set()
                seen_names: set[str] = set()
                merged: list[dict[str, Any]] = []
                for c in contacts:
                    em = (c.get("email") or "").strip().lower()
                    nm = (c.get("full_name") or "").strip().lower()
                    if em:
                        seen_emails.add(em)
                    if nm:
                        seen_names.add(nm)
                    merged.append(c)
                for bc in by_company:
                    em = (bc.get("email") or "").strip()
                    nm = (bc.get("full_name") or "").strip()
                    if not em and not nm:
                        continue
                    key_em = em.lower() if em else ""
                    key_nm = nm.lower() if nm else ""
                    if key_em and key_em in seen_emails:
                        continue
                    if key_nm and key_nm in seen_names:
                        # Only replace a cascade contact if its email was
                        # stripped/empty; if it carries a validated email, keep
                        # it and skip this by-company duplicate (no data loss).
                        existing = next((c for c in merged
                                         if (c.get("full_name") or "").strip().lower() == key_nm), None)
                        if existing and (existing.get("email") or "").strip():
                            continue
                        merged = [c for c in merged
                                  if (c.get("full_name") or "").strip().lower() != key_nm]
                    if key_em:
                        seen_emails.add(key_em)
                    if key_nm:
                        seen_names.add(key_nm)
                    merged.append({
                        "full_name": nm,
                        "first_name": bc.get("first_name", "") or "",
                        "last_name": bc.get("last_name", "") or "",
                        "title": bc.get("title", "") or "",
                        "email": em,
                        "linkedin_url": bc.get("linkedin_url", "") or "",
                        "headline": bc.get("headline", "") or "",
                        "location_city": bc.get("city", "") or "",
                        "location_country": bc.get("country", "") or "",
                        "icp_tier": 0,
                        # Stored phone from core.phone (2026-10-28).
                        "phone": bc.get("phone") or "",
                        "email_source": "contacts_db",
                        "validation_status": "preserved",
                        "email_verified": "unverified",
                        "verification_message": "",
                    })
                contacts = merged
                if not sources.get("contacts"):
                    sources["contacts"] = "contacts_db"
        except Exception as bc_err:
            logger.warning("by-company lookup failed for %s: %s", domain, bc_err)

    # SEG MX classification (domain-level, flag-gated; absent when flag off).
    # `domain` here is already the normalized value (normalize_domain above).
    seg_fields = await _seg_fields_for_domain(domain)

    return _strip_internal_fields_from_response({
        "domain": domain,
        "company_linkedin_url": company_linkedin_url,
        "contacts": contacts,
        "contact_count": len(contacts),
        "data_sources": sources,
        "sync_to_contacts_db": {
            "status": sync_status,
            "records_synced": sync_result.get("synced", 0),
            "records_skipped": sync_result.get("skipped", 0),
            "records_failed": sync_result.get("failed", 0),
            "records_queued": sync_result.get("records_queued", 0),
        },
        **seg_fields,
    })


# ---------------------------------------------------------------------------
# Unified Enrichment Endpoint (POST)
# ---------------------------------------------------------------------------

class UnifiedEnrichRequest(BaseModel):
    """
    Request model for unified enrichment endpoint.

    Fields:
        domain: Optional company domain (e.g., "google.com").
        full_name: Optional full name of person.
        first_name: Optional first name (alternative to full_name).
        last_name: Optional last name (alternative to full_name).
        linkedin_url: Optional LinkedIn profile URL.
        phone: Optional phone number.
        company_name: Optional company name.
        existing_email: Optional existing email address.
        max_results: Maximum contacts to return (default: 5).
        cascade: Custom cascade config - list of title filters (each item is a
            dict with include_title, exclude_title, etc.). Advanced usage.
        titles: Optional comma-separated titles for fuzzy search.
            Example: "CEO,CTO,HR" or "dentist,orthodontist,dmd"
            Enables fuzzy matching against LinkedIn headlines.
            Leave empty for default business titles (Owner, CEO, VP, Director).
            Max 50 titles.
            Auto-converts to cascade if cascade is not provided.
        force_provider: Force a specific provider ("contacts_db", "blitz",
            "better_enrich"). If None, uses normal cascade.
        selected_providers: Restrict the cascade to a subset of providers
            (e.g., ["contacts_db", "smartprospect"]). Providers not in this
            list are skipped entirely, so the cascade stops at the last
            allowed provider. contacts_db is always allowed (mandatory first
            step) even if not explicitly listed. Mutually exclusive with
            force_provider. If None, all enabled providers are used.
        exact_titles: When True, title tokens are sent to providers as
            bracket-wrapped exact matches ([CEO]) instead of fuzzy
            substrings. Default False keeps the historical fuzzy behavior.
        include_phone: Attach phone numbers to the returned contacts when
            the winning provider already returns them (no extra paid
            phone lookups). Default False omits phones.
        phone_for_all: Attach phones to ALL returned contacts, not just the
            winning one — may trigger extra phone lookups. Default False.
            Requires include_phone semantics (ignored when include_phone
            is False).
        validate_email: Run the MailTester gate on provider emails that are
            not vendor-verified (verified_hint "unknown"). Default True: a
            non-accepted code (e.g. "mb" catch-all) drops the email and the
            cascade continues. False accepts unknown-grade emails as-is —
            same semantics as the LinkedIn-mode handler (parity 2026-11-07;
            previously the domain-only executor hard-coded True and ignored
            this flag).
    """
    domain: Optional[str] = None
    full_name: Optional[str] = None
    first_name: Optional[str] = None
    last_name: Optional[str] = None
    linkedin_url: Optional[str] = None
    company_linkedin_url: Optional[str] = None
    phone: Optional[str] = None
    company_name: Optional[str] = None
    existing_email: Optional[str] = None
    max_results: int = 5
    # Custom cascade: list of title filters (each item is a dict with include_title, exclude_title, etc.)
    cascade: Optional[list[dict]] = None
    # Simple titles: comma-separated list of titles (e.g., "CEO,CTO,HR") - auto-converts to cascade
    titles: Optional[str] = None
    # strict_titles=False disables the LOCAL title gate (escape hatch for
    # volume-over-precision: provider-fuzzy matches pass through untouched).
    # Default True: after every discovery path, contacts must match the
    # requested titles locally (synonym-aware) or they are dropped.
    strict_titles: bool = True
    # Force a specific provider: "contacts_db", "blitz", "better_enrich"
    # If None, uses normal cascade
    force_provider: Optional[str] = None
    # Restrict cascade to a subset of providers (e.g., ["contacts_db", "smartprospect"]).
    # Mutually exclusive with force_provider. contacts_db always allowed.
    selected_providers: Optional[list[str]] = None
    # Phase 2 (2026-07-22): optional Contacts DB source filter (e.g.
    # "outscraper"). When set, narrows the by-company internal-DB lookup to
    # contacts tagged with that source only. ``None`` → all sources (today's
    # behavior — no regression). NOT a cascade provider.
    source: Optional[str] = None
    # Exact-title mode (2026-09): bracket-wrapped ([CEO]) provider title
    # matching instead of fuzzy substrings. Default False = fuzzy (unchanged).
    exact_titles: bool = False
    # Phone bundle (2026-09): attach provider-returned phones to contacts.
    # Default False keeps responses phone-free (unchanged).
    include_phone: bool = False
    # Phone for ALL contacts (not just the winning one); may trigger extra
    # paid phone lookups. Default False. No effect when include_phone is off.
    phone_for_all: bool = False
    validate_email: bool = True

    class Config:
        schema_extra = {
            "examples": [
                {"domain": "google.com"},
                {"linkedin_url": "https://linkedin.com/in/johndoe"},
                {"company_linkedin_url": "https://linkedin.com/company/acme"},
                {"domain": "google.com", "full_name": "John Doe"},
                {"linkedin_url": "https://linkedin.com/in/johndoe", "domain": "google.com"},
                {"domain": "google.com", "titles": "CEO,CTO,HR"},
                {"domain": "google.com", "cascade": [{"include_title": ["CEO", "CTO"]}]},
                {"domain": "google.com", "selected_providers": ["contacts_db", "smartprospect"]},
            ]
        }

    def validate_inputs(self):
        """Validate that at least one identifier is provided."""
        if not self.domain and not self.linkedin_url and not self.company_linkedin_url:
            raise ValueError(
                "Either 'domain', 'linkedin_url', or 'company_linkedin_url' must be provided"
            )


@router.post(
    "/enrich",
    summary="Unified enrichment endpoint",
    description="""
## Overview
Unified enrichment endpoint supporting multiple input types.

## Workflow
- **Domain only**: Contacts DB → Blitz → Sync (no BetterEnrich)
- **Domain + Person Info**: Contacts DB → Blitz → BetterEnrich → Sync

## Input Options
Provide any combination of:
- `domain` (required): Company domain
- `full_name`: Full name of person
- `first_name` + `last_name`: Alternative to full_name
- `linkedin_url`: LinkedIn profile URL
- `titles`: Optional comma-separated titles for fuzzy search
    - Example: "CEO,CTO,HR" for business titles or "dentist,orthodontist,dmd" for professional titles
    - Enables fuzzy matching against LinkedIn headlines
    - Leave empty for default business titles (Owner, CEO, VP, Director)
    - Max 50 titles supported
- `cascade`: Custom cascade config (advanced - list of title filter dicts)
- `force_provider`: Force specific provider (contacts_db, blitz, better_enrich)

## Response
Returns enriched data with source tracking and sync status.
    """,
    response_description="Enriched domain data with contacts, sources, and sync status",
)
async def unified_enrich(
    req: UnifiedEnrichRequest,
    debug: bool = Query(
        False,
        description=(
            "When true, the response includes the full provider_attempts_json "
            "array (one structured record per provider call) plus latency_ms, "
            "called/skipped flags, and input_type_used. When false, only "
            "source_path and no_email_reason are returned in `routing` to "
            "keep responses compact."
        ),
    ),
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    Unified enrichment endpoint supporting multiple input types.

    Workflow branches based on input:
    - LinkedIn only: Contacts DB → Blitz (by LinkedIn)
    - Domain only: Contacts DB → Blitz → Sync
    - Domain + person info: Contacts DB → Blitz → Sync

    Title filtering:
    - Use 'titles' for simple comma-separated titles (e.g., "CEO,CTO,HR")
    - Use 'cascade' for full cascade control (advanced)
    - If neither provided, uses default 3-tier cascade
    """
    # Validate inputs - must have domain OR linkedin_url
    req.validate_inputs()

    # Arm the interactive cascade budget (2026-10-15 RCA: cold domains measured
    # 56s-132s with clients aborting). Re-armed at every executor entry so
    # sequential batch rows never inherit a stale deadline. Background jobs
    # never route through here. ENRICH_REQUEST_BUDGET_S=0 disables.
    from . import request_budget as _request_budget

    _request_budget.start_request_budget()

    # Validate selected_providers (allowlist). Mutually exclusive with
    # force_provider, must reference real provider names, cannot be empty.
    if req.selected_providers is not None:
        if req.force_provider:
            raise HTTPException(
                status_code=400,
                detail="force_provider and selected_providers are mutually exclusive. "
                       "Pick one: force_provider='blitz' (single) or "
                       "selected_providers=['contacts_db','smartprospect'] (subset).",
            )
        if not isinstance(req.selected_providers, list) or len(req.selected_providers) == 0:
            raise HTTPException(
                status_code=400,
                detail="selected_providers must be a non-empty list. "
                       f"Valid providers: {sorted(VALID_PROVIDERS)}",
            )
        invalid = [p for p in req.selected_providers if p not in VALID_PROVIDERS]
        if invalid:
            raise HTTPException(
                status_code=400,
                detail=f"Invalid provider(s) in selected_providers: {invalid}. "
                       f"Valid: {sorted(VALID_PROVIDERS)}",
            )
        logger.info(
            "DEBUG unified_enrich: selected_providers=%s (contacts_db always allowed)",
            req.selected_providers,
        )

    # Convert titles to cascade if provided
    if req.titles and not req.cascade:
        req.cascade = _titles_to_cascade(req.titles)

    # strict_titles=False escape hatch: stamp the marker on the cascade so the
    # local title gate (list_builder + pipeline) is disabled for this request.
    if req.strict_titles is False and req.cascade:
        req.cascade = title_filter.mark_cascade_strict_off(req.cascade)

    # Validate domain format if provided
    domain = ""
    if req.domain:
        domain = identifier_utils.normalize_domain(req.domain)
        if not domain:
            raise HTTPException(status_code=400, detail="Invalid domain format")

    # Normalize person-name inputs once (G14, 2026-10-10): whitespace-only
    # values must not pass the `full_name and domain` gates below. Mirrors
    # the derivation block in pipeline.route_enrichment: compose full_name
    # from first+last when full_name is empty, split first/last from
    # full_name when they are empty (only fills — never overrides).
    req.full_name = (req.full_name or "").strip()
    req.first_name = (req.first_name or "").strip()
    req.last_name = (req.last_name or "").strip()
    full_name = req.full_name
    if full_name:
        _name_parts = full_name.split(" ", 1)
        if not req.first_name and _name_parts:
            req.first_name = _name_parts[0]
        if not req.last_name and len(_name_parts) > 1:
            req.last_name = _name_parts[1]
    elif req.first_name or req.last_name:
        full_name = " ".join(p for p in (req.first_name, req.last_name) if p)

    # Auto-detect LinkedIn URL type — if a /company/ URL was put into the
    # person linkedin_url field, move it to company_linkedin_url (and vice
    # versa for a /in/ URL put into the company field). This makes the API
    # forgiving for callers who don't know which field to use.
    if req.linkedin_url:
        _li_type = list_builder._detect_linkedin_url_type(req.linkedin_url)
        if _li_type == "company" and not req.company_linkedin_url:
            req.company_linkedin_url = req.linkedin_url
            req.linkedin_url = None
            logger.info("Auto-detected company URL in linkedin_url field; rerouted")
    if req.company_linkedin_url:
        _co_type = list_builder._detect_linkedin_url_type(req.company_linkedin_url)
        if _co_type == "personal" and not req.linkedin_url:
            req.linkedin_url = req.company_linkedin_url
            req.company_linkedin_url = None
            logger.info("Auto-detected person URL in company_linkedin_url field; rerouted")

    # Normalize company_linkedin_url if present
    if req.company_linkedin_url:
        req.company_linkedin_url = identifier_utils.normalize_linkedin_url(req.company_linkedin_url)

    # Determine input mode
    # linkedin_only: only person LinkedIn URL provided (no domain)
    # company_linkedin_only: only company LinkedIn URL provided (no domain, no person URL)
    # domain_only: only domain provided (no person/company LinkedIn info)
    # enhanced: domain + person info (name or LinkedIn), or domain + company LinkedIn URL
    if req.linkedin_url and not domain:
        mode = "linkedin_only"
    elif req.company_linkedin_url and not domain and not req.linkedin_url:
        mode = "company_linkedin_only"
    elif not full_name and not req.linkedin_url and not req.company_linkedin_url and domain:
        mode = "domain_only"
    elif domain and req.company_linkedin_url and not full_name and not req.linkedin_url:
        # Domain + company LinkedIn URL but no person info — treat as domain_only
        # and let _enrich_single_domain consume the company LinkedIn URL directly.
        mode = "domain_only"
    else:
        mode = "enhanced"

    logger.info("Unified enrich: domain=%s, linkedin=%s, company_linkedin=%s, mode=%s, user=%s",
                domain, bool(req.linkedin_url), bool(req.company_linkedin_url),
                mode, current_user.get("email"))

    # Create HTTP clients
    await _acquire_enrich_slot()
    blitz_http = _get_blitz_http()
    contacts_http = _get_contacts_http()

    domain_semaphore = asyncio.Semaphore(pipeline.DOMAIN_CONCURRENCY)
    email_semaphore = asyncio.Semaphore(pipeline.EMAIL_CONCURRENCY)

    try:
        if mode == "linkedin_only":
            # LinkedIn-only: Look up by LinkedIn URL (no domain)
            contacts = []
            sources = {"company_linkedin": "not_found", "contacts": "not_found", "emails": "not_found"}
            company_linkedin_url = ""

            # Extract username for contacts API, keep original URL for Blitz
            linkedin_username = _extract_linkedin_username(req.linkedin_url or "")
            # Use full URL for Blitz API, username for contacts DB
            linkedin_for_blitz = req.linkedin_url or ""

            # Step 1: Try Contacts DB by LinkedIn
            if req.linkedin_url and not _should_skip_provider("contacts_db", req.force_provider, req.selected_providers):
                try:
                    person = await contacts_client.person_by_linkedin(contacts_http, linkedin_username)
                    if person:
                        first_bf, last_bf, title_bf = pipeline._backfill_person_identity(person)
                        contacts.append({
                            "full_name": person.get("full_name", ""),
                            "first_name": first_bf,
                            "last_name": last_bf,
                            "title": title_bf,
                            "email": person.get("email", ""),
                            "linkedin_url": req.linkedin_url,
                            "headline": person.get("headline", ""),
                            "location_city": person.get("location_city", ""),
                            "location_country": person.get("location_country", ""),
                            # Stored phone from core.phone (2026-10-28).
                            "phone": str(person.get("phone") or "").strip(),
                            "icp_tier": 1,
                            "email_source": "contacts_db_email" if person.get("email") else "",
                        })
                        if person.get("email"):
                            sources["contacts"] = "contacts_db"
                            sources["emails"] = "contacts_db"
                except Exception as e:
                    logger.debug("Contacts DB LinkedIn lookup failed: %s", e)

            # Step 2: QuickEnrich employee-search by LinkedIn URL
            # (2026-10-10 reorder: contacts_db -> quickenrich -> getleads
            # -> blitz; Blitz demoted to the last active email tier for FUP
            # budget relief). Hit emails carry an email_verification_date —
            # a dated email counts as verified ("yes"), otherwise the hit is
            # accepted unverified ("unknown"). Miss / provider error just
            # continues the cascade.
            if (not contacts or not any(c.get("email") for c in contacts)) and not _should_skip_provider("quickenrich", req.force_provider, req.selected_providers):
                try:
                    qe_result = await quickenrich_client.find_person_email(
                        blitz_http,
                        linkedin_url=linkedin_for_blitz,
                    )
                    if pipeline._is_provider_error(qe_result):
                        logger.warning("QuickEnrich employee_search (linkedin) provider error: %s", qe_result.message)
                    elif qe_result and qe_result.get("found") and qe_result.get("email"):
                        qe_email = qe_result["email"]
                        qe_verified = "yes" if qe_result.get("email_verification_date") else "unknown"
                        if contacts:
                            contacts[0]["email"] = qe_email
                            contacts[0]["email_source"] = pipeline.SOURCE_QUICKENRICH
                        else:
                            first_bf, last_bf, title_bf = pipeline._backfill_person_identity(qe_result)
                            contacts.append({
                                "full_name": qe_result.get("full_name", ""),
                                "first_name": first_bf,
                                "last_name": last_bf,
                                "title": title_bf,
                                "email": qe_email,
                                "linkedin_url": qe_result.get("linkedin_url") or (req.linkedin_url or ""),
                                "headline": "",
                                "location_city": "",
                                "location_country": "",
                                "icp_tier": 1,
                                "email_source": pipeline.SOURCE_QUICKENRICH,
                            })
                        sources["contacts"] = "quickenrich"
                        sources["emails"] = "quickenrich"
                        logger.info("QuickEnrich found email via LinkedIn (verified=%s): %s", qe_verified, qe_email)
                except httpx.HTTPStatusError as e:
                    _qe_et, _qe_msg = pipeline._classify_http_error(e, "quickenrich", "find_person_email")
                    logger.warning("QuickEnrich employee_search (linkedin) failed: %s (%s)", _qe_msg, _qe_et)
                except Exception as e:
                    logger.debug("QuickEnrich LinkedIn lookup failed: %s", e)

            # Step 3: GetLeads from-linkedin fallback (same verification
            # contract as pipeline's ROUTE_METHOD_FIND_EMAIL_LINKEDIN_GETLEADS:
            # verification_status="Valid" counts as verified, otherwise the
            # hit is accepted unverified).
            if (not contacts or not any(c.get("email") for c in contacts)) and not _should_skip_provider("getleads", req.force_provider, req.selected_providers):
                try:
                    gl_result = await getleads_client.find_email_by_linkedin(
                        blitz_http,
                        linkedin_for_blitz,
                    )
                    if pipeline._is_provider_error(gl_result):
                        logger.warning("GetLeads find_email_by_linkedin provider error: %s", gl_result.message)
                    elif gl_result and gl_result.get("email"):
                        gl_email = gl_result["email"]
                        gl_verified = "yes" if gl_result.get("verification_status") == "Valid" else "unknown"
                        if contacts:
                            contacts[0]["email"] = gl_email
                            contacts[0]["email_source"] = pipeline.SOURCE_GETLEADS
                        else:
                            gl_first = (gl_result.get("first_name") or "").strip()
                            gl_last = (gl_result.get("last_name") or "").strip()
                            contacts.append({
                                "full_name": " ".join(p for p in (gl_first, gl_last) if p),
                                "first_name": gl_first,
                                "last_name": gl_last,
                                "title": "",
                                "email": gl_email,
                                "linkedin_url": gl_result.get("linkedin_url") or (req.linkedin_url or ""),
                                "headline": "",
                                "location_city": "",
                                "location_country": "",
                                "icp_tier": 1,
                                "email_source": pipeline.SOURCE_GETLEADS,
                            })
                        sources["contacts"] = "getleads"
                        sources["emails"] = "getleads"
                        logger.info("GetLeads found email via LinkedIn (verified=%s): %s", gl_verified, gl_email)
                except httpx.HTTPStatusError as e:
                    _gl_et, _gl_msg = pipeline._classify_http_error(e, "getleads", "find_email_by_linkedin")
                    logger.warning("GetLeads find_email_by_linkedin failed: %s (%s)", _gl_msg, _gl_et)
                except Exception as e:
                    logger.debug("GetLeads LinkedIn lookup failed: %s", e)

            # Step 4: Try Blitz person enrichment by LinkedIn URL.
            # The linkedin endpoint returns a single `email` (no
            # verified/unverified flag in the response shape). Treat any
            # email Blitz returns as provider-acceptable (this matches the
            # pre-fix behavior; the brief's "unverified" gate applies to
            # `person_enrich` where `emails[]` is explicit, not to
            # `person_enrich_by_linkedin`).
            if (not contacts or not any(c.get("email") for c in contacts)) and not _should_skip_provider("blitz", req.force_provider, req.selected_providers):
                try:
                    # Use Blitz to get email from LinkedIn
                    result = await blitz_client.person_enrich_by_linkedin(
                        blitz_http,
                        linkedin_for_blitz,
                    )
                    if result and result.get("email"):
                        candidate_li = result.get("email")
                        if contacts:
                            contacts[0]["email"] = candidate_li
                            contacts[0]["email_source"] = "blitz"
                        else:
                            first_bf, last_bf, title_bf = pipeline._backfill_person_identity(result)
                            contacts.append({
                                "full_name": result.get("full_name", ""),
                                "first_name": first_bf,
                                "last_name": last_bf,
                                "title": title_bf,
                                "email": candidate_li,
                                "linkedin_url": req.linkedin_url,
                                "headline": result.get("headline", ""),
                                "location_city": result.get("location_city", ""),
                                "location_country": result.get("location_country", ""),
                                "icp_tier": 1,
                                "email_source": "blitz",
                            })
                        sources["contacts"] = "blitz"
                        sources["emails"] = "blitz"
                        logger.info("Blitz found email via LinkedIn: %s", candidate_li)

                        # Extract full_name from Blitz result for downstream use
                        if not full_name:
                            full_name = result.get("full_name", "")
                except Exception as e:
                    logger.debug("Blitz LinkedIn email lookup failed: %s", e)

            # Step 5: Blitz find_work_email — the direct per-call email
            # endpoint (bills per call, miss included). Previously missing
            # from this arm; mirrors pipeline's ROUTE_METHOD_FIND_WORK_EMAIL:
            # mailtester-free, `found` + `email` = provider-verified hit.
            if (not contacts or not any(c.get("email") for c in contacts)) and not _should_skip_provider("blitz", req.force_provider, req.selected_providers):
                try:
                    result = await blitz_client.find_work_email(blitz_http, linkedin_for_blitz)
                    if result and result.get("found") and result.get("email"):
                        fw_email = result["email"]
                        if contacts:
                            contacts[0]["email"] = fw_email
                            contacts[0]["email_source"] = "blitz"
                        else:
                            contacts.append({
                                "full_name": full_name or "",
                                "first_name": req.first_name or "",
                                "last_name": req.last_name or "",
                                "title": "",
                                "email": fw_email,
                                "linkedin_url": req.linkedin_url or "",
                                "headline": "",
                                "location_city": "",
                                "location_country": "",
                                "icp_tier": 1,
                                "email_source": "blitz",
                            })
                        sources["contacts"] = "blitz"
                        sources["emails"] = "blitz"
                        logger.info("Blitz find_work_email found email via LinkedIn: %s", fw_email)
                except Exception as e:
                    logger.debug("Blitz find_work_email lookup failed: %s", e)

        elif mode == "company_linkedin_only":
            # Company LinkedIn URL only → run title-waterfall directly.
            # Bypasses domain resolution; uses _enrich_by_company_linkedin
            # orchestrator (reuses _enrich_by_company_waterfall + _resolve_person_email).
            logger.info("company_linkedin_only mode: %s", req.company_linkedin_url)
            cascade = req.cascade if req.cascade else blitz_client.DEFAULT_CASCADE
            base_row = {
                "domain": domain,
                "linkedin_url": req.linkedin_url or "",
                "company_linkedin_url": req.company_linkedin_url or "",
            }
            company_rows = await list_builder._enrich_by_company_linkedin(
                blitz_http=blitz_http,
                contacts_http=contacts_http,
                base_row=base_row,
                company_linkedin_url=req.company_linkedin_url,
                domain=domain,
                cascade=cascade,
                max_dms=req.max_results,
                domain_semaphore=domain_semaphore,
                email_semaphore=email_semaphore,
                force_provider=req.force_provider,
                selected_providers=req.selected_providers,
            )

            contacts = []
            sources = {"company_linkedin": "blitz", "contacts": "not_found", "emails": "not_found"}
            for row in company_rows:
                if row.get("dm_email"):
                    contacts.append({
                        "email": row.get("dm_email", ""),
                        "title": row.get("dm_title", ""),
                        "headline": row.get("dm_headline", ""),
                        "icp_tier": int(row.get("dm_icp_tier") or 0) if str(row.get("dm_icp_tier", "")).isdigit() else 0,
                        "full_name": row.get("dm_full_name", ""),
                        "last_name": row.get("dm_last_name", ""),
                        "first_name": row.get("dm_first_name", ""),
                        "company_industry": row.get("company_industry", ""),
                        # Stored phone (2026-10-28) — contacts_db dm_phone fill.
                        "phone": row.get("dm_phone", "") or "",
                        "email_source": row.get("dm_email_source", ""),
                        "linkedin_url": row.get("dm_linkedin_url", ""),
                        "location_city": row.get("dm_location_city", ""),
                        "location_country": row.get("dm_location_country", ""),
                    })
                    if sources["emails"] == "not_found":
                        sources["emails"] = row.get("dm_email_source", "").split(".")[0] or "blitz"
                        sources["contacts"] = sources["emails"]
            output_rows = company_rows

        elif mode == "domain_only":
            # Domain-only: Use existing pipeline (Contacts DB → Blitz)
            # Use custom cascade if provided, otherwise use default
            # Skip Contacts DB contacts if custom cascade is provided
            has_custom_cascade = req.cascade is not None and len(req.cascade) > 0
            cascade = req.cascade if has_custom_cascade else blitz_client.DEFAULT_CASCADE
            input_row = {"domain": domain}
            if req.company_linkedin_url:
                input_row["company_linkedin_url"] = req.company_linkedin_url
            output_rows = await pipeline._enrich_domain(
                blitz_http,
                contacts_http,
                input_row,
                domain,
                "",
                cascade,
                req.max_results,
                domain_semaphore,
                email_semaphore,
                skip_contacts_db=has_custom_cascade,
                force_provider=req.force_provider,
                validate_email=req.validate_email,
            )

            # Build response
            contacts = []
            contacts_source = "not_found"
            sources = {"company_linkedin": "not_found", "contacts": "not_found", "emails": "not_found"}

            # Determine contacts source: check if custom cascade was used (means Blitz)
            if has_custom_cascade:
                contacts_source = "blitz"
            else:
                contacts_source = "contacts_db"

            for row in output_rows:
                if row.get("row_status") in (pipeline.STATUS_ENRICHED, pipeline.STATUS_NO_CONTACTS):
                    contacts.append({
                        "full_name": row.get("dm_full_name", ""),
                        "first_name": row.get("dm_first_name", ""),
                        "last_name": row.get("dm_last_name", ""),
                        "title": row.get("dm_title", ""),
                        "email": row.get("dm_email", ""),
                        "linkedin_url": row.get("dm_linkedin_url", ""),
                        "headline": row.get("dm_headline", ""),
                        "location_city": row.get("dm_location_city", ""),
                        "location_country": row.get("dm_location_country", ""),
                        "icp_tier": row.get("dm_icp_tier", 0),
                        "company_industry": row.get("company_industry", ""),
                        # Stored phone (2026-10-28) — contacts_db dm_phone fill.
                        "phone": row.get("dm_phone", "") or "",
                        "email_source": _friendly_source(row.get("dm_email_source", "")),
                        "validation_status": _map_validation_status(row.get("mailtester_code", "")),
                        "email_verified": row.get("dm_email_verified", "unknown"),
                        "verification_message": row.get("mailtester_message", ""),
                    })

                    # Track sources
                    if row.get("company_linkedin_url"):
                        sources["company_linkedin"] = "contacts_db"
                    if row.get("dm_email"):
                        sources["contacts"] = contacts_source
                        sources["emails"] = _friendly_source(row.get("dm_email_source", "")) if row.get("dm_email_source") else "blitz"

            company_linkedin_url = output_rows[0].get("company_linkedin_url", "") if output_rows else ""

            # Step 2: If no contacts found from Contacts DB/Blitz, try BetterEnrich company email
            # This is a fallback for generic company emails when no decision makers are found
            # Skip if force_provider is set and it's not "better_enrich"
            if not contacts and not _should_skip_provider("better_enrich", req.force_provider, req.selected_providers):
                try:
                    be_result = await better_enrich_client.find_company_email(
                        blitz_http,
                        website=domain,
                    )
                    if be_result and be_result.get("email"):
                        contacts.append({
                            "full_name": "",
                            "first_name": "",
                            "last_name": "",
                            "title": "",
                            "email": be_result.get("email"),
                            "linkedin_url": "",
                            "headline": "",
                            "location_city": "",
                            "location_country": "",
                            "icp_tier": 0,
                            "email_source": "better_enrich_company",
                        })
                        sources["contacts"] = "better_enrich"
                        sources["emails"] = "better_enrich"
                        logger.info("BetterEnrich company email found for %s: %s", domain, be_result.get("email"))
                except Exception as e:
                    logger.debug("BetterEnrich company email lookup failed for %s: %s", domain, e)

        else:
            # Enhanced mode: Try Contacts DB, Blitz, then BetterEnrich as fallback
            contacts = []
            sources = {"company_linkedin": "not_found", "contacts": "not_found", "emails": "not_found"}
            company_linkedin_url = ""

            # Step 1: Try Contacts DB (person lookup by LinkedIn OR by name+domain)
            # Skip if force_provider is set and it's not "contacts_db"
            if (full_name or req.linkedin_url) and not _should_skip_provider("contacts_db", req.force_provider, req.selected_providers):
                # Try to find person in Contacts DB
                try:
                    # Priority 1: LinkedIn URL + domain (if provided)
                    if req.linkedin_url:
                        person = await contacts_client.person_by_linkedin(contacts_http, req.linkedin_url)
                        if person and person.get("email"):
                            first_bf, last_bf, title_bf = pipeline._backfill_person_identity(person)
                            contacts.append({
                                "full_name": person.get("full_name", full_name or ""),
                                "first_name": first_bf,
                                "last_name": last_bf,
                                "title": title_bf,
                                "email": person.get("email", ""),
                                "linkedin_url": req.linkedin_url,
                                "headline": person.get("headline", ""),
                                "location_city": person.get("location_city", ""),
                                "location_country": person.get("location_country", ""),
                                # Stored phone (2026-10-28).
                                "phone": str(person.get("phone") or "").strip(),
                                "icp_tier": 1,
                                "email_source": "contacts_db_email",
                            })
                            sources["contacts"] = "contacts_db"
                            sources["emails"] = "contacts_db"

                    # Priority 2: Full name + domain (if provided and no contacts found yet)
                    # Equal priority to LinkedIn lookup - try both if both are provided
                    if not contacts and full_name and domain:
                        person = await contacts_client.person_by_name_and_domain(contacts_http, full_name, domain)
                        if person and person.get("email"):
                            first_bf, last_bf, title_bf = pipeline._backfill_person_identity(person)
                            contacts.append({
                                "full_name": person.get("full_name", full_name or ""),
                                "first_name": first_bf,
                                "last_name": last_bf,
                                "title": title_bf,
                                "email": person.get("email", ""),
                                "linkedin_url": person.get("linkedin_url", req.linkedin_url or ""),
                                "headline": person.get("headline", ""),
                                "location_city": person.get("location_city", ""),
                                "location_country": person.get("location_country", ""),
                                # Stored phone (2026-10-28).
                                "phone": str(person.get("phone") or "").strip(),
                                "icp_tier": 1,
                                "email_source": "contacts_db_email",
                            })
                            sources["contacts"] = "contacts_db"
                            sources["emails"] = "contacts_db"
                except Exception as e:
                    logger.debug("Contacts DB person lookup failed: %s", e)

            # Step 1.5a: SmartProspect — 2026-10-10 reorder promotes it ahead
            # of Blitz (self-verifying person-email finder on the shared
            # 1900 RPM bucket). Requires first+last+domain (the split is
            # derived from full_name at the top of the handler).
            # verification_status="Valid" counts as verified; a found-but-
            # unverified email is accepted as "unknown".
            if (not contacts or not any(c.get("email") for c in contacts)) and req.first_name and req.last_name and domain and not _should_skip_provider("smartprospect", req.force_provider, req.selected_providers):
                try:
                    sp_result = await smartprospect_client.find_email(
                        blitz_http,
                        first_name=req.first_name,
                        last_name=req.last_name,
                        company_domain=domain,
                    )
                    if pipeline._is_provider_error(sp_result):
                        logger.warning("SmartProspect find_email provider error: %s", sp_result.message)
                    elif sp_result and sp_result.get("email"):
                        sp_email = sp_result["email"]
                        sp_verified = "yes" if sp_result.get("verification_status") == "Valid" else "unknown"
                        if contacts:
                            contacts[0]["email"] = sp_email
                            contacts[0]["email_source"] = pipeline.SOURCE_SMARTPROSPECT
                        else:
                            contacts.append({
                                "full_name": full_name or "",
                                "first_name": req.first_name or "",
                                "last_name": req.last_name or "",
                                "title": "",
                                "email": sp_email,
                                "linkedin_url": req.linkedin_url or "",
                                "headline": "",
                                "location_city": "",
                                "location_country": "",
                                "icp_tier": 1,
                                "email_source": pipeline.SOURCE_SMARTPROSPECT,
                            })
                        sources["contacts"] = "smartprospect"
                        sources["emails"] = "smartprospect"
                        logger.info("SmartProspect found email in enhanced mode (verified=%s): %s", sp_verified, sp_email)
                except httpx.HTTPStatusError as e:
                    _sp_et, _sp_msg = pipeline._classify_http_error(e, "smartprospect", "find_email")
                    logger.warning("SmartProspect find_email failed: %s (%s)", _sp_msg, _sp_et)
                except Exception as e:
                    logger.debug("SmartProspect lookup failed in enhanced mode: %s", e)

            # Step 1.5b: QuickEnrich employee-search — by linkedin_url when
            # present, else first+last+company_url (mirrors pipeline's
            # ROUTE_METHOD_EMPLOYEE_SEARCH_{LINKEDIN_,}QUICKENRICH). A dated
            # email_verification_date counts as verified ("yes"), otherwise
            # the hit is accepted unverified ("unknown").
            if (not contacts or not any(c.get("email") for c in contacts)) and not _should_skip_provider("quickenrich", req.force_provider, req.selected_providers):
                try:
                    if req.linkedin_url:
                        qe_result = await quickenrich_client.find_person_email(
                            blitz_http,
                            linkedin_url=req.linkedin_url,
                        )
                    elif req.first_name and req.last_name and domain:
                        qe_result = await quickenrich_client.find_person_email(
                            blitz_http,
                            first_name=req.first_name,
                            last_name=req.last_name,
                            company_url=domain,
                        )
                    else:
                        qe_result = None
                    if pipeline._is_provider_error(qe_result):
                        logger.warning("QuickEnrich employee_search provider error: %s", qe_result.message)
                    elif qe_result and qe_result.get("found") and qe_result.get("email"):
                        qe_email = qe_result["email"]
                        qe_verified = "yes" if qe_result.get("email_verification_date") else "unknown"
                        if contacts:
                            contacts[0]["email"] = qe_email
                            contacts[0]["email_source"] = pipeline.SOURCE_QUICKENRICH
                        else:
                            first_bf, last_bf, title_bf = pipeline._backfill_person_identity(qe_result)
                            contacts.append({
                                "full_name": qe_result.get("full_name") or (full_name or ""),
                                "first_name": first_bf,
                                "last_name": last_bf,
                                "title": title_bf,
                                "email": qe_email,
                                "linkedin_url": qe_result.get("linkedin_url") or (req.linkedin_url or ""),
                                "headline": "",
                                "location_city": "",
                                "location_country": "",
                                "icp_tier": 1,
                                "email_source": pipeline.SOURCE_QUICKENRICH,
                            })
                        sources["contacts"] = "quickenrich"
                        sources["emails"] = "quickenrich"
                        logger.info("QuickEnrich found email in enhanced mode (verified=%s): %s", qe_verified, qe_email)
                except httpx.HTTPStatusError as e:
                    _qe_et, _qe_msg = pipeline._classify_http_error(e, "quickenrich", "find_person_email")
                    logger.warning("QuickEnrich employee_search failed: %s (%s)", _qe_msg, _qe_et)
                except Exception as e:
                    logger.debug("QuickEnrich lookup failed in enhanced mode: %s", e)

            # Step 1.5b.5: LeadOcean work email + personal fallback (tier 4,
            # 2026-11-06 — directly after QuickEnrich; 82% measured yield on
            # QE misses). LinkedIn-URL keyed; client guards handle the daily
            # wall + miss cache. Non-verified grades are mailtester-gated in
            # the client's callers only when validate_email — inline here we
            # surface the hint and let the mailtester pass below decide
            # (mirrors the blitz-unverified handling in this function).
            if req.linkedin_url and not _should_skip_provider(
                "leadocean", req.force_provider, req.selected_providers
            ):
                try:
                    lo_result = await leadocean_client.find_person_email(
                        blitz_http, linkedin_url=req.linkedin_url,
                    )
                    if lo_result is not None and not isinstance(lo_result, dict):
                        logger.warning(
                            "LeadOcean provider error: %s", getattr(lo_result, "message", "")
                        )
                    elif isinstance(lo_result, dict) and lo_result.get("email"):
                        lo_email = lo_result["email"]
                        lo_verified = lo_result.get("verified_hint") or "unknown"
                        if lo_verified == "yes" or not req.validate_email:
                            contacts.append({
                                "full_name": full_name or "",
                                "first_name": req.first_name or "",
                                "last_name": req.last_name or "",
                                "title": "",
                                "email": lo_email,
                                "linkedin_url": req.linkedin_url or "",
                                "headline": "",
                                "location_city": "",
                                "location_country": "",
                                "icp_tier": 1,
                                "email_source": "leadocean",
                            })
                            sources["contacts"] = "leadocean"
                            sources["emails"] = "leadocean"
                            logger.info("LeadOcean found %s email in enhanced mode: %s",
                                        lo_result.get("email_type"), lo_email)
                        else:
                            # Non-verified grade — MailTester gate, then the
                            # GetLeads fallback below continues on reject.
                            try:
                                lo_mt = await mailtester_client.verify_email(blitz_http, lo_email)
                                if lo_mt.get("valid"):
                                    contacts.append({
                                        "full_name": full_name or "",
                                        "first_name": req.first_name or "",
                                        "last_name": req.last_name or "",
                                        "title": "",
                                        "email": lo_email,
                                        "linkedin_url": req.linkedin_url or "",
                                        "headline": "",
                                        "location_city": "",
                                        "location_country": "",
                                        "icp_tier": 1,
                                        "email_source": "leadocean",
                                    })
                                    sources["contacts"] = "leadocean"
                                    sources["emails"] = "leadocean"
                                    logger.info("LeadOcean email passed MailTester in enhanced mode: %s", lo_email)
                                else:
                                    logger.info("LeadOcean email rejected by MailTester in enhanced mode: %s", lo_email)
                            except RuntimeError:
                                logger.info("MailTester unavailable for LeadOcean email — continuing cascade")
                except Exception as e:
                    logger.debug("LeadOcean lookup failed in enhanced mode: %s", e)

            # Step 1.5c: GetLeads from-person email finder (first+last+domain;
            # mirrors pipeline's ROUTE_METHOD_FIND_EMAIL_GETLEADS).
            if (not contacts or not any(c.get("email") for c in contacts)) and req.first_name and req.last_name and domain and not _should_skip_provider("getleads", req.force_provider, req.selected_providers):
                try:
                    gl_result = await getleads_client.find_email(
                        blitz_http,
                        first_name=req.first_name,
                        last_name=req.last_name,
                        company_domain=domain,
                    )
                    if pipeline._is_provider_error(gl_result):
                        logger.warning("GetLeads find_email provider error: %s", gl_result.message)
                    elif gl_result and gl_result.get("email"):
                        gl_email = gl_result["email"]
                        gl_verified = "yes" if gl_result.get("verification_status") == "Valid" else "unknown"
                        if contacts:
                            contacts[0]["email"] = gl_email
                            contacts[0]["email_source"] = pipeline.SOURCE_GETLEADS
                        else:
                            gl_first = (gl_result.get("first_name") or "").strip()
                            gl_last = (gl_result.get("last_name") or "").strip()
                            contacts.append({
                                "full_name": full_name or " ".join(p for p in (gl_first, gl_last) if p),
                                "first_name": gl_first or (req.first_name or ""),
                                "last_name": gl_last or (req.last_name or ""),
                                "title": "",
                                "email": gl_email,
                                "linkedin_url": gl_result.get("linkedin_url") or (req.linkedin_url or ""),
                                "headline": "",
                                "location_city": "",
                                "location_country": "",
                                "icp_tier": 1,
                                "email_source": pipeline.SOURCE_GETLEADS,
                            })
                        sources["contacts"] = "getleads"
                        sources["emails"] = "getleads"
                        logger.info("GetLeads found email in enhanced mode (verified=%s): %s", gl_verified, gl_email)
                except httpx.HTTPStatusError as e:
                    _gl_et, _gl_msg = pipeline._classify_http_error(e, "getleads", "find_email")
                    logger.warning("GetLeads find_email failed: %s (%s)", _gl_msg, _gl_et)
                except Exception as e:
                    logger.debug("GetLeads lookup failed in enhanced mode: %s", e)

            # If no contacts from Contacts DB (or the paid tiers above), try
            # Blitz (person-specific lookup)
            # Skip if force_provider is set and it's not "blitz"
            # Per the cascade contract, an unverified Blitz email is NOT a
            # stopping point; the cascade continues to WizLeads and
            # BetterEnrich. We track whether Blitz produced a candidate that
            # we should fall through from.
            blitz_fall_through = False
            if not contacts and not _should_skip_provider("blitz", req.force_provider, req.selected_providers):
                try:
                    # Try to get company first
                    company = await contacts_client.company_by_domain(contacts_http, domain)
                    if company and company.get("linkedin_url"):
                        company_linkedin_url = company["linkedin_url"]
                        sources["company_linkedin"] = "contacts_db"

                    # Use Blitz person-specific enrichment (not domain cascade)
                    # Priority: linkedin_url > full_name+domain
                    blitz_result = None
                    blitz_mode = None  # Track which Blitz endpoint was used

                    if req.linkedin_url:
                        # Try Blitz by LinkedIn URL
                        blitz_result = await blitz_client.person_enrich_by_linkedin(
                            blitz_http,
                            linkedin_url=req.linkedin_url,
                        )
                        blitz_mode = "linkedin"
                    elif full_name and domain:
                        # Note: Blitz person_enrich requires linkedin_profile_url
                        # If not available, skip to BetterEnrich fallback
                        # Try Blitz anyway - it may work with just name+domain
                        try:
                            blitz_result = await blitz_client.person_enrich(
                                blitz_http,
                                full_name=full_name,
                                domain=domain,
                            )
                            blitz_mode = "person"
                        except Exception as e:
                            logger.debug("Blitz person enrich failed (expected if no LinkedIn): %s", e)
                            blitz_result = None

                    # Process Blitz result - handle both response formats
                    # Treat verified_email as acceptable; treat other emails
                    # as fall-through (do not stop the cascade).
                    if blitz_result and blitz_result.get("found"):
                        email = None
                        email_verified = False

                        if blitz_mode == "linkedin":
                            # Response format: { "found": true, "email": "...", "all_emails": [...] }
                            email = blitz_result.get("email") or (blitz_result.get("all_emails") or [None])[0]
                            # linkedin mode treats as verified (matches original behavior)
                            email_verified = bool(email)
                            if email:
                                contacts.append({
                                    "full_name": full_name or "",
                                    "first_name": req.first_name or "",
                                    "last_name": req.last_name or "",
                                    "title": "",
                                    "email": email,
                                    "linkedin_url": req.linkedin_url or "",
                                    "headline": "",
                                    "location_city": "",
                                    "location_country": "",
                                    "icp_tier": 1,
                                    "email_source": "blitz",
                                })
                        elif blitz_mode == "person":
                            # Response format: { "found": true, "person": { ... } }
                            person_obj = blitz_result.get("person", {})
                            emails = person_obj.get("emails", [])
                            verified_email = person_obj.get("verified_email", "")

                            if verified_email:
                                # Provider-acceptable — stop cascade at Blitz
                                email = verified_email
                                email_verified = True
                            elif emails:
                                # Unverified email — fall through, do NOT
                                # accept as final.
                                email = emails[0]
                                email_verified = False
                                blitz_fall_through = True
                                logger.info("Blitz returned unverified email %s in enhanced mode — cascade continues", email)

                            if email:
                                contacts.append({
                                    "full_name": person_obj.get("full_name", full_name or ""),
                                    "first_name": person_obj.get("first_name", ""),
                                    "last_name": person_obj.get("last_name", ""),
                                    "title": person_obj.get("headline", ""),
                                    "email": email,
                                    "linkedin_url": person_obj.get("linkedin_url", req.linkedin_url or ""),
                                    "headline": person_obj.get("headline", ""),
                                    "location_city": "",
                                    "location_country": "",
                                    "icp_tier": 1,
                                    "email_source": "blitz",
                                })

                        if contacts and email_verified:
                            sources["contacts"] = "blitz"
                            sources["emails"] = "blitz"
                        elif contacts and not email_verified:
                            # Unverified — do not advertise Blitz as the email
                            # source. Mark it as "blitz" tentatively but the
                            # cascade continues and BetterEnrich/WizLeads can
                            # overwrite the contact below.
                            sources["contacts"] = "blitz"

                except Exception as e:
                    logger.debug("Blitz person enrichment failed: %s", e)

            # Step 2.5: MoltSets best email (6th tier, 2026-10-14 order —
            # after blitz, before better_enrich/wizleads). The client checks
            # the cross-worker fair-use cooldown and the person miss-store
            # BEFORE any HTTP call, so a spent window costs zero latency.
            if (req.linkedin_url or ((full_name or req.first_name) and domain)) and not _should_skip_provider(
                "moltsets", req.force_provider, req.selected_providers
            ):
                first_name_mo = (req.first_name or "").strip() or (full_name.split(" ")[0] if full_name else "")
                last_name_mo = (req.last_name or "").strip() or (" ".join(full_name.split(" ")[1:]) if full_name and " " in full_name else "")
                if req.linkedin_url or (first_name_mo and last_name_mo and domain):
                    try:
                        mo_result = await moltsets_client.find_person_email(
                            blitz_http,
                            linkedin_url=req.linkedin_url or "",
                            first_name=first_name_mo,
                            last_name=last_name_mo,
                            company_domain=domain,
                        )
                        if mo_result is not None and not isinstance(mo_result, dict):
                            logger.warning(
                                "MoltSets provider error: %s", getattr(mo_result, "message", "")
                            )
                        elif isinstance(mo_result, dict) and mo_result.get("email"):
                            mo_email = mo_result["email"]
                            if contacts:
                                contacts[0]["email"] = mo_email
                                contacts[0]["email_source"] = "moltsets"
                            else:
                                contacts.append({
                                    "full_name": full_name or "",
                                    "first_name": first_name_mo,
                                    "last_name": last_name_mo,
                                    "title": "",
                                    "email": mo_email,
                                    "linkedin_url": req.linkedin_url or "",
                                    "headline": "",
                                    "location_city": "",
                                    "location_country": "",
                                    "icp_tier": 1,
                                    "email_source": "moltsets",
                                })
                            sources["contacts"] = "moltsets"
                            sources["emails"] = "moltsets"
                            logger.info("MoltSets found email in enhanced mode: %s (risk %s)",
                                        mo_email, mo_result.get("risk_score"))
                    except Exception as e:
                        logger.debug("MoltSets lookup failed in enhanced mode: %s", e)

            # Step 3: If still no email, try BetterEnrich V3 (7th tier since
            # the 2026-10-14 reorder — after moltsets, before wizleads).
            # BetterEnrich V3 requires both full_name and domain
            # Skip if force_provider is set and it's not "better_enrich"
            if full_name and domain and not _should_skip_provider("better_enrich", req.force_provider, req.selected_providers):
                # If no contacts found at all but we have full_name, try BetterEnrich V3 directly
                if not contacts:
                    try:
                        be_result = await better_enrich_client.find_work_email_v3(
                            blitz_http,
                            full_name=full_name,
                            company_domain=domain,
                            linkedin_url=req.linkedin_url,
                        )
                        if be_result and be_result.get("email"):
                            contacts.append({
                                "full_name": full_name,
                                "first_name": req.first_name or "",
                                "last_name": req.last_name or "",
                                "title": "",
                                "email": be_result.get("email"),
                                "linkedin_url": req.linkedin_url or "",
                                "headline": "",
                                "location_city": "",
                                "location_country": "",
                                "icp_tier": 1,
                                "email_source": "better_enrich",
                            })
                            sources["contacts"] = "better_enrich"
                            sources["emails"] = "better_enrich"
                            logger.info("BetterEnrich V3 found email for %s: %s", full_name, be_result.get("email"))
                    except Exception as e:
                        logger.debug("BetterEnrich V3 lookup failed: %s", e)

                # Also try to enhance existing contacts without emails
                for contact in contacts:
                    if not contact.get("email") and full_name:
                        try:
                            be_result = await better_enrich_client.find_work_email_v3(
                                blitz_http,
                                full_name=full_name,
                                company_domain=domain,
                                linkedin_url=req.linkedin_url,
                            )
                            if be_result and be_result.get("email"):
                                contact["email"] = be_result.get("email")
                                contact["email_source"] = "better_enrich"
                                sources["emails"] = "better_enrich"
                                logger.info("BetterEnrich V3 found email for %s: %s", full_name, be_result.get("email"))
                        except Exception as e:
                            logger.debug("BetterEnrich V3 lookup failed: %s", e)

            # Step 3.5: WizLeads catch-all (TERMINAL tier since 2026-10-14 —
            # after moltsets and better_enrich). WizLeads is eligible when
            # full_name (or first_name) + domain are present and the email is
            # still missing or only an unverified blitz/moltsets result is on
            # the row. Skip if force_provider is set and it's not "wizleads".
            wizleads_tried = False
            has_email_now = any(c.get("email") for c in contacts)
            should_try_wizleads = (not has_email_now or blitz_fall_through) and (
                (full_name or req.first_name) and domain
            ) and not _should_skip_provider("wizleads", req.force_provider, req.selected_providers)
            if should_try_wizleads:
                wizleads_tried = True
                first_name_wz = (req.first_name or "").strip() or (full_name.split(" ")[0] if full_name else "")
                last_name_wz = (req.last_name or "").strip() or (" ".join(full_name.split(" ")[1:]) if full_name and " " in full_name else "")
                # G3 (2026-10-10): single-token names must not reach WizLeads —
                # the API requires BOTH a first and a last name; an empty
                # last name burns a call on a guaranteed-bad lookup shape.
                if first_name_wz and last_name_wz:
                    try:
                        wl_result = await wizleads_client.find_email(
                            blitz_http,
                            first_name=first_name_wz,
                            last_name=last_name_wz,
                            website=domain,
                        )
                        if wl_result and wl_result.get("email"):
                            wz_email = wl_result["email"]
                            if contacts:
                                contacts[0]["email"] = wz_email
                                contacts[0]["email_source"] = "wizleads"
                            else:
                                contacts.append({
                                    "full_name": full_name or "",
                                    "first_name": first_name_wz,
                                    "last_name": last_name_wz,
                                    "title": "",
                                    "email": wz_email,
                                    "linkedin_url": req.linkedin_url or "",
                                    "headline": "",
                                    "location_city": "",
                                    "location_country": "",
                                    "icp_tier": 1,
                                    "email_source": "wizleads",
                                })
                            sources["contacts"] = "wizleads"
                            sources["emails"] = "wizleads"
                            logger.info("WizLeads found email in enhanced mode: %s", wz_email)
                    except Exception as e:
                        logger.debug("WizLeads lookup failed in enhanced mode: %s", e)

    finally:
        # Shared cascade clients are reused across requests — do NOT close here.
        _ENRICH_SEMAPHORE.release()

    # Sync to Contacts DB
    sync_result = {"synced": 0, "skipped": 0, "failed": 0}
    sync_status = "no_contacts_to_sync"
    if contacts:
        if contacts_writer.is_v2_enabled():
            try:
                sync_result, sync_status = await _run_contacts_writer_v2(
                    contacts, domain
                )
                logger.info("contacts_writer v2 sync result for %s: %s",
                            domain, sync_result)
            except contacts_writer.LoudFailure:
                raise
            except Exception as sync_err:
                logger.error("contacts_writer v2 failed for %s: %s",
                             domain, sync_err)
                sync_result = {"synced": 0, "skipped": 0, "failed": 1,
                               "error": str(sync_err), "records_queued": 0}
                sync_status = "failed"
        else:
            try:
                import csv
                import tempfile
                from pathlib import Path

                with tempfile.NamedTemporaryFile(mode='w', suffix='.csv', delete=False, newline='', encoding='utf-8') as tmpfile:
                    fieldnames = ["domain", "dm_full_name", "dm_first_name", "dm_last_name",
                                  "dm_title", "dm_email", "dm_linkedin_url"]
                    writer = csv.DictWriter(tmpfile, fieldnames=fieldnames)
                    writer.writeheader()
                    for contact in contacts:
                        if contact.get("email") and "@" in contact.get("email", ""):
                            writer.writerow({
                                "domain": domain,
                                "dm_full_name": contact.get("full_name", ""),
                                "dm_first_name": contact.get("first_name", ""),
                                "dm_last_name": contact.get("last_name", ""),
                                "dm_title": contact.get("title", ""),
                                "dm_email": contact.get("email", ""),
                                "dm_linkedin_url": contact.get("linkedin_url", ""),
                            })
                    tmp_path = Path(tmpfile.name)

                sync_result = sync_contacts.sync_enrichment_to_contacts(tmp_path)
                tmp_path.unlink()
            except Exception as e:
                logger.error("Failed to sync to Contacts DB: %s", e)
                sync_result = {"synced": 0, "skipped": 0, "failed": 1, "error": str(e)}

    if not contacts_writer.is_v2_enabled():
        if sync_result.get("failed", 0) > 0:
            sync_status = "failed"
        elif sync_result.get("synced", 0) > 0:
            sync_status = "success"
        else:
            sync_status = "no_contacts_to_sync"

    # Phase 1c (2026-07-21): by-company augment (flag-gated, additive).
    contacts = await _merge_by_company_into_contacts(contacts, domain, req.force_provider, req.source, limit=req.max_results)

    # SEG MX classification (domain-level, flag-gated; absent when flag off).
    seg_fields = await _seg_fields_for_domain(domain)

    return _strip_internal_fields_from_response({
        "domain": domain,
        "mode": mode,
        "company_linkedin_url": company_linkedin_url,
        "contacts": contacts,
        "contact_count": len(contacts),
        "data_sources": sources,
        "sync_to_contacts_db": {
            "status": sync_status,
            "records_synced": sync_result.get("synced", 0),
            "records_skipped": sync_result.get("skipped", 0),
            "records_failed": sync_result.get("failed", 0),
            "records_queued": sync_result.get("records_queued", 0),
        },
        **seg_fields,
    })


@router.get(
    "/enrich",
    summary="Unified enrichment endpoint (GET)",
    description="""
## Overview
Unified enrichment endpoint supporting multiple input types via query parameters.

## Query Parameters
- `domain`: Company domain (e.g., "google.com")
- `linkedin_url`: LinkedIn profile URL
- `full_name`: Full name of person
- `first_name`: First name
- `last_name`: Last name
- `max_results`: Maximum contacts to return (default: 5)
- `titles`: Optional comma-separated titles for fuzzy search (e.g., "CEO,CTO,HR" or "dentist,orthodontist,dmd")
    - Enables fuzzy matching against LinkedIn headlines
    - Leave empty for default business titles (Owner, CEO, VP, Director)
    - Max 50 titles supported
- `cascade_json`: Custom cascade as JSON string (advanced)
- `force_provider`: Force specific provider (contacts_db, blitz, better_enrich)
- `debug`: When true, returns full provider attempt details

## Flexible Input
All parameters are optional. The endpoint automatically detects the mode based on which fields have values:
- Domain only → domain_only mode
- LinkedIn only → linkedin_only mode
- Domain + Name/LinkedIn → enhanced mode

## Response
Returns enriched data with source tracking and sync status.
    """,
    response_description="Enriched domain data with contacts, sources, and sync status",
)
async def unified_enrich_get(
    domain: str = Query(None, description="Company domain (e.g., google.com)"),
    linkedin_url: str = Query(None, description="LinkedIn profile URL"),
    full_name: str = Query(None, description="Full name of person"),
    first_name: str = Query(None, description="First name"),
    last_name: str = Query(None, description="Last name"),
    max_results: int = Query(5, ge=1, le=10, description="Maximum contacts to return"),
    cascade_json: str = Query(None, description="Custom cascade as JSON string"),
    titles: str = Query(None, description="Simple titles filter (comma-separated, e.g., 'CEO,CTO,HR')"),
    force_provider: str = Query(None, description="Force specific provider: contacts_db, blitz, better_enrich"),
    selected_providers: str = Query(
        None,
        description=(
            "Comma-separated allowlist of providers (e.g., 'contacts_db,smartprospect'). "
            "Providers not in this list are skipped entirely. "
            "contacts_db is always allowed. Mutually exclusive with force_provider."
        ),
    ),
    source: str = Query(
        None,
        description=(
            "Optional Contacts DB source filter (e.g., 'outscraper'). When "
            "set, narrows the internal-DB by-company lookup to contacts "
            "tagged with that source only. NOT a cascade provider; ignored "
            "by the paid waterfall."
        ),
    ),
    debug: bool = Query(
        False,
        description=(
            "When true, the response `routing` block includes the full "
            "provider_attempts_json, providers_called, providers_skipped, "
            "final_email_status, and final_email_verification_source."
        ),
    ),
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    Unified enrichment endpoint via GET with query parameters.
    Reuses the same logic as POST endpoint.

    Title filtering:
    - Use 'titles' for simple comma-separated titles (e.g., titles=CEO,CTO,HR)
    - Use 'cascade_json' for full cascade control (advanced)
    - If neither provided, uses default 3-tier cascade
    """
    # Parse cascade from JSON string or convert titles to cascade
    cascade = None
    if cascade_json:
        try:
            cascade = json.loads(cascade_json)
        except json.JSONDecodeError:
            pass  # Ignore invalid JSON

    # Convert simple titles to cascade if provided
    if not cascade and titles:
        cascade = _titles_to_cascade(titles)

    # Parse selected_providers CSV query param into a list.
    # Empty/whitespace entries are dropped so "?selected_providers=" → None
    # (treated as "no filter" rather than "empty list, which would 400").
    selected_providers_list: Optional[list[str]] = None
    if selected_providers:
        parsed = [p.strip() for p in selected_providers.split(",") if p.strip()]
        if parsed:
            selected_providers_list = parsed

    # Convert to UnifiedEnrichRequest format
    req = UnifiedEnrichRequest(
        domain=domain,
        linkedin_url=linkedin_url,
        full_name=full_name,
        first_name=first_name,
        last_name=last_name,
        max_results=max_results,
        cascade=cascade,
        titles=titles,
        force_provider=force_provider,
        selected_providers=selected_providers_list,
        source=source,
    )

    # Call the POST handler logic (reuse by calling unified_enrich internally)
    # We'll manually invoke the same logic flow here to avoid duplication.
    # Response cache: repeat queries (same domain/name/mode) within TTL skip the
    # whole cascade AND the concurrency semaphore (~60% of traffic). Bypassed
    # for debug. See _enrich_cache_key / _enrich_cache_get / _enrich_cache_set.
    if ENRICH_RESPONSE_CACHE and not debug:
        _ckey = _enrich_cache_key(req)
        _cached = _enrich_cache_get(_ckey)
        if _cached is not None:
            _enrich_cache_record_hit()
            return _cached
        _enrich_cache_record_miss()
        _result = await _unified_enrich_logic(req, current_user, debug=debug)
        _enrich_cache_set(_ckey, _result)
        return _result
    return await _unified_enrich_logic(req, current_user, debug=debug)


async def _unified_enrich_logic(req: UnifiedEnrichRequest, current_user: dict, *, debug: bool = False):
    """
    Shared logic for both POST and GET endpoints.

    Args:
        req: UnifiedEnrichRequest with optional force_provider parameter
        current_user: Current authenticated user
        debug: When true, the response `routing` block includes the full
            provider_attempts_json (structured records) and audit fields.
            When false (default), the routing block is compact: only
            source_path, no_email_reason, and the legacy provider_attempts
            string list.

    force_provider: If set, only use that specific provider ("contacts_db", "blitz", "better_enrich")
    """
    # DEBUG: Log force_provider to verify it's being received
    logger.info("DEBUG _unified_enrich_logic: force_provider=%s (type=%s)", req.force_provider, type(req.force_provider).__name__)

    # Validate inputs - must have domain OR linkedin_url
    req.validate_inputs()

    # Arm the interactive cascade budget (2026-10-15 RCA: cold domains measured
    # 56s-132s with clients aborting). Re-armed at every executor entry so
    # sequential batch rows never inherit a stale deadline. Background jobs
    # never route through here. ENRICH_REQUEST_BUDGET_S=0 disables.
    from . import request_budget as _request_budget

    _request_budget.start_request_budget()

    # Validate selected_providers (allowlist). Mutually exclusive with
    # force_provider, must reference real provider names, cannot be empty.
    if req.selected_providers is not None:
        if req.force_provider:
            raise HTTPException(
                status_code=400,
                detail="force_provider and selected_providers are mutually exclusive. "
                       "Pick one: force_provider='blitz' (single) or "
                       "selected_providers=['contacts_db','smartprospect'] (subset).",
            )
        if not isinstance(req.selected_providers, list) or len(req.selected_providers) == 0:
            raise HTTPException(
                status_code=400,
                detail="selected_providers must be a non-empty list. "
                       f"Valid providers: {sorted(VALID_PROVIDERS)}",
            )
        invalid = [p for p in req.selected_providers if p not in VALID_PROVIDERS]
        if invalid:
            raise HTTPException(
                status_code=400,
                detail=f"Invalid provider(s) in selected_providers: {invalid}. "
                       f"Valid: {sorted(VALID_PROVIDERS)}",
            )
        logger.info(
            "DEBUG _unified_enrich_logic: selected_providers=%s (contacts_db always allowed)",
            req.selected_providers,
        )

    # Validate domain format if provided
    domain = ""
    if req.domain:
        domain = identifier_utils.normalize_domain(req.domain)
        if not domain:
            raise HTTPException(status_code=400, detail="Invalid domain format")

    # Normalize person-name inputs once (G14, 2026-10-10): whitespace-only
    # values must not pass `full_name and domain` gates. Mirrors the
    # derivation block in pipeline.route_enrichment (same as the POST
    # handler): compose full_name from first+last when full_name is empty,
    # split first/last from full_name when they are empty.
    req.full_name = (req.full_name or "").strip()
    req.first_name = (req.first_name or "").strip()
    req.last_name = (req.last_name or "").strip()
    full_name = req.full_name
    if full_name:
        _name_parts = full_name.split(" ", 1)
        if not req.first_name and _name_parts:
            req.first_name = _name_parts[0]
        if not req.last_name and len(_name_parts) > 1:
            req.last_name = _name_parts[1]
    elif req.first_name or req.last_name:
        full_name = " ".join(p for p in (req.first_name, req.last_name) if p)

    # Determine input mode based on which fields have values
    # linkedin_only: only LinkedIn URL provided (no domain)
    # domain_only: only domain provided (no person info)
    # enhanced: domain + person info (name or LinkedIn)
    if req.linkedin_url and not domain:
        mode = "linkedin_only"
    elif not full_name and not req.linkedin_url and domain:
        mode = "domain_only"
    else:
        mode = "enhanced"

    logger.info("Unified enrich GET: domain=%s, linkedin=%s, mode=%s, user=%s",
                domain, bool(req.linkedin_url), mode, current_user.get("email"))

    # Create HTTP clients
    await _acquire_enrich_slot()
    blitz_http = _get_blitz_http()
    contacts_http = _get_contacts_http()

    domain_semaphore = asyncio.Semaphore(pipeline.DOMAIN_CONCURRENCY)
    email_semaphore = asyncio.Semaphore(pipeline.EMAIL_CONCURRENCY)

    try:
        if mode in ("linkedin_only", "enhanced"):
            # Single routing function decides provider order. The legacy
            # linkedin_only/enhanced branches in this function used to copy-paste
            # their own contacts_db -> blitz -> better_enrich cascades; both are
            # now driven by pipeline.route_enrichment / run_enrichment_route.
            contacts: list[dict[str, Any]] = []
            sources = {"company_linkedin": "not_found", "contacts": "not_found", "emails": "not_found"}
            company_linkedin_url = ""

            # Enhanced mode used to fetch company LinkedIn via Contacts DB
            # before running the person cascade. Preserve that side effect so
            # downstream consumers still see company_linkedin_url in the
            # response, but only when force_provider doesn't forbid contacts_db.
            if mode == "enhanced" and domain and not _should_skip_provider("contacts_db", req.force_provider, req.selected_providers):
                try:
                    company = await contacts_client.company_by_domain(contacts_http, domain)
                    if company and company.get("linkedin_url"):
                        company_linkedin_url = company.get("linkedin_url", "")
                        sources["company_linkedin"] = "contacts_db"
                except Exception as e:
                    logger.debug("Contacts DB company lookup failed: %s", e)

            # Best-effort name enrichment from Contacts DB so the response
            # contact dict is populated even when no email is found. This
            # mirrors the legacy behaviour of populating name fields before
            # the email cascade. Skipped when force_provider forbids it, and
            # (G8, 2026-10-10) when no linkedin_url is present — enhanced
            # name+domain-only requests used to fire an empty-string lookup
            # here. The routed cascade below re-queries contacts_db by
            # linkedin when the URL exists; this pre-step is kept only for
            # its name/title backfill side effect.
            if req.linkedin_url and not _should_skip_provider("contacts_db", req.force_provider, req.selected_providers):
                try:
                    person = await contacts_client.person_by_linkedin(
                        contacts_http, req.linkedin_url or ""
                    )
                    if person:
                        first_bf, last_bf, title_bf = pipeline._backfill_person_identity(person)
                        contacts.append({
                            "full_name": person.get("full_name", "") or full_name,
                            "first_name": first_bf,
                            "last_name": last_bf,
                            "title": title_bf,
                            "email": person.get("email", "") or "",
                            "linkedin_url": req.linkedin_url or "",
                            "headline": person.get("headline", ""),
                            "location_city": person.get("location_city", ""),
                            "location_country": person.get("location_country", ""),
                            # Stored phone (2026-10-28).
                            "phone": str(person.get("phone") or "").strip(),
                            "icp_tier": 1,
                            "email_source": "contacts_db_email" if person.get("email") else "not_found",
                        })
                        if person.get("email"):
                            sources["contacts"] = "contacts_db"
                            sources["emails"] = "contacts_db_email"
                except Exception as e:
                    logger.debug("Contacts DB person lookup failed: %s", e)

            # Single routing decision for the email cascade.
            route = pipeline.route_enrichment(
                linkedin_url=req.linkedin_url or "",
                phone=req.phone or "",
                full_name=full_name,
                first_name=req.first_name or "",
                last_name=req.last_name or "",
                domain=domain,
                company_name=req.company_name or "",
                force_provider=req.force_provider,
                selected_providers=req.selected_providers,
            )
            route_result = await pipeline.run_enrichment_route(
                route,
                blitz_http,
                contacts_http,
                email_semaphore,
                validate_email=req.validate_email,
                force_provider=req.force_provider or "",
                job_id=f"api_{current_user.get('id', 'anon')}_{uuid.uuid4().hex[:8]}",
                row_index=0,
                emit_logs=True,
                **_forward_compat_kwargs(
                    pipeline.run_enrichment_route,
                    exact_titles=req.exact_titles,
                    include_phone=req.include_phone,
                    phone_for_all=req.phone_for_all,
                ),
            )

            # Update the (possibly empty) contact dict with the routing result.
            if route_result.get("email"):
                if not contacts:
                    contacts.append({
                        "full_name": full_name,
                        "first_name": req.first_name or "",
                        "last_name": req.last_name or "",
                        "title": "",
                        "email": "",
                        "linkedin_url": req.linkedin_url or "",
                        "headline": "",
                        "location_city": "",
                        "location_country": "",
                        "icp_tier": 1,
                    })
                contacts[0]["email"] = route_result["email"]
                contacts[0]["email_source"] = route_result.get("source", "not_found")
                sources["emails"] = route_result.get("source", "not_found")
                if sources.get("contacts") in (None, "", "not_found"):
                    sources["contacts"] = route_result.get("source", "not_found")

            # Sync to Contacts DB (enhanced mode only, mirroring legacy behaviour).
            sync_result: dict[str, Any] = {"synced": 0, "skipped": 0, "failed": 0}
            sync_status = "no_contacts_to_sync"
            if mode == "enhanced" and contacts:
                if contacts_writer.is_v2_enabled():
                    try:
                        sync_result, sync_status = await _run_contacts_writer_v2(
                            contacts, domain
                        )
                        logger.info("contacts_writer v2 sync result for %s: %s",
                                    domain, sync_result)
                    except contacts_writer.LoudFailure:
                        raise
                    except Exception as sync_err:
                        logger.warning("contacts_writer v2 failed for %s: %s",
                                       domain, sync_err)
                        sync_result = {"synced": 0, "skipped": 0, "failed": 1,
                                       "error": str(sync_err), "records_queued": 0}
                        sync_status = "failed"
                else:
                    try:
                        with tempfile.NamedTemporaryFile(
                            mode="w", suffix=".csv", delete=False, newline=""
                        ) as tmp:
                            fieldnames = [
                                "domain", "dm_email", "dm_full_name", "dm_first_name",
                                "dm_last_name", "dm_linkedin_url", "dm_title",
                            ]
                            writer = csv.DictWriter(tmp, fieldnames=fieldnames)
                            writer.writeheader()
                            for c in contacts:
                                writer.writerow({
                                    "domain": domain,
                                    "dm_email": c.get("email", ""),
                                    "dm_full_name": c.get("full_name", ""),
                                    "dm_first_name": c.get("first_name", ""),
                                    "dm_last_name": c.get("last_name", ""),
                                    "dm_linkedin_url": c.get("linkedin_url", ""),
                                    "dm_title": c.get("title", ""),
                                })
                            tmp_path = Path(tmp.name)
                        sync_result = sync_contacts.sync_enrichment_to_contacts(tmp_path)
                        sync_status = "success"
                        logger.info("Enhanced mode sync result for %s: %s", domain, sync_result)
                    except Exception as sync_err:
                        logger.warning("Enhanced mode sync failed for %s: %s", domain, sync_err)
                        sync_status = "failed"
                        sync_result = {"synced": 0, "skipped": 0, "failed": 1, "error": str(sync_err)}
                    finally:
                        if "tmp_path" in dir() and tmp_path.exists():
                            tmp_path.unlink(missing_ok=True)
            elif mode == "linkedin_only" and contacts:
                # linkedin_only has no domain — contacts_writer needs domain
                # for the person/company split, so mark as no_contacts_to_sync
                # rather than fabricating success. Fix applies to both v2
                # and legacy paths.
                sync_status = "no_contacts_to_sync"
                sync_result = {"synced": 0, "skipped": len(contacts), "failed": 0, "records_queued": 0}

            # Record source stats for API-only call
            _record_unified_enrich_stats(contacts, domain, current_user)

            # SEG MX classification (domain-level, flag-gated; absent when
            # flag off — and always absent for linkedin_only, which has no
            # domain to classify).
            seg_fields = await _seg_fields_for_domain(domain)

            return _strip_internal_fields_from_response({
                "domain": domain,
                "mode": mode,
                "company_linkedin_url": company_linkedin_url,
                "contacts": contacts,
                "contact_count": len(contacts),
                "data_sources": sources,
                "routing": _build_routing_response(
                    route, route_result, debug=debug
                ),
                "sync_to_contacts_db": {
                    "status": sync_status,
                    "records_synced": sync_result.get("synced", 0),
                    "records_skipped": sync_result.get("skipped", 0),
                    "records_failed": sync_result.get("failed", 0),
                    "records_queued": sync_result.get("records_queued", 0),
                },
                **seg_fields,
            })


        # For domain_only mode only, call the pipeline
        # Build contact params
        contact_params = {
            "full_name": full_name,
            "first_name": req.first_name,
            "last_name": req.last_name,
            "linkedin_url": req.linkedin_url,
            "max_results": req.max_results,
        }

        async def get_company_linkedin():
            """Get company LinkedIn URL."""
            # Try Contacts DB first
            try:
                company = await contacts_client.company_by_domain(contacts_http, domain)
                if company and company.get("linkedin_url"):
                    return company.get("linkedin_url"), "contacts_db"
            except Exception as e:
                logger.warning("Contacts DB company lookup failed: %s", e)

            # Try Blitz API
            try:
                blitz_result = await blitz_client.domain_to_linkedin(blitz_http, domain)
                if blitz_result and blitz_result.get("company_linkedin_url"):
                    return blitz_result.get("company_linkedin_url"), "blitz"
            except Exception as e:
                logger.warning("Blitz domain→LinkedIn failed: %s", e)

            return "", "not_found"

        async def get_decision_makers(company_linkedin_url: Optional[str] = None):
            """Get decision maker contacts.

            ``company_linkedin_url``: pass the value already resolved by
            ``get_company_linkedin()`` so the Contacts DB company_by_domain +
            Blitz domain_to_linkedin lookups run ONCE per request instead of
            twice (G9, 2026-10-10). None → resolve here (standalone
            behaviour, kept for callers that have no pre-resolved value).
            """
            # Use custom cascade if provided, otherwise use default
            cascade = req.cascade if req.cascade else blitz_client.DEFAULT_CASCADE
            has_custom_cascade = req.cascade is not None

            # Get company LinkedIn URL first (required for Blitz waterfall)
            if company_linkedin_url is None:
                company_linkedin_url = ""
                try:
                    # Try Contacts DB first for company lookup
                    company = await contacts_client.company_by_domain(contacts_http, domain)
                    if company and company.get("linkedin_url"):
                        company_linkedin_url = company.get("linkedin_url")
                    else:
                        # Fall back to Blitz domain → LinkedIn
                        blitz_result = await blitz_client.domain_to_linkedin(blitz_http, domain)
                        if blitz_result and blitz_result.get("company_linkedin_url"):
                            company_linkedin_url = blitz_result.get("company_linkedin_url")
                except Exception as e:
                    logger.warning("Company LinkedIn lookup failed: %s", e)

            # If no custom cascade specified, try Contacts DB contacts first
            # Skip if force_provider is set and it's not "contacts_db"
            if not has_custom_cascade and not _should_skip_provider("contacts_db", req.force_provider, req.selected_providers):
                try:
                    contacts_data = await contacts_client.company_contacts_enriched(
                        contacts_http, domain, req.max_results
                    )
                    if contacts_data:
                        return contacts_data, "contacts_db"
                except Exception as e:
                    logger.warning("Contacts DB contacts lookup failed: %s", e)

            # Try Blitz API waterfall (requires company LinkedIn URL)
            # Skip if force_provider is set and it's not "blitz"
            if company_linkedin_url and not _should_skip_provider("blitz", req.force_provider, req.selected_providers):
                try:
                    blitz_response = await blitz_client.waterfall_icp_search(
                        blitz_http, company_linkedin_url, cascade, req.max_results
                    )
                    # Blitz returns {results: [{person: {...}, icp: {...}, ranking: N}, ...], ...}
                    # Extract the person data from each result
                    if blitz_response and blitz_response.get("results"):
                        extracted_results = []
                        for result in blitz_response["results"]:
                            person = result.get("person", {})
                            # Backfill first/last from full_name + try alt title field names.
                            first_bf, last_bf, title_bf = pipeline._backfill_person_identity(person)
                            # Extract person fields from nested structure
                            extracted_results.append({
                                "full_name": person.get("full_name", ""),
                                "first_name": first_bf,
                                "last_name": last_bf,
                                "title": title_bf,
                                "headline": person.get("headline", ""),
                                "linkedin_url": person.get("linkedin_url", ""),
                                "location": person.get("location", {}),
                            })
                        return extracted_results, "blitz"
                except Exception as e:
                    logger.warning("Blitz waterfall ICP failed: %s", e)

            # LeadOcean domain→people discovery (phase 2, 2026-11-07):
            # TERMINAL discovery tier — domain-keyed (works when no company
            # LinkedIn URL resolved, unlike the Blitz waterfall above) and
            # billed on the untouched 25M/month search window, not the
            # 1M/day enrich wall. Rows carry no addresses (has_email flags
            # only) — the per-person cascade below resolves every email.
            if not _should_skip_provider("leadocean", req.force_provider, req.selected_providers):
                try:
                    _lo_result = await leadocean_client.search_company_people(
                        blitz_http, domain, max_people=req.max_results or 25,
                    )
                    if _lo_result and _lo_result.get("people"):
                        return [
                            {
                                "full_name": p.get("full_name", ""),
                                "first_name": p.get("first_name", ""),
                                "last_name": p.get("last_name", ""),
                                "title": p.get("title", ""),
                                "headline": p.get("headline", ""),
                                "linkedin_url": p.get("linkedin_url", ""),
                                "location": {
                                    "city": p.get("city", ""),
                                    "country_code": p.get("country_code", ""),
                                },
                            }
                            for p in _lo_result["people"]
                        ], "leadocean"
                except Exception as e:
                    logger.warning("LeadOcean domain-people discovery failed: %s", e)

            return [], "not_found"

        async def find_email_for_person(
            person_linkedin: str,
            person_name: str,
            person_first_name: str = "",
            person_last_name: str = "",
            pre_resolved_getleads: Optional[dict] = None,
        ):
            """Find email for a person using the unified routing layer.

            Delegates to `pipeline.route_enrichment` /
            `pipeline.run_enrichment_route` so the per-person cascade is
            Contacts DB -> ... -> Blitz -> MoltSets -> BetterEnrich ->
            WizLeads (2026-10-14 order), with the same eligibility rules
            and `force_provider` semantics as the `linkedin_only` and
            `enhanced` modes in this function.

            When the contact has both name splits and a domain (the
            normal case for a decision maker returned by
            `company_contacts_enriched` or the Blitz waterfall), the
            route is built from name+domain so the full 4-provider
            cascade is reachable. When the contact only has a
            LinkedIn URL, the LinkedIn-first cascade is used.

            Returns (email, source, route_result) so the caller can also
            surface the routing block in the response.
            """
            # Pass the person's LinkedIn URL THROUGH when present (phase 2,
            # 2026-11-07). With URL + name splits + domain, route_enrichment
            # builds the linkedin_first SUPERSET: LinkedIn-keyed steps first
            # (contacts_db-by-li, QE, LeadOcean, GetLeads, blitz, moltsets),
            # then the full name+domain fallback arm (incl. WizLeads +
            # BetterEnrich — the old "name+domain only" comment was stale:
            # both appear in the linkedin_first fallback too). Without this,
            # LeadOcean's own email tier was unreachable for the people its
            # domain→people discovery found (they always carry a LinkedIn
            # URL), and any other LinkedIn-bearing discovered person skipped
            # the LinkedIn-keyed tiers this surface's sibling (the CSV
            # pipeline's _resolve_email_for_person) already runs.
            route = pipeline.route_enrichment(
                linkedin_url=person_linkedin or "",
                full_name=person_name or "",
                first_name=person_first_name or "",
                last_name=person_last_name or "",
                domain=domain or "",
                force_provider=req.force_provider,
                selected_providers=req.selected_providers,
            )
            route_result = await pipeline.run_enrichment_route(
                route,
                blitz_http,
                contacts_http,
                email_semaphore,
                validate_email=req.validate_email,
                force_provider=req.force_provider or "",
                job_id=f"api_{current_user.get('id', 'anon')}_{uuid.uuid4().hex[:8]}",
                row_index=0,
                emit_logs=True,
                pre_resolved_getleads=pre_resolved_getleads,
                **_forward_compat_kwargs(
                    pipeline.run_enrichment_route,
                    exact_titles=req.exact_titles,
                    include_phone=req.include_phone,
                    phone_for_all=req.phone_for_all,
                ),
            )
            email = route_result.get("email", "") or ""
            source = route_result.get("source", "not_found") or "not_found"
            return email, source, route_result

        # Execute the workflow. G9 (2026-10-10): resolve the company LinkedIn
        # URL ONCE and hand it to get_decision_makers — it previously re-ran
        # the same contacts_db + blitz domain→LinkedIn resolution internally.
        company_linkedin_url, company_source = await get_company_linkedin()
        contacts_list, contacts_source = await get_decision_makers(company_linkedin_url)

        # Determine email sources
        email_source_db = contacts_source if contacts_source == "contacts_db" else "not_found"

        # Initialize sources dict - will be updated by BetterEnrich if used
        sources = {"company_linkedin": "not_found", "contacts": "not_found", "emails": "not_found"}

        # Track the per-person routing blocks so the final response can
        # surface a representative `routing` block (matching the format
        # the linkedin_only/enhanced branch already returns).
        last_route: dict[str, Any] = {}
        last_route_result: dict[str, Any] = {}

        # Phase 3 (batch coverage): GetLeads pre-pass for the per-DM loop.
        #
        # When 2+ decision makers have splittable first+last names and
        # getleads is not restricted (force_provider / selected_providers),
        # resolve ALL of them in a single find_emails_batch() call instead of
        # N single find_email() calls inside the loop below. The domain is
        # constant per request, so the pre-resolved map is keyed by
        # (first_name.lower(), last_name.lower()); duplicate names are
        # last-wins (same person → same expected email). On any failure the
        # map stays empty and every DM falls back to the normal single-call
        # cascade — zero behavior change.
        pre_resolved_by_contact: dict[tuple[str, str], dict[str, Any]] = {}
        dm_batch_candidates: list[tuple[str, str]] = []
        for contact in contacts_list[:req.max_results]:
            _dm_full = contact.get("full_name", "") or ""
            _dm_first = contact.get("first_name", "") or (_dm_full.split(" ")[0] if _dm_full else "")
            _dm_last = contact.get("last_name", "") or (
                " ".join(_dm_full.split(" ")[1:]) if " " in _dm_full else ""
            )
            if _dm_first.strip() and _dm_last.strip() and domain:
                dm_batch_candidates.append((_dm_first.strip(), _dm_last.strip()))
        if (
            len(dm_batch_candidates) >= 2
            and not _should_skip_provider("getleads", req.force_provider, req.selected_providers)
        ):
            try:
                dm_batch_payload = [
                    {"firstName": first, "lastName": last, "companyDomain": domain}
                    for first, last in dm_batch_candidates
                ]
                dm_batch_results = await getleads_client.find_emails_batch(
                    blitz_http, dm_batch_payload
                )
                for (first, last), result in zip(dm_batch_candidates, dm_batch_results):
                    if isinstance(result, dict) and result.get("email"):
                        pre_resolved_by_contact[(first.lower(), last.lower())] = result
                    elif isinstance(result, dict):
                        # Known miss — store the empty-email marker so the
                        # per-DM loop skips the single call (strictly 1
                        # GetLeads call per person per request).
                        pre_resolved_by_contact[(first.lower(), last.lower())] = {"email": ""}
                if dm_batch_results:
                    logger.info(
                        "GetLeads domain_only pre-pass for %s: %d/%d pre-resolved",
                        domain, len(pre_resolved_by_contact), len(dm_batch_candidates),
                    )
            except Exception as gl_exc:
                logger.debug(
                    "GetLeads domain_only pre-pass failed for %s: %s — per-DM single calls",
                    domain, gl_exc,
                )
                pre_resolved_by_contact = {}

        # For each contact, try to find email
        enriched_contacts = []
        for contact in contacts_list[:req.max_results]:
            # Null-safe identity fields: contacts_db rows can carry explicit
            # nulls (full_name=None passes straight through .get()'s default),
            # which crashed the GetLeads pre-pass key lookup below with
            # TypeError until 2026-09-18. Mirrors the dm_batch_candidates
            # loop's `or ""` normalization.
            person_name = contact.get("full_name") or ""
            person_linkedin = contact.get("linkedin_url") or ""
            person_first_name = contact.get("first_name") or ""
            person_last_name = contact.get("last_name") or ""

            # Per-DM GetLeads batch result (None → normal single-call cascade;
            # an empty-email dict → stored batch miss, single call skipped).
            _dm_pre_gl = None
            if pre_resolved_by_contact:
                _dm_key_first = (person_first_name or "").strip() or (
                    person_name.split(" ")[0].strip() if person_name else ""
                )
                _dm_key_last = (person_last_name or "").strip() or (
                    " ".join(person_name.split(" ")[1:]).strip() if " " in person_name else ""
                )
                _dm_pre_gl = pre_resolved_by_contact.get(
                    (_dm_key_first.lower(), _dm_key_last.lower())
                )

            email, email_src, route_result = await find_email_for_person(
                person_linkedin,
                person_name,
                person_first_name=person_first_name,
                person_last_name=person_last_name,
                pre_resolved_getleads=_dm_pre_gl,
            )
            last_route_result = route_result
            if email:
                last_route = {
                    "mode": route_result.get("mode", ""),
                    "source_path": route_result.get("source_path", ""),
                    "no_email_reason": route_result.get("no_email_reason", ""),
                }

            enriched_contacts.append({
                "full_name": contact.get("full_name", ""),
                "first_name": contact.get("first_name", ""),
                "last_name": contact.get("last_name", ""),
                "title": contact.get("title", ""),
                "email": email,
                "linkedin_url": contact.get("linkedin_url", ""),
                "headline": contact.get("headline", ""),
                "location_city": contact.get("location_city", ""),
                "location_country": contact.get("location_country", ""),
                "icp_tier": contact.get("icp_tier", 0),
                # Stored phone from core.phone (2026-10-28) — the contacts_db
                # discovery contact carries it straight from the API.
                "phone": str(contact.get("phone") or "").strip(),
                "email_source": email_src,
            })

        # If no contacts found with current provider, try BetterEnrich company email
        # This is for when force_provider=better_enrich and we want to get company email
        if not enriched_contacts and not _should_skip_provider("better_enrich", req.force_provider, req.selected_providers):
            try:
                be_result = await better_enrich_client.find_company_email(
                    blitz_http,
                    website=domain,
                )
                if be_result and be_result.get("email"):
                    enriched_contacts.append({
                        "full_name": "",
                        "first_name": "",
                        "last_name": "",
                        "title": "",
                        "email": be_result.get("email"),
                        "linkedin_url": "",
                        "headline": "",
                        "location_city": "",
                        "location_country": "",
                        "icp_tier": 0,
                        "email_source": "better_enrich_company",
                    })
                    sources["contacts"] = "better_enrich_company"
                    sources["emails"] = "better_enrich_company"
                    logger.info("BetterEnrich company email found for %s: %s", domain, be_result.get("email"))
            except Exception as e:
                logger.debug("BetterEnrich company email lookup failed for %s: %s", domain, e)

        # (G18, 2026-10-10) The "enhanced mode retry" block that lived here
        # was unreachable dead code: the `mode in ("linkedin_only", "enhanced")`
        # branch above returns unconditionally, so this point is only reached
        # in domain_only mode — where mode == "enhanced" is never true and
        # req.linkedin_url is empty by mode definition. Deleted.

        # Sync to Contacts DB
        sync_result = {"synced": 0, "skipped": 0, "failed": 0}
        sync_status = "no_contacts_to_sync"
        if enriched_contacts:
            if contacts_writer.is_v2_enabled():
                try:
                    sync_result, sync_status = await _run_contacts_writer_v2(
                        enriched_contacts, domain)
                except contacts_writer.LoudFailure:
                    raise
                except Exception as v2_err:
                    logger.error("contacts_writer v2 sync failed for %s: %s", domain, v2_err)
                    sync_result = {"synced": 0, "skipped": 0, "failed": 1,
                                   "records_queued": 0, "error": str(v2_err)}
                    sync_status = "failed"
            else:
                synced_count = 0
                failed_count = 0
                skipped_count = 0

                for contact in enriched_contacts:
                    # Only sync contacts that have email
                    if not contact.get("email"):
                        skipped_count += 1
                        continue

                    try:
                        # Prepare payload for /v1/contact/upsert
                        contact_email = contact.get("email", "")
                        if not contact_email:
                            logger.debug("Skipping sync - no email for contact: %s", contact.get("full_name"))
                            skipped_count += 1
                            continue

                        # Only include linkedin_url if it contains 'linkedin.com' (API requirement)
                        linkedin_url = contact.get("linkedin_url", "") or ""
                        if linkedin_url and "linkedin.com" not in linkedin_url:
                            linkedin_url = ""  # API validates linkedin_url must contain 'linkedin.com'

                        payload = {
                            "email": contact_email,
                            "domain": domain,
                            "full_name": contact.get("full_name", "") or "",
                            "first_name": contact.get("first_name", "") or "",
                            "last_name": contact.get("last_name", "") or "",
                            "title": contact.get("title", "") or "",
                            "linkedin_url": linkedin_url,
                        }

                        logger.debug("Syncing contact to contacts API: %s", payload)

                        # Acquire rate limit before upsert to respect 75 RPS limit
                        await contacts_client._acquire_upsert_rate_limit()

                        # Call contacts API upsert with auth header
                        contacts_token = os.getenv("CONTACTS_API_TOKEN", "")
                        resp = await contacts_http.post(
                            "https://leadsdatabase.cc/v1/contact/upsert",
                            json=payload,
                            headers={
                                "Authorization": f"Bearer {contacts_token}",
                                "Content-Type": "application/json",
                            },
                            timeout=15.0,
                        )
                        logger.debug("Contacts API response status: %d, body: %s", resp.status_code, resp.text[:500])
                        resp.raise_for_status()
                        synced_count += 1
                    except httpx.HTTPStatusError as e:
                        logger.warning("HTTP error syncing contact %s: status=%d, body=%s", contact.get("email"), e.response.status_code, e.response.text[:200])
                        failed_count += 1
                    except Exception as e:
                        logger.warning("Failed to sync contact %s: %s", contact.get("email"), e)
                        failed_count += 1

                sync_result = {
                    "synced": synced_count,
                    "skipped": skipped_count,
                    "failed": failed_count,
                }
                if synced_count > 0:
                    sync_status = "success"
                elif failed_count > 0:
                    sync_status = "failed"
                else:
                    sync_status = "no_contacts_to_sync"

        # Only use defaults if sources weren't already set by BetterEnrich
        if sources.get("emails") in ("not_found", None):
            sources["emails"] = email_source_db
        if sources.get("contacts") in ("not_found", None):
            sources["contacts"] = contacts_source
        if sources.get("company_linkedin") in ("not_found", None):
            sources["company_linkedin"] = company_source

        # Record source stats for API-only call
        _record_unified_enrich_stats(enriched_contacts, domain, current_user)

        # SEG MX classification (domain-level, flag-gated; absent when flag off).
        seg_fields = await _seg_fields_for_domain(domain)

        return _strip_internal_fields_from_response({
            "domain": domain,
            "mode": mode,
            "company_linkedin_url": company_linkedin_url,
            "contacts": enriched_contacts,
            "contact_count": len(enriched_contacts),
            "data_sources": sources,
            "routing": _build_routing_response(
                last_route if last_route else {"mode": mode or "", "steps": []},
                last_route_result if last_route_result else (
                    # P1 visibility fix: when domain_only mode found 0 contacts,
                    # surface what was actually attempted instead of returning
                    # an empty routing block. Without this, users see
                    # provider_attempts=[] and reasonably conclude the system
                    # didn't try anything — actually it tried Contacts DB +
                    # Blitz at the company level but couldn't find DMs.
                    _build_domain_only_fallback_route_result(
                        sources, company_linkedin_url
                    ) if mode == "domain_only" else {}
                ),
                debug=debug,
            ),
            "sync_to_contacts_db": {
                "status": sync_status,
                "records_synced": sync_result.get("synced", 0),
                "records_skipped": sync_result.get("skipped", 0),
                "records_failed": sync_result.get("failed", 0),
            },
            **seg_fields,
        })

    finally:
        # Shared cascade clients are reused across requests — do NOT close here.
        _ENRICH_SEMAPHORE.release()


# ---------------------------------------------------------------------------
# QuickEnrich direct endpoint (2026-10-13) — QE-only fast path
#
# Thin wrapper over the POST /enrich executor (unified_enrich) with
# force_provider="quickenrich":
# one call → QuickEnrich employee-search (person) or dataset-search (domain
# decision-makers), normalized contacts, and the standard contacts_writer
# write-back with the sync_to_contacts_db receipt. On the GTM Unlimited plan
# (5800/5800 RPM shared lanes) this is the fastest paid path in the platform.
# Optional validate_emails=true adds a MailTester pass: emails whose code is not in
# the accepted set (default "ok") are dropped from the response; hard-invalid
# ("ko") emails are additionally poisoned in the Contacts DB via
# mark_email_invalid (mark-not-delete, matching the cascade's policy).
# ---------------------------------------------------------------------------

_QUICKENRICH_ENDPOINT_MAX_DOMAINS = int(
    os.getenv("QUICKENRICH_ENDPOINT_MAX_DOMAINS", "25")
)
_QUICKENRICH_BATCH_CONCURRENCY = int(
    os.getenv("QUICKENRICH_BATCH_CONCURRENCY", "5")
)


class QuickEnrichDirectRequest(BaseModel):
    """Request model for POST /api/enrichment/quickenrich.

    Single lookup: pass ONE of
        - domain (+ optional full_name for a specific person)
        - linkedin_url (person email via employee-search)
    Batch lookup: pass domains (list, deduplicated, max
    QUICKENRICH_ENDPOINT_MAX_DOMAINS); cannot be combined with other fields.

    titles: comma-separated decision-maker titles for domain mode
        (default cascade tiers apply when omitted; local strict-title gate
        still filters the results).
    validate_emails: run MailTester on every returned email; non-accepted
        codes (default policy accepts "ok" only) are dropped from the
        response, hard-invalid ("ko") emails are marked invalid in the
        Contacts DB.
    allow_catch_all: with validate_emails, keep "mb" (catch-all) emails
        instead of dropping them — many deliverable business inboxes are
        catch-all; "ko" is still always dropped and poisoned.
    """

    domain: Optional[str] = None
    domains: Optional[list[str]] = None
    full_name: Optional[str] = None
    linkedin_url: Optional[str] = None
    titles: Optional[str] = None
    max_results: int = 5
    validate_emails: bool = False
    allow_catch_all: bool = False

    class Config:
        schema_extra = {
            "examples": [
                {"domain": "stripe.com"},
                {"domain": "stripe.com", "full_name": "Patrick Collison"},
                {"linkedin_url": "https://www.linkedin.com/in/patrickcollison"},
                {"domains": ["stripe.com", "linear.app", "vercel.com"]},
                {"domain": "stripe.com", "titles": "CEO,CTO,Founder"},
                {"domain": "stripe.com", "validate_emails": True},
                {"domain": "vercel.com", "validate_emails": True, "allow_catch_all": True},
            ]
        }


def _quickenrich_endpoint_available() -> bool:
    """True when QuickEnrich can serve requests (key + kill switches)."""
    return (
        quickenrich_client.is_configured()
        and os.environ.get("ENABLE_QUICKENRICH", "true").lower() == "true"
        and providers.is_provider_enabled("quickenrich")
    )


def _quickenrich_validation_summary(counts: dict) -> dict:
    return {
        "validator": "mailtester",
        "validated": counts.get("validated", 0),
        "accepted": counts.get("accepted", 0),
        "dropped_policy_rejected": counts.get("mb", 0),
        "dropped_invalid": counts.get("ko", 0),
        "unavailable": counts.get("unavailable", 0),
    }


async def _quickenrich_validate_contacts(
    contacts: list, domain: Optional[str], *, allow_catch_all: bool = False
) -> tuple[list, dict]:
    """MailTester-validate QuickEnrich contacts.

    Returns (kept_contacts, summary). Contacts whose email codes outside the
    accepted set are dropped; "ko" emails are additionally poisoned in the
    Contacts DB (mark_email_invalid). "mb" (catch-all) is policy-rejected
    unless allow_catch_all=True — many deliverable business inboxes are
    catch-all. MailTester unavailability fails OPEN (contact kept,
    validation_status "unknown") — same policy as the cascade.
    """
    kept: list = []
    counts = {"validated": 0, "accepted": 0, "mb": 0, "ko": 0, "unavailable": 0}
    async with httpx.AsyncClient(timeout=_ENRICH_HTTP_TIMEOUT) as http:
        for contact in contacts or []:
            email = (contact or {}).get("email") or ""
            if not email:
                kept.append(contact)
                continue
            try:
                result = await mailtester_client.verify_email(http, email)
            except RuntimeError:
                counts["validated"] += 1
                counts["unavailable"] += 1
                kept.append({
                    **contact,
                    "validation_status": "unknown",
                    "mailtester_code": "unavailable",
                })
                continue
            code = result.get("code", "")
            counts["validated"] += 1
            if result.get("valid") or (allow_catch_all and code == "mb"):
                counts["accepted"] += 1
                kept.append({
                    **contact,
                    # kept-catch-all must not read as "invalid" — the map
                    # exists for the DROP path; here the email was accepted.
                    "validation_status": (
                        "valid_ok" if result.get("valid") else "valid_catch_all"
                    ),
                    "mailtester_code": code,
                    "mailtester_message": result.get("message", ""),
                })
                continue
            # Policy-rejected ("mb") or hard-invalid ("ko"): drop from the
            # response. Only "ko" poisons the DB row — "mb" may resurface if
            # the accept policy is later relaxed (cascade precedent).
            counts[code if code in ("mb", "ko") else "ko"] += 1
            if code == "ko":
                try:
                    await contacts_client.mark_email_invalid(
                        http, email=email, domain=domain
                    )
                except Exception as exc:
                    logger.warning(
                        "QuickEnrich validate: mark_email_invalid failed for %s: %s",
                        email, exc,
                    )
    return kept, _quickenrich_validation_summary(counts)


async def _quickenrich_single(
    *,
    domain: Optional[str] = None,
    linkedin_url: Optional[str] = None,
    full_name: Optional[str] = None,
    titles: Optional[str] = None,
    max_results: int = 5,
    validate_emails: bool = False,
    allow_catch_all: bool = False,
    current_user: dict = None,
) -> dict:
    """Shared single-lookup core for POST and GET /quickenrich.

    Runs the unified /enrich executor with force_provider="quickenrich",
    dedupes repeated QE emails, applies the optional MailTester pass, and
    returns the standard /enrich envelope (+ "validation" when requested).
    """
    sub = UnifiedEnrichRequest(
        domain=domain,
        linkedin_url=linkedin_url,
        full_name=full_name,
        titles=titles,
        max_results=max_results,
        force_provider="quickenrich",
    )
    # Delegate to the POST /enrich executor (unified_enrich): unlike the
    # GET-shared _unified_enrich_logic, its domain_only arm has the full
    # QuickEnrich dataset-search discovery wired (GET parity is a known
    # open gap — G10).
    result = await unified_enrich(sub, False, current_user)
    # QE dataset rows can repeat a person; the DB dedupes on upsert but
    # the response should not show duplicate emails.
    _seen_emails: set = set()
    _deduped: list = []
    for _c in result.get("contacts") or []:
        _e = ((_c or {}).get("email") or "").strip().lower()
        if _e and _e in _seen_emails:
            continue
        if _e:
            _seen_emails.add(_e)
        _deduped.append(_c)
    if len(_deduped) != len(result.get("contacts") or []):
        result = {**result, "contacts": _deduped, "contact_count": len(_deduped)}
    if validate_emails:
        kept, summary = await _quickenrich_validate_contacts(
            result.get("contacts") or [], domain,
            allow_catch_all=allow_catch_all,
        )
        result = {
            **result,
            "contacts": kept,
            "contact_count": len(kept),
            "validation": summary,
        }
    return result


class PhoneLookupRequest(BaseModel):
    """Lean phone-only lookup (2026-10-29) — see GET /phone below."""

    linkedin_url: Optional[str] = None
    domain: Optional[str] = None
    full_name: Optional[str] = None
    # fresh=false → stored-phone-only (guaranteed zero paid calls)
    fresh: bool = True


# Concurrency cap (2026-10-29): a bulk client (an OVH VPS ran ~1.6K lookups
# in 5 min) saturated the contacts-api apollo pool (max 5 conns) → timeouts
# → the SHARED contacts_db circuit breaker opened → every /phone response
# became a silent false negative AND the whole platform's contacts_db tier
# was skipped. A semaphore here serializes lookups to pool-safe concurrency:
# bulk runs just go slower, nothing errors, breaker stays closed.
_PHONE_LOOKUP_SEMAPHORE = asyncio.Semaphore(5)


async def _phone_lookup_core(
    *,
    linkedin_url: Optional[str] = None,
    domain: Optional[str] = None,
    full_name: Optional[str] = None,
    fresh: bool = True,
) -> dict[str, Any]:
    """Resolve ONE phone number for ONE person — nothing else in the payload.

    Ladder: stored core.phone (free, ~1ms) → QuickEnrich phone-search
    (1 credit only on a hit; ``fresh=false`` skips it). The Blitz Direct
    Phone tier was removed 2026-10-29 (Blitz plan downgraded — per-call
    billing with misses billed no longer fits).
    Lookup key: ``linkedin_url`` (full URL or bare slug), OR ``domain`` +
    ``full_name`` (exact match, same semantics as the cascade's contacts_db
    Strategy 1). Read-only — no contacts-DB write-back (a QE-found phone is
    not persisted here; run an /enrich job for that).

    Honesty contract (mirrors the 2026-10-21 graceful-degradation release):
    when the stored tier errored (breaker open, timeout) and no phone was
    found, the response carries ``no_phone_reason: "contacts_db_unavailable"``
    so bulk consumers know to RETRY those rows — a bare ``found: false``
    would silently conflate "no phone exists" with "lookup tier down".
    """
    async with _PHONE_LOOKUP_SEMAPHORE:
        return await _phone_lookup_core_inner(
            linkedin_url=linkedin_url,
            domain=domain,
            full_name=full_name,
            fresh=fresh,
        )


async def _phone_lookup_core_inner(
    *,
    linkedin_url: Optional[str] = None,
    domain: Optional[str] = None,
    full_name: Optional[str] = None,
    fresh: bool = True,
) -> dict[str, Any]:
    linkedin_url = (linkedin_url or "").strip()
    domain = (domain or "").strip()
    full_name = (full_name or "").strip()
    if not linkedin_url and not (domain and full_name):
        raise HTTPException(
            status_code=400,
            detail="Provide linkedin_url, or domain + full_name.",
        )

    def _response(found, phone, phone_type, source, looked_up_by, name, email, reason=""):
        out = {
            "found": found,
            "phone": phone or "",
            "phone_type": phone_type or "",
            "phone_source": source or "",
            "looked_up_by": looked_up_by,
            "person_name": name or "",
            "email": email or "",
        }
        if reason:
            out["no_phone_reason"] = reason
        return out

    contacts_http = _get_contacts_http()
    blitz_http = _get_blitz_http()

    # Tier 1: stored phone from the Contacts DB (free).
    person: Optional[dict[str, Any]] = None
    stored_unavailable = False
    if linkedin_url:
        looked_up_by = "linkedin_url"
        try:
            person = await contacts_client.person_by_linkedin(contacts_http, linkedin_url)
        except Exception as exc:
            stored_unavailable = True
            logger.debug("phone lookup person_by_linkedin failed: %s", exc)
    else:
        looked_up_by = "name_and_domain"
        try:
            person = await contacts_client.person_by_name_and_domain(
                contacts_http, full_name, domain
            )
        except Exception as exc:
            stored_unavailable = True
            logger.debug("phone lookup person_by_name_and_domain failed: %s", exc)

    if person:
        stored_phone = str(person.get("phone") or "").strip()
        if stored_phone:
            return _response(
                True, stored_phone, "stored", "stored", looked_up_by,
                person.get("full_name"), person.get("email") or (person.get("work_email") or ""),
            )

    # Tier 2: QuickEnrich phone-search (credit only on a hit).
    if fresh and quickenrich_client.phone_search_enabled():
        try:
            if linkedin_url:
                qe_result = await quickenrich_client.find_person_phone(
                    blitz_http, linkedin_url=linkedin_url
                )
            else:
                parts = full_name.split(" ", 1)
                first = parts[0].strip()
                last = parts[1].strip() if len(parts) > 1 else ""
                qe_result = await quickenrich_client.find_person_phone(
                    blitz_http,
                    first_name=first or None,
                    last_name=last or None,
                    company_url=domain,
                )
        except Exception as exc:
            logger.debug("phone lookup QE find_person_phone failed: %s", exc)
            qe_result = None
        if isinstance(qe_result, dict) and qe_result.get("found") and qe_result.get("phone"):
            return _response(
                True, qe_result["phone"], qe_result.get("phone_type", ""),
                "quickenrich", looked_up_by,
                (person or {}).get("full_name") or qe_result.get("first_name", ""),
                (person or {}).get("email") or "",
            )

    # Blitz Direct Phone tier REMOVED (2026-10-29): the Blitz plan was
    # downgraded and its per-call billing (miss still bills) no longer fits.
    # The /phone ladder is stored → QuickEnrich, full stop.

    return _response(
        False, "", "", "", looked_up_by,
        (person or {}).get("full_name") or "", (person or {}).get("email") or "",
        reason="contacts_db_unavailable" if stored_unavailable else "",
    )


@router.get(
    "/phone",
    summary="Phone-only lookup — LinkedIn URL or name+company → one phone number",
)
async def phone_lookup_get(
    linkedin_url: Optional[str] = Query(None, description="Person LinkedIn URL or bare slug"),
    domain: Optional[str] = Query(None, description="Company domain (with full_name)"),
    full_name: Optional[str] = Query(None, description="Person full name (with domain)"),
    fresh: bool = Query(True, description="false = stored-phone-only, zero paid calls"),
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """Lean Clay/spreadsheet-friendly surface: returns ONLY the matching
    phone (``{found, phone, phone_type, phone_source, looked_up_by,
    person_name, email}``) — stored free first, QuickEnrich fresh on miss
    (credit only when a number is found). Blitz tier removed 2026-10-29."""
    return await _phone_lookup_core(
        linkedin_url=linkedin_url,
        domain=domain,
        full_name=full_name,
        fresh=fresh,
    )


@router.post("/phone", summary="Phone-only lookup (POST variant)")
async def phone_lookup_post(
    req: PhoneLookupRequest,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """Same ladder as GET /phone — POST body variant for integrations that
    prefer JSON bodies."""
    return await _phone_lookup_core(
        linkedin_url=req.linkedin_url,
        domain=req.domain,
        full_name=req.full_name,
        fresh=req.fresh,
    )


@router.post("/quickenrich")
async def quickenrich_direct(
    req: QuickEnrichDirectRequest,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """QuickEnrich-only lookup (person or domain decision-makers) with
    contacts_writer sync. See QuickEnrichDirectRequest for the input shapes."""
    if not _quickenrich_endpoint_available():
        raise HTTPException(
            status_code=503,
            detail="QuickEnrich is disabled (kill switch or missing API key).",
        )

    has_single = bool(req.domain or req.linkedin_url)
    if req.domains and has_single:
        raise HTTPException(
            status_code=400,
            detail="'domains' (batch) cannot be combined with 'domain' or 'linkedin_url'.",
        )
    if not req.domains and not has_single:
        raise HTTPException(
            status_code=400,
            detail="Provide 'domain', 'linkedin_url', or 'domains' (batch).",
        )
    if req.full_name and not req.domain:
        raise HTTPException(
            status_code=400,
            detail="'full_name' requires 'domain' (person lookup by name + company).",
        )

    single_kwargs = {
        "titles": req.titles,
        "max_results": req.max_results,
        "validate_emails": req.validate_emails,
        "allow_catch_all": req.allow_catch_all,
        "current_user": current_user,
    }

    if not req.domains:
        return await _quickenrich_single(
            domain=req.domain,
            linkedin_url=req.linkedin_url,
            full_name=req.full_name,
            **single_kwargs,
        )

    # Batch mode: dedupe preserving order, cap, fan out bounded.
    cleaned: list[str] = []
    seen: set[str] = set()
    for raw in req.domains:
        d = (raw or "").strip().lower()
        if d and d not in seen:
            seen.add(d)
            cleaned.append(d)
    if not cleaned:
        raise HTTPException(
            status_code=400, detail="'domains' contains no valid entries."
        )
    if len(cleaned) > _QUICKENRICH_ENDPOINT_MAX_DOMAINS:
        raise HTTPException(
            status_code=422,
            detail=(
                f"Batch too large: {len(cleaned)} domains "
                f"(max {_QUICKENRICH_ENDPOINT_MAX_DOMAINS})."
            ),
        )

    semaphore = asyncio.Semaphore(_QUICKENRICH_BATCH_CONCURRENCY)

    async def _run_batch_item(item_domain: str) -> dict:
        async with semaphore:
            try:
                result = await _quickenrich_single(
                    domain=item_domain, **single_kwargs
                )
                return {"domain": item_domain, **result}
            except HTTPException as exc:
                return {
                    "domain": item_domain,
                    "error": exc.detail,
                    "error_status": exc.status_code,
                }
            except Exception as exc:
                logger.error(
                    "QuickEnrich batch item %s failed: %s", item_domain, exc
                )
                return {
                    "domain": item_domain,
                    "error": "internal error",
                    "error_status": 500,
                }

    results = await asyncio.gather(
        *[_run_batch_item(d) for d in cleaned], return_exceptions=True
    )
    safe_results = [
        r if not isinstance(r, Exception) else {"error": "internal error"}
        for r in results
    ]
    succeeded = sum(1 for r in safe_results if "error" not in r)
    contacts_found = sum(r.get("contact_count", 0) for r in safe_results)
    return {
        "success": True,
        "batch": {
            "total": len(cleaned),
            "succeeded": succeeded,
            "failed": len(cleaned) - succeeded,
            "contacts_found": contacts_found,
        },
        "results": safe_results,
    }


@router.get("/quickenrich")
async def quickenrich_direct_get(
    domain: Optional[str] = Query(None, description="Company domain, e.g. stripe.com"),
    full_name: Optional[str] = Query(None, description="Specific person (requires domain)"),
    linkedin_url: Optional[str] = Query(None, description="Person LinkedIn profile URL"),
    titles: Optional[str] = Query(None, description="Comma-separated DM titles (default tiers apply when omitted)"),
    max_results: int = Query(5, ge=1, le=25, description="Max contacts to return"),
    validate_emails: bool = Query(False, description="MailTester pass; non-accepted codes dropped"),
    allow_catch_all: bool = Query(False, description="Keep catch-all (mb) emails with validate_emails"),
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """Clay-friendly single-lookup GET variant of POST /quickenrich.

    Same QuickEnrich-only semantics and contacts_writer sync, but returns a
    FLAT shape for easy spreadsheet/Clay column mapping:
      - emails: flat array of every verified email found
      - primary: the top contact as one flat object (primary.email etc.)
      - contacts: the full per-contact list (also flat objects)
    No batch on GET — use POST /quickenrich with 'domains' for batches.
    """
    if not _quickenrich_endpoint_available():
        raise HTTPException(
            status_code=503,
            detail="QuickEnrich is disabled (kill switch or missing API key).",
        )
    if not domain and not linkedin_url:
        raise HTTPException(
            status_code=400,
            detail="Provide 'domain' or 'linkedin_url' as a query parameter.",
        )
    if full_name and not domain:
        raise HTTPException(
            status_code=400,
            detail="'full_name' requires 'domain'.",
        )

    result = await _quickenrich_single(
        domain=domain,
        linkedin_url=linkedin_url,
        full_name=full_name,
        titles=titles,
        max_results=max_results,
        validate_emails=validate_emails,
        allow_catch_all=allow_catch_all,
        current_user=current_user,
    )
    contacts = result.get("contacts") or []
    response = {
        "domain": result.get("domain") or domain,
        "contacts_found": len(contacts),
        "emails": [c.get("email") for c in contacts if c.get("email")],
        "primary": contacts[0] if contacts else None,
        "contacts": contacts,
        "sync_to_contacts_db": result.get("sync_to_contacts_db"),
    }
    if "validation" in result:
        response["validation"] = result["validation"]
    return response


@router.post("/upload")
async def upload_csv(
    file: UploadFile,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """Accepts a CSV file, saves it persistently, returns upload_id and columns."""
    if not file.filename or not file.filename.lower().endswith(".csv"):
        raise HTTPException(status_code=400, detail="Only CSV files are accepted.")

    content = await file.read()
    try:
        df = pd.read_csv(io.BytesIO(content), nrows=5, skipinitialspace=True)
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Could not parse CSV: {e}")

    upload_id = str(uuid.uuid4())
    save_path = UPLOAD_DIR / f"{upload_id}.csv"
    save_path.write_bytes(content)

    # Save metadata alongside the CSV (original filename)
    metadata_path = UPLOAD_DIR / f"{upload_id}.metadata.json"
    metadata_path.write_text(json.dumps({"original_filename": file.filename}))

    preview = df.head(3).fillna("").astype(str).to_dict(orient="records")
    # Fast row count using newline count (much faster than iterating)
    row_count = content.count(b'\n') - 1 if content else 0

    return {
        "upload_id": upload_id,
        "columns": list(df.columns),
        "preview": preview,
        "row_count": max(0, row_count),
        "filename": file.filename,
    }


def _owns_job(job: dict[str, Any], current_user: dict[str, Any]) -> bool:
    # Team-shared model (2026-11-26): every member sees and can act on every
    # team job — the board is shared; attribution lives on jobs.user_id plus
    # the audit log. Signature kept so the ~17 call sites stay untouched.
    return True


def _job_output_exists(job: dict) -> bool:
    """Whether the job's result CSV is still on disk. Drives the UI
    file-available indicator."""
    p = job.get("output_path") or job.get("partial_output_path")
    if p and Path(p).exists():
        return True
    jid = job.get("job_id")
    return bool(jid) and (OUTPUT_DIR / f"{jid}.csv").exists()


@router.get("/jobs")
async def list_enrichment_jobs(
    current_user: dict = Depends(auth.get_current_user_with_api_key),
    limit: int = Query(25, ge=1, le=200),
    offset: int = Query(0, ge=0),
    status: Optional[str] = Query(None),
    search: Optional[str] = Query(None),
    date_from: Optional[str] = Query(None, description="Inclusive lower bound (YYYY-MM-DD) on created_at"),
    date_to: Optional[str] = Query(None, description="Inclusive upper bound (YYYY-MM-DD) on created_at"),
    file_ready: bool = Query(False, description="Only return jobs whose result file is on disk (downloadable)"),
    source: Optional[str] = Query(None, description="Filter by origin: google_maps_chain | csv_upload | restart"),
    mine: bool = Query(False, description="Only jobs created by the authenticated user (My Jobs view)"),
):
    """List enrichment jobs (paginated, optional status + search + date + file-ready + source filter)."""
    store = job_store.get_store()
    # Team-shared model (2026-11-26): all members see all team jobs by default;
    # mine=true (AM feedback 2026-11-27) filters to the authenticated user's
    # own jobs at the SQL level — same pagination/counts, identity always from
    # the session, never client-supplied.
    user_id = current_user["user_id"] if mine else None

    if file_ready:
        # output_exists is a per-job filesystem check (_job_output_exists), not a
        # DB column, so it can't be a SQL WHERE on list_jobs/count_jobs. Fetch the
        # full filtered candidate set (bounded by FILE_READY_SCAN_CAP), keep only
        # jobs whose file is on disk, then paginate the ready list in Python so
        # the page and the total stay consistent.
        candidates = store.list_jobs(
            user_id=user_id, job_type="enrichment", status=status, search=search,
            date_from=date_from, date_to=date_to, source_type=source,
            limit=FILE_READY_SCAN_CAP, offset=0,
        )
        if len(candidates) >= FILE_READY_SCAN_CAP:
            logger.info(
                "file_ready filter reached scan cap (%d); some ready jobs may be uncounted",
                FILE_READY_SCAN_CAP,
            )
        ready = [j for j in candidates if _job_output_exists(j)]
        total = len(ready)
        jobs = ready[offset:offset + limit]
    else:
        jobs = store.list_jobs(
            user_id=user_id, job_type="enrichment", limit=limit, offset=offset,
            status=status, search=search, date_from=date_from, date_to=date_to,
            source_type=source,
        )
        total = store.count_jobs(
            user_id=user_id, job_type="enrichment", status=status, search=search,
            date_from=date_from, date_to=date_to, source_type=source,
        )

    # Enhance job display with user-friendly filenames
    for job in jobs:
        # Use original_filename as the primary filename for display
        if job.get("original_filename"):
            job["filename"] = job["original_filename"]
            job["display_filename"] = job["original_filename"]
        else:
            # Fallback for jobs created before this fix
            filename = job.get("filename", "")
            # If filename looks like a UUID, try to make it more user-friendly
            if filename and len(filename) == 36 and filename.count('-') == 4:
                # Generate a user-friendly name based on job ID
                friendly_name = f"uploaded_file_{job['job_id'][:8]}.csv"
                job["filename"] = friendly_name
                job["display_filename"] = friendly_name
            elif filename:
                # Use existing filename
                job["display_filename"] = f"{filename}.csv" if not filename.endswith('.csv') else filename
            else:
                job["filename"] = "Unknown.csv"
                job["display_filename"] = "Unknown.csv"

    # Attach checkpoint_count per job so the UI can render the 'Resume' button
    # for jobs that have resumable progress. One batched GROUP BY, not N queries.
    try:
        if jobs:
            ids = [j["job_id"] for j in jobs if j.get("job_id")]
            placeholders = ",".join("?" * len(ids))
            ck_rows = store.conn.execute(
                f"SELECT job_id, COUNT(*) AS n FROM job_checkpoints "
                f"WHERE job_id IN ({placeholders}) GROUP BY job_id",
                ids,
            ).fetchall()
            counts = {r["job_id"]: int(r["n"]) for r in ck_rows}
        else:
            counts = {}
        for job in jobs:
            job["checkpoint_count"] = counts.get(job.get("job_id"), 0)
    except Exception as cke:
        logger.warning("checkpoint_count augmentation failed: %s", cke)
        for job in jobs:
            job.setdefault("checkpoint_count", 0)

    # Owner attribution (2026-11-26): batch user_id → email map so cards can
    # show WHO ran the job. One indexed SELECT per page, same shape as the
    # checkpoint augmentation above.
    try:
        emails = auth.emails_for_user_ids([j.get("user_id") for j in jobs])
        for job in jobs:
            job["user_email"] = emails.get(job.get("user_id"))
    except Exception as oe:
        logger.warning("owner email augmentation failed: %s", oe)

    # Title-gate mode per job (2026-09-28): 'on' | 'off' | 'default' so the
    # UI can badge the strict-titles setting at a glance. Derived from the
    # persisted cascade (marker + include titles) — no extra queries.
    for job in jobs:
        try:
            job["title_gate"] = _title_gate_state(job.get("cascade_config"))
        except Exception:
            job["title_gate"] = "default"

    # Strict-title drop counter (2026-10-06): off-ICP people the local gate
    # filtered out of this job. Column is absent on pre-2026-10 rows → 0.
    for job in jobs:
        try:
            job["title_gate_dropped"] = int(job.get("title_gate_dropped") or 0)
        except (TypeError, ValueError):
            job["title_gate_dropped"] = 0

    # Retained catch-all counter (PR-1.2, 2026-11-11): rows whose
    # dm_email_catch_all column holds at least one `mb` candidate. Column is
    # absent on pre-2026-11 rows → 0 (same guard pattern).
    for job in jobs:
        try:
            job["catch_all_retained"] = int(job.get("catch_all_retained") or 0)
        except (TypeError, ValueError):
            job["catch_all_retained"] = 0

    # File-availability flag for the UI (cheap stat per job).
    for job in jobs:
        job["output_exists"] = _job_output_exists(job)

    # Restart-chain metadata so the grouped UI can key chains server-side
    # (client-side inference from page-local parent_job_id links splits one
    # upload across pages). Best-effort: on failure the keys are simply
    # absent and the UI falls back to its own inference.
    try:
        if jobs:
            roots = chain_roots_for_jobs(jobs, store.conn)
            attempts = chain_attempt_counts(jobs, store.conn)
            for job in jobs:
                job_id = job.get("job_id")
                root_id = roots.get(job_id)
                if root_id:
                    job["chain_root_id"] = root_id
                    job["chain_attempts"] = attempts.get(root_id, 1)
    except Exception as cie:
        logger.warning("chain_info augmentation failed: %s", cie)

    # Website-email followup summary (2026-09-29): one batched SELECT so job
    # cards can render the followup chip / second download button / backfill
    # button without extra roundtrips. Absent key = no followup.
    try:
        if jobs:
            followups = webscrape_followup.summaries_for_jobs(
                [j.get("job_id") for j in jobs if j.get("job_id")]
            )
            for job in jobs:
                summary = followups.get(job.get("job_id"))
                if summary:
                    job["webscrape_followup"] = summary
    except Exception as wfe:
        logger.warning("webscrape followup augmentation failed: %s", wfe)

    return {"jobs": jobs, "total": total, "limit": limit, "offset": offset}


@router.post("/jobs")
async def start_enrichment_job(
    req: StartJobRequest,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """Starts a persistent enrichment job. Returns immediately with job_id."""
    upload_path = UPLOAD_DIR / f"{req.upload_id}.csv"
    if not upload_path.exists():
        raise HTTPException(status_code=404, detail="Upload not found.")

    # Submit-time readiness (2026-11-30): explicitly selected/forced providers
    # without credentials are GUARANTEED to fail -> reject before queueing with
    # an actionable payload. Default (unfiltered) jobs are not blocked; they
    # run contacts_db and skip unkeyed tiers, but are flagged degraded.
    from enrichment import providers as _providers_mod
    _requested = [req.force_provider] if getattr(req, "force_provider", None) else []
    _missing = _providers_mod.missing_credentials_for(_requested)
    if _missing and os.environ.get("LISTBUILDING_SKIP_READINESS_GUARDS") != "1":
        raise HTTPException(
            status_code=409,
            detail={
                "error": "providers_not_configured",
                "message": "Job rejected before submission: credentials are missing for the selected providers.",
                "missing": _missing,
                "action": "Configure these keys or remove the providers from selected_providers.",
            },
        )
    try:
        df = pd.read_csv(str(upload_path), skipinitialspace=True)
    except pd.errors.ParserError as pe:
        # 2026-12-01: malformed CSVs (unescaped quotes) crashed endpoints with
        # unhandled 500s ("EOF inside string starting at row N") — return a
        # clean, actionable 400 instead.
        raise HTTPException(
            status_code=400,
            detail={
                "error": "malformed_csv",
                "message": f"Your CSV could not be parsed: {pe}",
                "action": "Check for unescaped quotation marks in the reported row; re-save the file as clean CSV and re-upload.",
            },
        )
    if req.domain_col not in df.columns:
        raise HTTPException(
            status_code=400, detail=f"Column '{req.domain_col}' not found in CSV."
        )

    rows = df.fillna("").astype(str).to_dict(orient="records")
    cascade = req.cascade if req.cascade else blitz_client.DEFAULT_CASCADE

    # Read metadata to get original filename
    metadata_path = UPLOAD_DIR / f"{req.upload_id}.metadata.json"
    original_filename = ""
    if metadata_path.exists():
        try:
            metadata = json.loads(metadata_path.read_text())
            original_filename = metadata.get("original_filename", "")
        except Exception as e:
            logger.warning("Failed to read metadata for %s: %s", req.upload_id, e)

    job_id = str(uuid.uuid4())
    store = job_store.get_store()

    # Convert cascade to JSON for storage
    cascade_json = json.dumps(cascade) if cascade else None

    # Enforce job limit before creating new job
    enforce_job_limit(current_user["user_id"], is_admin=bool(current_user.get("is_admin")))

    store.create_enrichment_job(
        job_id=job_id,
        user_id=current_user["user_id"],
        total=len(rows),
        filename=str(req.upload_id),
        domain_col=req.domain_col,
        original_filename=original_filename,
        name_col=req.name_col,
        first_name_col=req.first_name_col,
        last_name_col=req.last_name_col,
        cascade_config=cascade_json,
        max_results=req.max_results,
        source_type="csv_upload",
        display_name=_sanitize_job_name(getattr(req, "job_name", None)),
    )

    _job_signals[job_id] = asyncio.Event()
    _active_jobs.add(job_id)

    background_tasks.add_task(
        _run_job,
        job_id=job_id,
        rows=rows,
        domain_col=req.domain_col,
        name_col=req.name_col,
        first_name_col=req.first_name_col,
        last_name_col=req.last_name_col,
        cascade=cascade,
        max_results=req.max_results,
        write_incremental=True,
        validate_email=req.validate_email,
        linkedin_url_col=req.linkedin_url_col,
        phone_col=req.phone_col,
        company_name_col=req.company_name_col,
        existing_email_col=req.existing_email_col,
    )

    return {"job_id": job_id, "total": len(rows)}


@router.get("/jobs/{job_id}")
async def get_enrichment_job(
    job_id: str,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """Get an enrichment job by ID."""
    store = job_store.get_store()
    job_data = store.get_job(job_id)
    if not job_data:
        raise HTTPException(status_code=404, detail="Job not found.")
    if job_data.get("job_type") != "enrichment":
        raise HTTPException(status_code=404, detail="Enrichment job not found.")
    if not _owns_job(job_data, current_user):
        raise HTTPException(status_code=403, detail="Access denied.")

    # Use original_filename for better display
    if job_data.get("original_filename"):
        job_data["filename"] = job_data["original_filename"]
        job_data["display_filename"] = job_data["original_filename"]
    else:
        # Fallback for old jobs
        filename = job_data.get("filename", "")
        if filename and len(filename) == 36 and filename.count('-') == 4:
            friendly_name = f"uploaded_file_{job_id[:8]}.csv"
            job_data["filename"] = friendly_name
            job_data["display_filename"] = friendly_name
        elif filename:
            job_data["display_filename"] = f"{filename}.csv" if not filename.endswith('.csv') else filename
        else:
            job_data["filename"] = "Unknown.csv"
            job_data["display_filename"] = "Unknown.csv"

    # Verify-job rollup (PR-1.4, 2026-11-11): cumulative counters from the
    # latest verify progress event — same numbers the CSV rows reconcile to.
    if job_data.get("source_type") == "verify":
        try:
            from . import verify_routes as _vr
            job_data["verification_rollup"] = _vr._summary_from_job_row(store, job_data)
        except Exception as vr_err:
            logger.debug("verify rollup for %s failed: %s", job_id, vr_err)
    # Catch-all retention counter parity (PR-1.2): single-job consumers see
    # the same normalized counter the jobs listing carries.
    try:
        job_data["catch_all_retained"] = int(job_data.get("catch_all_retained") or 0)
    except (TypeError, ValueError):
        job_data["catch_all_retained"] = 0

    # Website-email followup summary — parity with GET /jobs (the job cards'
    # data source) so single-job consumers see the same chip/button state.
    try:
        followup = webscrape_followup.get_followup(job_id)
        if followup:
            job_data["webscrape_followup"] = webscrape_followup._public_summary(followup)
    except Exception as wfe:
        logger.warning("webscrape followup detail augmentation failed: %s", wfe)

    return job_data


@router.get("/jobs/{job_id}/stream")
async def stream_enrichment_job_progress(
    job_id: str,
    token: Optional[str] = Query(default=None),
    current_user: Optional[dict] = Depends(auth.get_current_user_optional),
):
    """SSE stream of enrichment progress events with replay support."""
    # EventSource cannot send custom headers, so accept the JWT via ?token=
    # (mirrors the scraper stream endpoint). Header-based auth still works
    # for non-EventSource clients via get_current_user_optional.
    if current_user is None:
        if token:
            current_user = auth.decode_token(token)
        else:
            raise HTTPException(status_code=401, detail="Authentication required.")
    store = job_store.get_store()
    job_data = store.get_job(job_id)
    if not job_data:
        raise HTTPException(status_code=404, detail="Job not found.")
    if job_data.get("job_type") != "enrichment":
        raise HTTPException(status_code=404, detail="Enrichment job not found.")
    if not _owns_job(job_data, current_user):
        raise HTTPException(status_code=403, detail="Access denied.")

    async def event_generator():
        sent = 0
        while True:
            new_events = store.get_events_from(job_id, sent)
            for event in new_events:
                sent += 1
                yield f"data: {json.dumps(event)}\n\n"

            current = store.get_job(job_id)
            if current and current["status"] in ("done", "failed"):
                final = {
                    "done": True,
                    "error": current.get("error"),
                    "total": current.get("total", 0),
                    "processed": current.get("processed", 0),
                    "emails_found": current.get("emails_found", 0),
                }
                yield f"data: {json.dumps(final)}\n\n"
                break

            sig = _job_signals.get(job_id)
            if sig:
                try:
                    await asyncio.wait_for(asyncio.shield(asyncio.ensure_future(_wait_event(sig))), timeout=2.0)
                except asyncio.TimeoutError:
                    pass
            else:
                await asyncio.sleep(2.0)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


async def _user_or_token_fallback(
    x_api_key: Optional[str] = Header(None, alias="X-API-Key"),
    authorization: Optional[str] = Header(None),
    token: Optional[str] = Query(default=None),
) -> dict:
    """Auth for file-download endpoints: API key, Bearer JWT, or ?token= JWT.

    Mirrors auth.get_current_user_with_api_key (API key first, then Bearer)
    and adds the query-param fallback: browser-native downloads (anchor
    click → download manager) cannot set Authorization headers, and done-job
    / partial CSVs run 50-200MB — the old fetch()+blob() path truncated
    mid-stream in the browser (2026-09-25 "Failed to fetch" reports; nginx
    logged 200s cut at 1.4-4.2MB). Same ?token= pattern as the SSE stream
    endpoint and scraper/routes.py:_user_or_token_fallback (c1adcde).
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
async def download_enrichment_result(
    job_id: str,
    variant: str = Query("default", description="default = original output CSV; full = uploaded rows + appended verification (verify jobs)"),
    current_user: dict = Depends(_user_or_token_fallback),
):
    """Download the full CSV output of a completed enrichment job."""
    try:
        store = job_store.get_store()
        job_data = store.get_job(job_id)
        # Verify jobs with an uploaded file also expose the original-rows
        # CSV (AM feedback 2026-11-27): ?variant=full returns
        # <id>_full.csv when it exists.
        if variant == "full":
            full_path = OUTPUT_DIR / f"{job_id}_full.csv"
            if not full_path.exists():
                raise HTTPException(status_code=404, detail="No full variant for this job.")
            return FileResponse(
                path=str(full_path),
                media_type="text/csv",
                filename=full_path.name,
            )
    except sqlite3.OperationalError as e:
        logger.warning("enrichment download: db lock for job %s: %s", job_id, e)
        raise HTTPException(
            status_code=503,
            detail="The platform database is briefly busy. Please retry in a few seconds.",
            headers={"Retry-After": "3"},
        )
    if not job_data:
        raise HTTPException(status_code=404, detail="Job not found.")
    if job_data.get("job_type") != "enrichment":
        raise HTTPException(status_code=404, detail="Enrichment job not found.")
    if not _owns_job(job_data, current_user):
        raise HTTPException(status_code=403, detail="Access denied.")
    if job_data["status"] in ("queued", "running"):
        raise HTTPException(status_code=202, detail="Job not finished yet.")

    # Handle partial status - allow download of partial results
    if job_data["status"] == "partial":
        output_path = job_data.get("output_path") or (OUTPUT_DIR / f"{job_id}.csv")
        if Path(output_path).exists() and Path(output_path).stat().st_size > 0:
            original_filename = job_data.get("original_filename") or job_data.get("filename", "results")
            safe_name = original_filename[:30].replace(" ", "-").replace("/", "-")
            return FileResponse(
                path=output_path,
                media_type="text/csv",
                filename=f"partial_{safe_name}_{job_id[:8]}.csv",
            )
        else:
            raise HTTPException(status_code=404, detail="Partial output file not found.")

    # Check if job failed but has partial output available
    if job_data["status"] == "failed":
        output_path = job_data.get("output_path")
        error_msg = job_data.get("error", "")

        # If output_path is not in database, try the standard location
        if not output_path:
            output_path = OUTPUT_DIR / f"{job_id}.csv"

        # If failed but partial output exists and file is not empty
        if Path(output_path).exists() and Path(output_path).stat().st_size > 0:
            # Allow download with a warning
            logger.info("Downloading partial results for failed job %s: %s", job_id, error_msg)
            # Continue to download below (don't raise exception)
        else:
            # No partial output available
            raise HTTPException(
                status_code=500,
                detail=f"Job failed: {error_msg}"
            )
    else:
        # For non-failed jobs, get output_path from database
        output_path = job_data.get("output_path")
        if not output_path or not Path(output_path).exists():
            raise HTTPException(status_code=404, detail="Output file not found.")
    return FileResponse(
        path=output_path,
        media_type="text/csv",
        filename=f"enriched_{job_id[:8]}.csv",
    )


@router.get("/jobs/{job_id}/partial-download")
async def partial_download_enrichment(
    job_id: str,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    Download partial CSV results from a running enrichment job.
    Returns whatever enriched data has been written so far.
    """
    store = job_store.get_store()
    job_data = store.get_job(job_id)
    if not job_data:
        raise HTTPException(status_code=404, detail="Job not found.")
    if job_data.get("job_type") != "enrichment":
        raise HTTPException(status_code=404, detail="Enrichment job not found.")
    if not _owns_job(job_data, current_user):
        raise HTTPException(status_code=403, detail="Access denied.")

    output_path = OUTPUT_DIR / f"{job_id}.csv"
    if not output_path.exists():
        raise HTTPException(status_code=404, detail="No enriched data yet.")

    return FileResponse(
        path=output_path,
        media_type="text/csv",
        filename=f"partial_enriched_{job_id[:8]}.csv",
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
# /shards + /resume-info calls hit the cache instead of re-scanning the CSV.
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


@router.get("/jobs/{job_id}/resume-info")
async def enrichment_resume_info(
    job_id: str,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """Resume eligibility + partial-CSV status. The frontend's 'Resume' button
    calls this before POSTing /restart. Returns exactly the shape the UI reads."""
    try:
        store = job_store.get_store()
        job_data = store.get_job(job_id)
    except sqlite3.OperationalError:
        raise _db_busy()
    if not job_data or job_data.get("job_type") != "enrichment":
        raise HTTPException(status_code=404, detail="Enrichment job not found.")
    if not _owns_job(job_data, current_user):
        raise HTTPException(status_code=403, detail="Access denied.")
    total = int(job_data.get("total", 0) or 0)
    try:
        checkpoint_count = int(store.get_checkpoint_count(job_id))
    except Exception:
        checkpoint_count = 0
    # Prefer DOMAIN space when this job has domain checkpoints: positional
    # indices live in the job's own deduped subset, so `total - index_count`
    # misreports remaining work; `total - domain_count` is the number the
    # resume filter actually honors. Absent domain checkpoints (pre-migration
    # jobs) keep the historical index-based report.
    # Two guards on that preference (M3):
    #   * plausibility — the LEGACY pipeline runner (_run_job) checkpoints a
    #     domain only every 100th row (~1% sample); a handful of domain rows
    #     on a 10K-row job would report ~99% remaining while the index count
    #     is the honest number. Only prefer domain space when it covers a
    #     plausible fraction of the file (> total/200).
    #   * dedupe OFF — the resume filter deliberately IGNORES domain
    #     checkpoints for these jobs (C1: domains are not unique per row), so
    #     reporting in domain space would contradict what a resume does.
    try:
        domain_checkpoint_count = int(store.count_domain_checkpoints(job_id))
    except Exception:
        domain_checkpoint_count = 0
    _dedupe_on = bool(job_data.get("dedupe_by_domain", 1))
    _domain_plausible = total > 0 and domain_checkpoint_count * 200 > total
    if domain_checkpoint_count > 0 and _domain_plausible and _dedupe_on:
        checkpoint_count = domain_checkpoint_count
    partial_csv = OUTPUT_DIR / f"{job_id}.csv"
    partial_csv_exists = partial_csv.exists() and partial_csv.stat().st_size > 0
    partial_csv_rows = _count_csv_data_rows(partial_csv) if partial_csv_exists else 0
    emails_found = int(job_data.get("emails_found", 0) or 0)
    unprocessed = max(0, total - checkpoint_count)
    return {
        "filename": job_data.get("original_filename") or job_data.get("filename"),
        "status": job_data["status"],
        "total": total,
        "checkpoint_count": checkpoint_count,
        "domain_checkpoint_count": domain_checkpoint_count,
        "partial_csv_exists": partial_csv_exists,
        "partial_csv_rows": partial_csv_rows,
        "emails_found": emails_found,
        "unprocessed": unprocessed,
        "can_resume": (checkpoint_count > 0) or partial_csv_exists,
    }


# methods=["GET","HEAD"]: the frontend's partial-download button sends a HEAD
# preflight so a just-started job (first batch not yet flushed) still gets the
# friendly "No partial file available yet." alert instead of a dead download.
# Starlette's FileResponse answers HEAD with headers only — no body, no file read.
@router.api_route("/jobs/{job_id}/recover-partial", methods=["GET", "HEAD"])
async def enrichment_recover_partial(
    job_id: str,
    current_user: dict = Depends(_user_or_token_fallback),
):
    """Serve whatever partial CSV exists for a job — works for running/partial/
    failed/cancelled/abandoned (no status guard). The frontend's 'Download Partial'
    button calls this. 404 if no non-empty partial file exists yet."""
    try:
        store = job_store.get_store()
        job_data = store.get_job(job_id)
    except sqlite3.OperationalError:
        raise _db_busy()
    if not job_data or job_data.get("job_type") != "enrichment":
        raise HTTPException(status_code=404, detail="Enrichment job not found.")
    if not _owns_job(job_data, current_user):
        raise HTTPException(status_code=403, detail="Access denied.")
    # Prefer the recorded partial path, then the live output, then a renamed _partial.csv
    candidates = [
        job_data.get("partial_output_path") or "",
        job_data.get("output_path") or "",
        str(OUTPUT_DIR / f"{job_id}.csv"),
        str(OUTPUT_DIR / f"{job_id}_partial.csv"),
    ]
    path = None
    for c in candidates:
        if c and Path(c).exists() and Path(c).stat().st_size > 0:
            path = c
            break
    if not path:
        raise HTTPException(status_code=404, detail="No partial file available yet.")
    original_filename = job_data.get("original_filename") or job_data.get("filename", "results")
    safe_name = (str(original_filename) or "results")[:30].replace(" ", "-").replace("/", "-")
    return FileResponse(
        path=path,
        media_type="text/csv",
        filename=f"partial_{safe_name}_{job_id[:8]}.csv",
    )


@router.get("/jobs/{job_id}/shards")
async def enrichment_shards(
    job_id: str,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """List virtual 10K-row download shards for a job's live CSV. Works while the
    job is running — each shard becomes downloadable as its rows land on disk."""
    try:
        store = job_store.get_store()
        job_data = store.get_job(job_id)
    except sqlite3.OperationalError:
        raise _db_busy()
    if not job_data or job_data.get("job_type") != "enrichment":
        raise HTTPException(status_code=404, detail="Enrichment job not found.")
    if not _owns_job(job_data, current_user):
        raise HTTPException(status_code=403, detail="Access denied.")
    csv_path = OUTPUT_DIR / f"{job_id}.csv"
    rows_on_disk = _count_csv_data_rows(csv_path) if (csv_path.exists() and csv_path.stat().st_size > 0) else 0
    total = int(job_data.get("total", 0) or 0)
    # Shard basis must COVER the CSV: enrichment `total` counts INPUT rows
    # (domains / LinkedIn URLs), but the CSV holds OUTPUT contact rows — often
    # several per domain. A 14,200-domain job with 41K contact rows on disk
    # listed only 2 shards under the old `total`-only basis, hiding the other
    # 27K rows from the chunk UI (2026-09-25). max() keeps the forward-looking
    # shards early on (total > rows) and switches to the live row count once
    # multi-contact rows overtake the input count.
    basis = max(total, rows_on_disk)
    num_shards = max(1, (basis + SHARD_SIZE - 1) // SHARD_SIZE) if basis else 0
    shards = []
    for i in range(num_shards):
        start = i * SHARD_SIZE
        end = min(start + SHARD_SIZE, basis)
        ready = max(0, min(rows_on_disk, end) - start)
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
        "total": total,
        "shards": shards,
    }


@router.get("/jobs/{job_id}/shard/{shard}")
async def enrichment_shard_download(
    job_id: str,
    shard: int,
    current_user: dict = Depends(_user_or_token_fallback),
):
    """Stream one 10K-row shard of the live CSV (no status guard — works while
    the job is still running). Reads the file sequentially so a 100K-row job is
    never loaded into memory."""
    try:
        store = job_store.get_store()
        job_data = store.get_job(job_id)
    except sqlite3.OperationalError:
        raise _db_busy()
    if not job_data or job_data.get("job_type") != "enrichment":
        raise HTTPException(status_code=404, detail="Enrichment job not found.")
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

    original_filename = job_data.get("original_filename") or job_data.get("filename", "results")
    safe_name = (str(original_filename) or "results")[:30].replace(" ", "-").replace("/", "-")
    return StreamingResponse(
        iter_shard(),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="shard_{shard}_{safe_name}_{job_id[:8]}.csv"'},
    )


# ---------------------------------------------------------------------------
# Website-email followup (2026-09-29) — webscrapedash scrape-emails integration
#
# After a domain job finishes, its no-email domains can be submitted to the
# scraper VPS (webscrapedash.eagleinfoservice.com /api/scrape-emails) which
# visits each site for generic business emails (info@, contact@, …). When the
# batch completes, a second CSV is downloadable from the job card and email +
# Slack (+ owner) notifications fire. Auto-submitted for eligible jobs; the
# create endpoint doubles as the manual backfill button for historical jobs.
# ---------------------------------------------------------------------------


def _followup_job_csv(job_data: dict[str, Any]) -> Optional[Path]:
    """Results CSV of a finished/failed/partial enrichment job, if on disk."""
    candidate = job_data.get("output_path") or str(OUTPUT_DIR / f"{job_data.get('job_id')}.csv")
    path = Path(candidate)
    return path if path.exists() and path.stat().st_size > 0 else None


def _get_followable_job(job_id: str, current_user: dict[str, Any]) -> tuple[dict[str, Any], Path]:
    """Shared guard: enrichment job, owned, finished-ish, CSV present."""
    try:
        store = job_store.get_store()
        job_data = store.get_job(job_id)
    except sqlite3.OperationalError:
        raise _db_busy()
    if not job_data or job_data.get("job_type") != "enrichment":
        raise HTTPException(status_code=404, detail="Enrichment job not found.")
    if not _owns_job(job_data, current_user):
        raise HTTPException(status_code=403, detail="Access denied.")
    if job_data.get("status") in ("queued", "running"):
        raise HTTPException(status_code=409, detail="Job is still running.")
    csv_path = _followup_job_csv(job_data)
    if not csv_path:
        raise HTTPException(status_code=404, detail="Job results CSV not found.")
    return job_data, csv_path


def _followup_service_disabled() -> Optional[HTTPException]:
    if not webscrape_followup.followup_enabled() or not webscrape_dash_client.is_configured():
        return HTTPException(
            status_code=503,
            detail="Website-email followup is disabled (WEBCSCRAPE_FOLLOWUP_ENABLED / WEBSCRAPER_API_KEY).",
        )
    return None


@router.get("/jobs/{job_id}/webscrape-followup/estimate")
async def estimate_webscrape_followup(
    job_id: str,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """Dry-run quote for the backfill dialog: misses, new vs cached, ETA.
    Free — queues nothing on the scraper VPS."""
    disabled = _followup_service_disabled()
    if disabled:
        raise disabled
    _, csv_path = _get_followable_job(job_id, current_user)
    try:
        estimate = await webscrape_followup.estimate_for_job(csv_path)
    except webscrape_dash_client.WebscrapeDashError as exc:
        raise HTTPException(status_code=502, detail=f"Estimate failed: {exc}")
    estimate["existing_followup"] = webscrape_followup.get_followup(job_id) is not None
    return estimate


@router.post("/jobs/{job_id}/webscrape-followup")
async def create_webscrape_followup(
    job_id: str,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """Create (and submit) the website-email followup for a job. Manual
    backfill path — new eligible jobs are auto-submitted at completion."""
    disabled = _followup_service_disabled()
    if disabled:
        raise disabled
    _, csv_path = _get_followable_job(job_id, current_user)
    created_by = current_user.get("email") or current_user.get("user_id") or ""
    result = await webscrape_followup.create_followup(
        job_id, csv_path, origin="manual_backfill", created_by=created_by
    )
    return result


@router.get("/jobs/{job_id}/webscrape-followup")
async def get_webscrape_followup(
    job_id: str,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """Followup status for the job card (chip / second button)."""
    try:
        store = job_store.get_store()
        job_data = store.get_job(job_id)
    except sqlite3.OperationalError:
        raise _db_busy()
    if not job_data or not _owns_job(job_data, current_user):
        raise HTTPException(status_code=404, detail="Job not found.")
    followup = webscrape_followup.get_followup(job_id)
    if not followup:
        raise HTTPException(status_code=404, detail="No website-email followup for this job.")
    return {"followup": webscrape_followup._public_summary(followup)}


@router.get("/jobs/{job_id}/webscrape-followup/download")
async def download_webscrape_followup(
    job_id: str,
    current_user: dict = Depends(_user_or_token_fallback),
):
    """Second download button: the website-email CSV (?token= native download)."""
    try:
        store = job_store.get_store()
        job_data = store.get_job(job_id)
    except sqlite3.OperationalError:
        raise _db_busy()
    if not job_data or not _owns_job(job_data, current_user):
        raise HTTPException(status_code=404, detail="Job not found.")
    followup = webscrape_followup.get_followup(job_id)
    if not followup:
        raise HTTPException(status_code=404, detail="No website-email followup for this job.")
    if followup.get("status") != webscrape_followup.STATUS_DONE:
        raise HTTPException(status_code=409, detail=f"Followup not finished ({followup.get('status')}).")
    csv_path = Path(followup.get("csv_path") or "")
    if not followup.get("csv_path") or not csv_path.exists():
        raise HTTPException(status_code=404, detail="Followup CSV not found on disk.")
    return FileResponse(
        path=str(csv_path),
        media_type="text/csv",
        filename=f"website_emails_{job_id[:8]}.csv",
    )


@router.post("/jobs/{job_id}/webscrape-followup/cancel")
async def cancel_webscrape_followup(
    job_id: str,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """Cancel the followup: un-started rows are removed from the remote queue."""
    try:
        store = job_store.get_store()
        job_data = store.get_job(job_id)
    except sqlite3.OperationalError:
        raise _db_busy()
    if not job_data or not _owns_job(job_data, current_user):
        raise HTTPException(status_code=404, detail="Job not found.")
    result = await webscrape_followup.cancel_followup(job_id)
    if result.get("reason") == "not_found":
        raise HTTPException(status_code=404, detail="No website-email followup for this job.")
    return result


@router.post("/webscrape-followup/webhook")
async def webscrape_followup_webhook(request: Request):
    """batch.completed push from the scraper VPS — HMAC-SHA256 verified
    (X-Webhook-Signature), no user auth (machine-to-machine). The poller is
    the backstop when the signing secret is not configured here."""
    raw_body = await request.body()
    signature = request.headers.get("X-Webhook-Signature", "")
    result = await webscrape_followup.handle_batch_webhook(raw_body, signature)
    if result.get("ok"):
        return result
    reason = result.get("reason")
    # Unknown batch ids answer 200 so their retry ladder stops — the poller
    # owns those rows anyway. Auth/config problems answer properly.
    if reason == "bad signature":
        raise HTTPException(status_code=401, detail="Bad webhook signature.")
    if reason in ("disabled", "webhook secret not configured"):
        raise HTTPException(status_code=503, detail=reason)
    return result


# ---------------------------------------------------------------------------
# Background job runner
# ---------------------------------------------------------------------------

async def _run_background_sync(
    job_id: str,
    output_path: Path,
    collector: Optional[RawContactCollector] = None,
) -> None:
    """
    Background task to sync enrichment results to Contacts DB.
    Runs asynchronously without blocking the API.

    Args:
        job_id: Job identifier.
        output_path: Path to the CSV to sync via the CSV-based path.
        collector: Optional ``RawContactCollector`` populated during the
            job. When provided AND non-empty, its payloads are drained via
            ``contacts_writer.write_enrichment_result_batch`` AFTER the
            CSV-based sync. Phase 1 capture surface.
    """
    try:
        if contacts_writer.is_v2_enabled():
            logger.info("contacts_writer v2 sync for job %s", job_id)
            payloads = _csv_rows_to_payloads(output_path)
            result = await contacts_writer.write_enrichment_result_batch(payloads, job_id=job_id)
            logger.info("contacts_writer v2 sync done for job %s: %s",
                        job_id, result.to_dict())

            # Phase 1: drain the collector (company-level audit captures).
            # Even when empty we skip cleanly — the writer is not invoked.
            if collector is not None:
                extra_payloads = collector.to_payloads()
                if extra_payloads:
                    extra_result = await contacts_writer.write_enrichment_result_batch(
                        extra_payloads, job_id=job_id
                    )
                    logger.info(
                        "Phase 1 collector drain for job %s: %d extra contacts (%s)",
                        job_id, len(extra_payloads), extra_result.to_dict(),
                    )
        else:
            logger.info("Auto-syncing enrichment job %s to contacts DB (person records)", job_id)
            sync_result = sync_contacts.sync_enrichment_to_contacts(output_path)
            logger.info("Auto-sync complete for job %s: %s", job_id, sync_result)
    except contacts_writer.LoudFailure as loud_err:
        # LoudFailure is operator-facing; log at ERROR so journalctl flags it.
        # Outbox retry loop should pick it up; do not re-raise into asyncio.create_task.
        logger.error("LoudFailure during background sync for job %s: %s", job_id, loud_err)
    except Exception as sync_err:
        logger.error("Auto-sync failed for job %s: %s", job_id, sync_err)


async def _run_job(
    job_id: str,
    rows: list[dict[str, Any]],
    domain_col: str,
    name_col: Optional[str],
    first_name_col: Optional[str],
    last_name_col: Optional[str],
    cascade: list[dict[str, Any]],
    max_results: int,
    write_incremental: bool = False,
    validate_email: bool = True,  # NEW PARAMETER
    linkedin_url_col: Optional[str] = None,
    phone_col: Optional[str] = None,
    company_name_col: Optional[str] = None,
    existing_email_col: Optional[str] = None,
    exact_titles: bool = False,  # 2026-09: bracket-exact provider title matching
    recent_hires_only: bool = False,  # 2026-10-15: Blitz is_recent_hire (<90d job-changers)
    include_phone: bool = False,  # 2026-09: attach provider-returned phones
    phone_for_all: bool = False,  # 2026-09: phones for every contact (extra cost)
):
    store = job_store.get_store()
    store.set_running(job_id)
    # Set initial heartbeat so cleanup_stale_jobs doesn't mark us as abandoned too soon
    store.heartbeat(job_id)
    seq = [0]

    output_path = OUTPUT_DIR / f"{job_id}.csv"

    # Phase 1: per-job collector for company-level audit captures.
    # Drained by ``_run_background_sync`` at end of job.
    collector = RawContactCollector(job_id=job_id)

    # Start heartbeat task (updates last_heartbeat every 30s)
    async def heartbeat_loop():
        try:
            while True:
                await asyncio.sleep(30)
                try:
                    heartbeat_store = job_store.get_store()
                    heartbeat_store.heartbeat(job_id)
                except Exception as hb_err:
                    logger.warning("Heartbeat failed for %s: %s", job_id, hb_err)
        except asyncio.CancelledError:
            pass

    heartbeat_task = asyncio.create_task(heartbeat_loop())

    async def on_progress(e: dict[str, Any]):
        # Get FRESH store instance for this thread
        # This fixes the progress counter bug where background tasks couldn't commit
        progress_store = job_store.get_store()
        progress_store.append_event(job_id, seq[0], e)
        seq[0] += 1

        # Write checkpoint every 100 rows for incremental resume
        row_index = e.get("index", 0)
        if row_index % 100 == 0:
            progress_store.write_checkpoint(job_id, row_index)
            # Domain-keyed checkpoint alongside the index one — resume filters
            # by domain (indices are per-job subset space). The pipeline emits
            # an already-normalized domain; '' (no usable domain) is skipped
            # inside write_domain_checkpoints_batch. Skipped entirely when the
            # job has dedupe OFF: domain-twin rows must stay independently
            # resumable, and every reader already ignores these rows for
            # dedupe=0 jobs (writing them would just be inert data).
            _domain = str(e.get("domain", "") or "")
            if _domain and _job_dedupe_on(job_id):
                try:
                    progress_store.write_domain_checkpoints_batch(job_id, [_domain])
                except Exception as dom_ck_err:
                    logger.warning("Job %s: domain checkpoint write failed: %s", job_id, dom_ck_err)

        sig = _job_signals.get(job_id)
        if sig:
            sig.set()
            sig.clear()

    try:
        # Create a cancellation check function that queries the database
        # This ensures cancellation is detected even if in-memory set was cleared
        def check_job_cancelled(jid: str) -> bool:
            check_store = job_store.get_store()
            return check_store.is_job_cancelled_or_abandoned(jid)

        # Track which providers the pipeline actually *attempted* (not just
        # succeeded at). We persist to `jobs.used_providers` so the job
        # summary reflects the real cascade that ran. Without this, CSV
        # uploads running through `run_pipeline` never populated
        # `used_providers` and downstream reporting was incomplete.
        used_providers_set: set[str] = set()
        def record_provider_use(provider: str) -> None:
            if provider not in used_providers_set:
                used_providers_set.add(provider)
                try:
                    record_store = job_store.get_store()
                    record_store.update_used_providers(job_id, provider)
                except Exception as upd_err:
                    logger.warning(
                        "update_used_providers(%s, %s) failed: %s",
                        job_id, provider, upd_err,
                    )

        output_rows = await pipeline.run_pipeline(
            rows=rows,
            domain_col=domain_col,
            name_col=name_col,
            first_name_col=first_name_col,
            last_name_col=last_name_col,
            cascade=cascade,
            max_results=max_results,
            on_progress=on_progress,
            write_incremental=write_incremental,
            output_path=output_path,
            cancelled_jobs=_cancelled_jobs,
            job_id=job_id,
            check_cancelled=check_job_cancelled,
            validate_email=validate_email,
            linkedin_url_col=linkedin_url_col,
            phone_col=phone_col,
            company_name_col=company_name_col,
            existing_email_col=existing_email_col,
            record_provider_use=record_provider_use,
            collector=collector,
            **_forward_compat_kwargs(
                pipeline.run_pipeline,
                exact_titles=exact_titles,
                include_phone=include_phone,
                phone_for_all=phone_for_all,
            ),
        )

        # If not writing incrementally, write final output
        if not write_incremental:
            if output_rows:
                out_df = pd.DataFrame(output_rows)
                input_cols = [c for c in out_df.columns if c not in pipeline.ENRICHED_COLUMNS]
                ordered = input_cols + [c for c in pipeline.ENRICHED_COLUMNS if c in out_df.columns]
                out_df[ordered].to_csv(str(output_path), index=False)
            else:
                output_path.write_text("")

        # Defensive guard: 0 output rows on a non-empty input is always a bug.
        # See csv_jobs_silent_failure_2026-07-13.md for the incident this prevents.
        rows_param_count = len(rows) if 'rows' in dir() else 0
        if len(output_rows) == 0 and rows_param_count > 0:
            raise RuntimeError(
                f"Job produced 0 output rows from {rows_param_count} input rows. "
                f"This is always a bug — check logs for 'Row processing failed' warnings."
            )

        store._mark_done_and_cleanup(job_id, output_path)
        logger.info("Enrichment job %s completed, %d output rows", job_id, len(output_rows))

        # Run auto-sync in the background without blocking the API
        # This prevents the refresh button from getting stuck
        asyncio.create_task(_run_background_sync(job_id, output_path, collector=collector))

        # Website-email followup (2026-09-29): auto-submit the job's no-email
        # misses to the webscrapedash scrape-emails API. This is the PRIMARY
        # job-creation path (POST /jobs → _run_job); the twin hook in
        # _run_domain_enrich_job covers restart/resume/chain paths.
        # Fire-and-forget with a blanket guard inside.
        asyncio.create_task(webscrape_followup.auto_submit_for_job(job_id, output_path))

        # Get job details for email notification
        job = store.get_enrichment_job(job_id)
        if job:
            await send_job_notification(
                recipients=get_notification_recipients(),
                job_type="enrichment",
                filename=job.get("original_filename") or job.get("filename", "Unknown"),
                status="done",
                total=job.get("total", 0),
                processed=job.get("processed", 0),
                emails_found=job.get("emails_found", 0)
            )

    except RuntimeError as e:
        # Handle job cancellation and abandonment
        error_msg = str(e)
        is_abandoned = "was abandoned" in error_msg
        is_user_cancelled = "was cancelled by user" in error_msg

        if is_abandoned:
            logger.info("Enrichment job %s was abandoned (server restart)", job_id)
            _cancelled_jobs.discard(job_id)
            final_error = "Job was abandoned due to server restart. Please retry from the jobs page."

            if output_path.exists():
                partial_size = output_path.stat().st_size
                if partial_size > 0:
                    store.set_status(job_id, "partial")
                    logger.info("Abandoned job %s has partial output: %d bytes", job_id, partial_size)
                else:
                    store.set_failed(job_id, final_error)
            else:
                store.set_failed(job_id, final_error)
        elif is_user_cancelled:
            logger.info("Enrichment job %s was cancelled by user", job_id)
            _cancelled_jobs.discard(job_id)

            if output_path.exists():
                partial_size = output_path.stat().st_size
                if partial_size > 0:
                    store.set_status(job_id, "partial")
                    logger.info("Cancelled job %s has partial output available: %d bytes", job_id, partial_size)
                    job = store.get_enrichment_job(job_id)
                    if job:
                        await send_job_notification(
                            recipients=get_notification_recipients(),
                            job_type="enrichment",
                            filename=job.get("original_filename") or job.get("filename", "Unknown"),
                            status="partial",
                            total=job.get("total", 0),
                            processed=job.get("processed", 0),
                            emails_found=job.get("emails_found", 0),
                        )
                else:
                    store.set_failed(job_id, "Job cancelled by user")
            else:
                store.set_failed(job_id, "Job cancelled by user")
        else:
            # Other RuntimeErrors should be handled as normal failures
            logger.exception("Enrichment job %s failed with RuntimeError: %s", job_id, e)
            store.set_failed(job_id, f"Job failed: {str(e)}")
            # Send failure notification
            job = store.get_enrichment_job(job_id)
            if job:
                await send_job_notification(
                    recipients=get_notification_recipients(),
                    job_type="enrichment",
                    filename=job.get("original_filename") or job.get("filename", "Unknown"),
                    status="failed",
                    total=job.get("total", 0),
                    processed=job.get("processed", 0),
                    emails_found=job.get("emails_found", 0),
                    error_message=str(e)
                )
    except Exception as e:
        logger.exception("Enrichment job %s failed: %s", job_id, e)

        # Provide user-friendly error message
        error_msg = str(e)
        error_lower = error_msg.lower()

        # Categorize error for better user feedback
        if "column" in error_lower and "not found" in error_lower:
            user_msg = f"Configuration error: The specified column was not found in the CSV file. {error_msg}"
        elif "authentication" in error_lower or "unauthorized" in error_lower:
            user_msg = "Authentication error. Please log in again."
        elif "timeout" in error_lower:
            user_msg = "Request timeout. The API took too long to respond. Please try again."
        elif "rate limit" in error_lower or "429" in error_msg:
            user_msg = "Rate limit exceeded. Please wait a few minutes and try again."
        else:
            user_msg = f"Job encountered an error: {error_msg}"

        # Check if we have partial output available
        if output_path.exists():
            partial_size = output_path.stat().st_size
            if partial_size > 0:
                user_msg += " (Partial results are available for download)"
                # Mark as done instead of failed so user can download partial results
                store._mark_done_and_cleanup(job_id, output_path)
                logger.warning("Enrichment job %s completed with errors, partial output available: %s", job_id, user_msg)
            else:
                store.set_failed(job_id, user_msg)
                # Send failure notification
                job = store.get_enrichment_job(job_id)
                if job:
                    await send_job_notification(
                        recipients=get_notification_recipients(),
                        job_type="enrichment",
                        filename=job.get("original_filename") or job.get("filename", "Unknown"),
                        status="failed",
                        total=job.get("total", 0),
                        processed=job.get("processed", 0),
                        emails_found=job.get("emails_found", 0),
                        error_message=user_msg
                    )
        else:
            store.set_failed(job_id, user_msg)
            # Send failure notification
            job = store.get_enrichment_job(job_id)
            if job:
                await send_job_notification(
                    recipients=get_notification_recipients(),
                    job_type="enrichment",
                    filename=job.get("original_filename") or job.get("filename", "Unknown"),
                    status="failed",
                    total=job.get("total", 0),
                    processed=job.get("processed", 0),
                    emails_found=job.get("emails_found", 0),
                    error_message=user_msg
                )

    finally:
        # Cancel heartbeat task
        if 'heartbeat_task' in locals():
            heartbeat_task.cancel()
        _active_jobs.discard(job_id)
        sig = _job_signals.pop(job_id, None)
        if sig:
            sig.set()


async def _wait_event(event: asyncio.Event):
    await event.wait()
    event.clear()


@router.post("/jobs/{job_id}/restart")
async def restart_enrichment_job(
    job_id: str,
    background_tasks: BackgroundTasks,
    force: bool = Query(False, description="Override the duplicate-completed-run guard"),
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    Restart a failed enrichment job with the same configuration.

    Creates a new job using the same CSV file and configuration as the original.
    The original job_id is preserved in the parent_job_id field for tracking.
    Returns 409 when the same original file already has a DONE run under a
    different chain (superseded duplicate) unless ?force=true is passed.
    """
    return await _restart_job_core(
        job_id, current_user, background_tasks=background_tasks, force=force
    )


def _sanitize_job_name(name: Optional[str]) -> str:
    """Clean a user-supplied job name for ``jobs.display_name``.

    Collapse whitespace, drop non-printable characters, cap at 120 chars.
    Returns '' for empty/None (column stays unset for display fallbacks).
    """
    if not name:
        return ""
    cleaned = " ".join(str(name).split())
    cleaned = "".join(ch for ch in cleaned if ch.isprintable())
    return cleaned[:120]


def _title_gate_state(cascade_config) -> str:
    """Derive the job's local title-gate mode for the UI badge.

    'off'      — request opted out (strict_titles:false marker in the cascade)
    'on'       — custom titles present and the gate active
    'default'  — no custom titles (built-in tier list; gate not applicable)
    """
    if not cascade_config:
        return "default"
    try:
        if title_filter.cascade_config_allows_strict_off(cascade_config):
            return "off"
        include_titles, _exclude = title_filter.parse_cascade_titles(cascade_config)
        return "on" if include_titles else "default"
    except Exception:
        return "default"


def _find_completed_run_for_file(store, job: dict) -> Optional[dict]:
    """A DONE enrichment job for the SAME original file under a DIFFERENT
    restart chain (same user).

    The 2026-09-23 museums incident: a superseded first upload was mass-resumed
    alongside the user's corrected re-upload and double-spent providers for
    days on domains the re-upload had already completed. This lookup powers the
    restart guard that refuses to revive such zombie chains.

    Returns the most recent foreign done job, or None. Same-chain done runs
    (resuming within one chain) are excluded via chain-root equality — those
    are legitimate and handled by the all-rows-done path further down.
    """
    orig_name = (job.get("original_filename") or "").strip()
    if not orig_name:
        return None
    conn = getattr(store, "conn", None) or db.get_db()
    try:
        rows = conn.execute(
            """SELECT job_id, updated_at FROM jobs
               WHERE job_type='enrichment' AND user_id=? AND original_filename=?
                 AND status='done' AND job_id<>?
               ORDER BY updated_at DESC LIMIT 10""",
            (job.get("user_id"), orig_name, job["job_id"]),
        ).fetchall()
    except Exception as q_err:
        logger.warning("Duplicate-run guard query failed for %s: %s", job["job_id"], q_err)
        return None
    if not rows:
        return None
    my_root = _restart_chain_ids(store, job["job_id"])[-1]
    for r in rows:
        try:
            if _restart_chain_ids(store, r["job_id"])[-1] != my_root:
                return dict(r)
        except Exception:
            continue
    return None


def _find_active_descendant(job_id: str) -> Optional[dict]:
    """Find any RUNNING/QUEUED job in the restart-descendant tree of job_id.

    BFS over parent_job_id links, capped at 10 levels. The old guard checked
    only DIRECT children with active status; when a direct child had itself
    died and been resumed (child abandoned, grandchild running), the guard
    passed and a second restart of the same file was allowed — the parallel-
    branch bug of the Aug 24 hyperke-saas chain.
    """
    conn = db.get_db()
    frontier = [job_id]
    seen = {job_id}
    for _ in range(10):
        if not frontier:
            break
        placeholders = ",".join("?" for _ in frontier)
        rows = conn.execute(
            f"""SELECT job_id, status, parent_job_id FROM jobs
                WHERE parent_job_id IN ({placeholders})
                  AND status IN ('running', 'queued', 'pending')""",
            frontier,
        ).fetchall()
        if rows:
            return dict(rows[0])
        rows = conn.execute(
            f"""SELECT job_id FROM jobs WHERE parent_job_id IN ({placeholders})""",
            frontier,
        ).fetchall()
        frontier = [r["job_id"] for r in rows if r["job_id"] not in seen]
        seen.update(frontier)
    return None


def _job_dedupe_on(job_id: str) -> bool:
    """True when the job's ``dedupe_by_domain`` flag is on (the default).

    Domain-keyed checkpoints are only written when domains are unique per
    row, i.e. when dedupe collapsed twins away. With dedupe OFF, the file may
    legitimately contain the same domain twice (franchise locations with
    differing other columns — exactly why the user turned dedupe off); a
    domain checkpoint would make a later resume silently drop the second twin
    (C1, 13 live jobs). Memoized per job because the runner's on_progress
    hook consults it every ~100 rows.
    """
    cached = _JOB_DEDUPE_CACHE.get(job_id)
    if cached is not None:
        return cached
    value = True
    try:
        row = db.get_db().execute(
            "SELECT dedupe_by_domain FROM jobs WHERE job_id=?", (job_id,)
        ).fetchone()
        if row:
            value = bool(row["dedupe_by_domain"]) if "dedupe_by_domain" in row.keys() else True
    except Exception as q_err:
        logger.warning("Job %s: could not read dedupe_by_domain (%s); assuming on", job_id, q_err)
    if len(_JOB_DEDUPE_CACHE) > 4096:
        _JOB_DEDUPE_CACHE.clear()
    _JOB_DEDUPE_CACHE[job_id] = value
    return value


def _restart_chain_ids(store, job_id: str, max_hops: int = 10) -> list[str]:
    """Return [job_id, parent, grandparent, ...] up the restart chain.

    The job itself first (its own checkpoints are the primary resume source),
    then ancestors via parent_job_id. Capped + cycle-guarded. Non-enrichment
    ancestors (a scraper chain root) are included — the caller filters them.
    """
    conn = getattr(store, "conn", None) or db.get_db()
    chain = [job_id]
    seen = {job_id}
    current = job_id
    for _ in range(max_hops):
        try:
            row = conn.execute(
                "SELECT job_id, job_type, parent_job_id FROM jobs WHERE job_id=?",
                (current,),
            ).fetchone()
        except Exception:
            break
        if not row:
            break
        keys = row.keys() if hasattr(row, "keys") else []
        parent_id = row["parent_job_id"] if "parent_job_id" in keys else None
        if not parent_id or parent_id in seen:
            break
        seen.add(parent_id)
        chain.append(parent_id)
        current = parent_id
    return chain


def _done_domains_for_chain(
    store, original_job: dict
) -> tuple[set[str], list[str], set[str], set[int]]:
    """Union of domain checkpoints across the WHOLE restart chain.

    Walks the original job + every ancestor (root included). Returns
    ``(done_domains, legacy_job_ids, orig_processed_indices)`` where:

    * ``done_domains`` — every checkpointed domain found in the chain.
    * ``legacy_job_ids`` — enrichment chain members with NO domain
      checkpoints (pre-migration jobs); the caller falls back to today's
      index-subtraction heuristic for them and warns. Scraper roots are
      skipped silently (they never have any).
    * ``orig_processed_indices`` — the ORIGINAL job's own positional index
      checkpoints, returned alongside so the caller does not have to
      re-fetch them (it always needs them, for the dedupe-off / blank-domain
      paths even when domain checkpoints exist).

    A store/DB error reading one member degrades that member to legacy
    rather than failing the resume.
    """
    conn = getattr(store, "conn", None) or db.get_db()
    done: set[str] = set()
    legacy: list[str] = []
    orig_job_id = original_job["job_id"]
    orig_domains: set[str] = set()
    orig_indices: set[int] = set()
    for chain_job_id in _restart_chain_ids(store, orig_job_id):
        try:
            row = conn.execute(
                "SELECT job_type FROM jobs WHERE job_id=?", (chain_job_id,)
            ).fetchone()
            if row and "job_type" in row.keys() and row["job_type"] != "enrichment":
                continue  # scraper chain root — no domain checkpoints by design
            domains = set(store.get_processed_domains(chain_job_id))
        except Exception:
            domains = set()
        if domains:
            done |= domains
            if chain_job_id == orig_job_id:
                orig_domains = domains
        elif chain_job_id != orig_job_id:
            # The original job itself is expected to be legacy pre-migration;
            # only deeper ancestors earn the louder warning.
            legacy.append(chain_job_id)
    try:
        orig_indices = set(store.get_processed_indices(orig_job_id))
    except Exception:
        orig_indices = set()
    return done, legacy, orig_domains, orig_indices


def _resume_remaining_rows(
    store,
    original_job: dict,
    deduped_all: list[dict],
    domain_col: str,
    normalize: bool,
    dedupe: bool = True,
) -> tuple[list[dict], bool]:
    """Compute the rows a resume must still process (domain-keyed when possible).

    Preferred semantics — domain-keyed chain union: a row is done when its
    dedupe-keyed domain (``identifier_utils.domain_checkpoint_key``) appears
    in ANY chain member's ``job_checkpoints_domains``. Domain identity
    survives every generation's re-expansion of the file; positional indices
    do NOT (they live in each job's own deduped SUBSET space — subtracting
    them from the full file's index space re-enriched already-done domains,
    the Aug 24 hyperke-saas chain: totals bounced 9524→7374→9424→4124).

    Fallback — when NO chain member has domain checkpoints (pre-migration
    jobs), keep today's behavior exactly: subtract the original job's index
    checkpoints from the full deduped range.

    Two hard exceptions to the domain preference:

    * **dedupe OFF (C1)** — the file may legitimately hold the same domain
      twice with different other columns (that is exactly why the user turned
      dedupe off, e.g. franchise locations). A domain checkpoint only says
      twin #1 finished; resuming by domain would silently drop twin #2
      forever. With dedupe off, ``deduped_all`` IS the file in original
      order, so the parent index space == full-file space and plain index
      subtraction is exact — use it.
    * **blank-domain rows (M1)** — rows with no usable domain key can never
      be domain-done, so under pure domain semantics every resume re-processes
      AND re-writes them (``prepend_rows`` already carried their output),
      duplicating rows in the final CSV and making the "all done"
      short-circuit unreachable. They are therefore also matched against the
      original job's own index checkpoints.
    """
    job_id = original_job["job_id"]
    done_domains, legacy, orig_domains, orig_indices = _done_domains_for_chain(
        store, original_job
    )
    if legacy:
        logger.warning(
            "Job %s resume: chain members %s predate domain checkpoints — "
            "falling back to index-space subtraction for them, which may "
            "duplicate some already-enriched rows",
            job_id, legacy,
        )

    if not done_domains:
        remaining = [row for i, row in enumerate(deduped_all) if i not in orig_indices]
        return remaining, False

    if not dedupe:
        # C1: domains are NOT unique per row — index space is exact here
        # (deduped_all is the file itself) and domain filtering would
        # permanently drop every domain-twin after the first one completed.
        logger.info(
            "Job %s resume: dedupe_by_domain=0 — using exact index-space "
            "subtraction (%d of %d done), domain checkpoints not applied "
            "(domains are not unique per row)",
            job_id, len(orig_indices), len(deduped_all),
        )
        return [row for i, row in enumerate(deduped_all) if i not in orig_indices], False

    # Domain semantics. A legacy DIRECT parent still contributes its index
    # set the way today's code does (approximate: its subset indices read as
    # full-file positions) before the domain filter runs.
    legacy_index_only = not orig_domains and bool(orig_indices)
    remaining: list[dict] = []
    for i, row in enumerate(deduped_all):
        key = identifier_utils.domain_checkpoint_key(row.get(domain_col, ""), normalize)
        if not key:
            # M1 — blank-domain row: it has no domain identity, so the chain
            # union can never mark it done. Treat it as done iff THIS job's
            # own index set covers it, which keeps resume idempotent (its
            # output already rode in via prepend_rows — re-running it would
            # duplicate the row) and makes the all-done branch reachable.
            if i not in orig_indices:
                remaining.append(row)
            continue
        if key in done_domains:
            continue
        if legacy_index_only and i in orig_indices:
            continue
        remaining.append(row)
    logger.info(
        "Job %s resume: domain-keyed skip (%d done domains across chain, "
        "%d legacy members) -> %d of %d deduped rows remain",
        job_id, len(done_domains), len(legacy),
        len(remaining), len(deduped_all),
    )
    return remaining, True


async def _restart_job_core(
    job_id: str,
    current_user: dict,
    background_tasks: Optional[BackgroundTasks] = None,
    auto: bool = False,
    claim_already_won: bool = False,
    force: bool = False,
):
    """Shared restart logic for the user-facing endpoint and auto-resume.

    Single source of truth for resume semantics (partial CSV carry-over,
    checkpoint-space dedupe, cascade/provider preservation). The user-facing
    endpoint is a thin wrapper; the auto-resume worker (shared/auto_resume.py)
    calls this with ``auto=True``, ``claim_already_won=True`` (it won the
    atomic claim marker first) and no BackgroundTasks (it runs the runner
    as a bare asyncio task instead).

    ``force`` overrides the superseded-duplicate guard below (manual ?force=true
    only; the auto-resume path never passes it, so zombie chains stay dead).
    """
    store = job_store.get_store()
    original_job = store.get_job(job_id)

    if not original_job:
        raise HTTPException(status_code=404, detail="Job not found")

    if original_job.get("job_type") != "enrichment":
        raise HTTPException(status_code=400, detail="Only enrichment jobs can be restarted")

    if not _owns_job(original_job, current_user):
        raise HTTPException(status_code=403, detail="Access denied")

    if original_job["status"] not in ("failed", "abandoned", "cancelled", "partial"):
        raise HTTPException(status_code=400,
            detail="Only failed, abandoned, cancelled, or partial jobs can be restarted")

    # Prevent duplicate restarts across the WHOLE descendant tree (see
    # _find_active_descendant): a running grandchild is as much "in progress"
    # as a running child. The auto-resume path skips this check only when it
    # has already won the atomic claim (resume_claimed_at) — the claim txn's
    # NOT EXISTS child check is the authoritative gate there.
    existing_restart = None if claim_already_won else _find_active_descendant(job_id)
    if existing_restart:
        raise HTTPException(
            status_code=409,
            detail=f"A restart of this file is already in progress (job_id: {existing_restart['job_id']}, status: {existing_restart['status']}). Please wait for it to complete or cancel it first."
        )

    # Superseded-duplicate guard (2026-09-28): refuse to resume a chain whose
    # original file already has a DONE run under a DIFFERENT chain (the Sep-23
    # museums incident — a zombie first upload was mass-resumed and double-spent
    # providers for days after the corrected re-upload completed). The
    # auto-resume path calls with force=False, so abandoned zombies stay dead;
    # a human can still override with ?force=true when the re-run is intended.
    if not force:
        completed_dup = _find_completed_run_for_file(store, original_job)
        if completed_dup:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"This file already has a completed run (job {str(completed_dup['job_id'])[:8]}, "
                    f"finished {str(completed_dup.get('updated_at') or '')[:19]}). "
                    "This chain is a different upload of the same file — resuming it would "
                    "re-spend providers on domains that run already covered. "
                    "Pass ?force=true to resume anyway."
                ),
            )

    # Read the original CSV file
    # For chained jobs (from scraper), the file is in outputs/ from the parent scraper job
    # For uploaded files, the file is in uploads/
    filename = original_job['filename']
    # Defensive: filename may or may not include the .csv extension. Uploaded
    # files are stored as "<uuid>.csv" and the DB stores the uuid without
    # extension, so we append .csv. But scraper outputs and some legacy rows
    # store the full name WITH .csv — appending again produces "<name>.csv.csv"
    # which never matches a real file. Strip the extension first if present.
    clean_filename = filename[:-4] if filename.lower().endswith(".csv") else filename
    upload_path = UPLOAD_DIR / f"{clean_filename}.csv"
    csv_path = upload_path if upload_path.exists() else None

    # If not in uploads, walk up the parent chain looking for a scraper job
    # with an output_path. Chained enrichment jobs may have another enrichment
    # job as their parent (e.g., a restart of a restart) — we need to find the
    # original scraper at the top of the chain that actually has the CSV.
    if csv_path is None and original_job.get('parent_job_id'):
        parent_conn = db.get_db()
        current_parent_id = original_job['parent_job_id']
        # Safety cap on chain depth to prevent infinite loops on cyclic data.
        for _ in range(10):
            if not current_parent_id:
                break
            parent_row = parent_conn.execute(
                "SELECT job_id, output_path, parent_job_id FROM jobs WHERE job_id = ?",
                (current_parent_id,),
            ).fetchone()
            if not parent_row:
                break
            if parent_row['output_path']:
                candidate = Path(parent_row['output_path'])
                if candidate.exists():
                    csv_path = candidate
                    break
            # Walk up another level.
            current_parent_id = parent_row['parent_job_id'] if 'parent_job_id' in parent_row.keys() else None

    if csv_path is None or not csv_path.exists():
        raise HTTPException(status_code=404, detail="Original CSV file not found")

    try:
        df = pd.read_csv(str(csv_path), skipinitialspace=True)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Could not read original CSV: {e}")

    # Validate domain column exists
    domain_col = original_job.get('domain_col', '')
    if not domain_col or domain_col not in df.columns:
        raise HTTPException(status_code=400, detail=f"Domain column '{domain_col}' not found in CSV")

    rows = df.fillna("").astype(str).to_dict(orient="records")

    # Carry the previous run's partial output into the resumed job so its CSV ends
    # up complete (prior completed rows + newly processed rows). Safe because the
    # incremental writer checkpoints only AFTER a row is flushed to disk, so every
    # row here maps to a checkpointed index — the unprocessed set below is disjoint
    # from these rows (no duplicates, no dedup needed).
    prepend_rows: list[dict] = []
    prev_output = OUTPUT_DIR / f"{original_job['job_id']}.csv"
    if not prev_output.exists():
        # A previous resume already renamed <id>.csv to <id>_partial.csv — a
        # SECOND restart of the same parent would otherwise carry 0 rows and
        # silently drop them from the new job's output (Aug 24 chain: job
        # 28219beb started empty despite 18K banked rows on its parent).
        renamed = OUTPUT_DIR / f"{original_job['job_id']}_partial.csv"
        if renamed.exists():
            prev_output = renamed
    if prev_output.exists() and prev_output.stat().st_size > 0:
        try:
            import csv as _csv
            with open(prev_output, newline="", encoding="utf-8") as _f:
                prepend_rows = [dict(r) for r in _csv.DictReader(_f)]
            logger.info("Job %s: carrying %d partial rows from previous run into resume", job_id, len(prepend_rows))
        except Exception as pre_err:
            logger.warning("Job %s: could not read previous partial for carry-over: %s", job_id, pre_err)
            prepend_rows = []

    # Preserve the previous partial on disk (renamed) and register it as the
    # original job's downloadable partial (UI 'Download Partial' reads partial_output_path).
    # Skip the rename when we're already reading the renamed partial (second
    # restart of the same parent) — renaming onto itself raises on some
    # platforms and would clobber the file we just read.
    if prev_output.exists() and prev_output.name.endswith("_partial.csv") is False:
        partial_path = OUTPUT_DIR / f"{original_job['job_id']}_partial.csv"
        prev_output.rename(partial_path)
        try:
            store.set_partial_output_path(job_id, str(partial_path))
        except Exception as sper:
            logger.warning("Job %s: set_partial_output_path failed: %s", job_id, sper)
        logger.info("Renamed previous output to %s", partial_path)
    elif prev_output.exists():
        try:
            store.set_partial_output_path(job_id, str(prev_output))
        except Exception as sper:
            logger.warning("Job %s: set_partial_output_path failed: %s", job_id, sper)

    # Parse cascade configuration from JSON
    cascade = None
    cascade_json = original_job.get('cascade_config')
    if cascade_json:
        try:
            cascade = json.loads(cascade_json)
        except Exception as e:
            logger.warning("Failed to parse cascade_config for job %s: %s", job_id, e)
            cascade = None

    if not cascade:
        cascade = blitz_client.DEFAULT_CASCADE

    # Parse selected_providers from original job (for restart with provider selection)
    # For old jobs without selected_providers, fall back to all enabled providers
    # so retry preserves the user's expected cascade (or at least defaults to all)
    selected_providers = None
    providers_json = original_job.get('selected_providers', '')
    if providers_json:
        try:
            selected_providers = json.loads(providers_json)
        except Exception as e:
            logger.warning("Failed to parse selected_providers for job %s: %s", job_id, e)

    if not selected_providers:
        # Old job or unparseable - default to all currently enabled providers
        from . import providers as _providers
        selected_providers = [
            name for name, enabled in _providers.ENABLED_PROVIDERS.items() if enabled
        ]
        logger.info("Job %s has no selected_providers, defaulting to enabled providers: %s",
                    job_id, selected_providers)

    # Read pre-processing flags from the original job. Old jobs (pre-migration)
    # default to (1, 1, 0, "") which means normalize on, dedupe on, 0 deduped
    # rows, no audit list — i.e. behavior identical to today.
    orig_normalize = bool(original_job.get("normalize_domains", 1))
    orig_dedupe = bool(original_job.get("dedupe_by_domain", 1))

    # Re-run dedupe deterministically on the freshly loaded CSV rows. This MUST
    # happen BEFORE the unprocessed-row filter: checkpoints are written in
    # DEDUPED-row space (the runner processes deduped_rows), so the filter must
    # also operate in deduped space or resume would duplicate rows.
    if orig_dedupe:
        deduped_all, deduped_count, skipped_domains = identifier_utils.dedupe_rows_by_domain(
            rows, domain_col, orig_normalize
        )
    else:
        deduped_all, deduped_count, skipped_domains = rows, 0, []

    # Filter to unprocessed rows. Preferred: domain-keyed chain union (a
    # domain done in ANY generation stays done — positional indices are only
    # valid inside the job that wrote them). Fallback: today's index-space
    # subtraction when no chain member has domain checkpoints yet.
    total_deduped = len(deduped_all)
    deduped_rows, _ = _resume_remaining_rows(
        store, original_job, deduped_all, domain_col, orig_normalize,
        dedupe=orig_dedupe,
    )
    processed_count = total_deduped - len(deduped_rows)

    if total_deduped > 0 and len(deduped_rows) == 0:
        # Every row was already processed in the prior run (it crash-landed after
        # checkpointing everything but before set_done). Carry the prior partial as
        # the complete result — do NOT re-process, or prepend_rows would duplicate.
        new_job_id = str(uuid.uuid4())
        if not claim_already_won:
            # Manual restart: bump this job's own counter. Auto-resume already
            # bumped the chain ROOT inside the claim transaction — bumping the
            # head here too would double-charge the attempt budget (one
            # auto-resume = +2, halving ENRICHMENT_AUTO_RESUME_MAX_RESTARTS).
            store.increment_restart_count(job_id)
        store.create_enrichment_job(
            job_id=new_job_id, user_id=current_user["user_id"], total=total_deduped,
            source_type="restart",
            filename=original_job['filename'], domain_col=original_job['domain_col'],
            original_filename=original_job.get('original_filename', ''),
            parent_job_id=job_id, name_col=original_job.get('name_col'),
            first_name_col=original_job.get('first_name_col'), last_name_col=original_job.get('last_name_col'),
            cascade_config=cascade_json, max_results=original_job.get('max_results', 5),
            display_name=original_job.get('display_name') or "",
            selected_providers=selected_providers, linkedin_url_col=original_job.get('linkedin_url_col'),
            phone_col=original_job.get('phone_col'), company_name_col=original_job.get('company_name_col'),
            existing_email_col=original_job.get('existing_email_col'),
            normalize_domains=orig_normalize, dedupe_by_domain=orig_dedupe,
            deduped_rows=deduped_count, dedupe_skipped_domains=json.dumps(skipped_domains),
        )
        prior_partial = OUTPUT_DIR / f"{original_job['job_id']}_partial.csv"
        new_out = OUTPUT_DIR / f"{new_job_id}.csv"
        if prior_partial.exists():
            import shutil as _shutil
            _shutil.copyfile(prior_partial, new_out)
            store.set_done(new_job_id, str(new_out))
            logger.info("Job %s resume: all %d rows already done; carried prior partial to new job %s",
                        job_id, total_deduped, new_job_id)
        else:
            store.set_failed(new_job_id, "Resume: all rows were processed but no partial output was found.")
            logger.warning("Job %s resume: all rows processed but no prior partial found", job_id)
        # A child exists now — the claim is honored; clear the marker (see the
        # main-path comment) so a future abandonment of this job isn't blocked.
        try:
            _conn = getattr(store, "conn", None) or db.get_db()
            _conn.execute(
                "UPDATE jobs SET resume_claimed_at=NULL, updated_at=? WHERE job_id=? AND resume_claimed_at IS NOT NULL",
                (datetime.now(timezone.utc).isoformat(), job_id),
            )
            _conn.commit()
        except Exception as _clear_err:
            logger.warning("Job %s: could not clear resume_claimed_at: %s", job_id, _clear_err)
        return {"job_id": new_job_id, "total": total_deduped, "restarted_from": job_id, "deduped_count": deduped_count}

    if len(deduped_rows) < total_deduped:
        logger.info("Job %s resuming: %d/%d deduped rows already done, processing %d remaining",
                    job_id, processed_count, total_deduped, len(deduped_rows))
    else:
        logger.info("Job %s: no progress found to skip, full re-process (%d rows)", job_id, total_deduped)

    # Update restart count. Manual restart only: the auto-resume path already
    # bumped the chain ROOT's restart_count inside its atomic claim txn, and
    # the budget is root-counted — a second bump here (on head or root) would
    # double-charge one attempt against ENRICHMENT_AUTO_RESUME_MAX_RESTARTS=2,
    # turning "try twice" into "try once".
    store = job_store.get_store()
    new_restart_count = 0
    if not claim_already_won:
        new_restart_count = store.increment_restart_count(job_id)

    # Create new job
    new_job_id = str(uuid.uuid4())
    store.create_enrichment_job(
        job_id=new_job_id,
        user_id=current_user["user_id"],
        total=len(deduped_rows),
        filename=original_job['filename'],
        domain_col=original_job['domain_col'],
        original_filename=original_job.get('original_filename', ''),
        parent_job_id=job_id,  # Track original job for restart chain
        source_type="restart",
        name_col=original_job.get('name_col'),
        first_name_col=original_job.get('first_name_col'),
        last_name_col=original_job.get('last_name_col'),
        cascade_config=cascade_json,
        max_results=original_job.get('max_results', 5),
        display_name=original_job.get('display_name') or "",
        selected_providers=selected_providers,
        linkedin_url_col=original_job.get('linkedin_url_col'),
        phone_col=original_job.get('phone_col'),
        company_name_col=original_job.get('company_name_col'),
        existing_email_col=original_job.get('existing_email_col'),
        normalize_domains=orig_normalize,
        dedupe_by_domain=orig_dedupe,
        deduped_rows=deduped_count,
        dedupe_skipped_domains=json.dumps(skipped_domains),
    )

    # The child row now proves the claim was honored (the eligibility re-check
    # keys on "no child"), so drop the claim marker — otherwise a FUTURE
    # abandonment of this same job would stay blocked by the stale marker until
    # the 30-minute stale-claim window elapsed. Best-effort; the child NOT
    # EXISTS check is the authoritative gate either way.
    try:
        conn = getattr(store, "conn", None) or db.get_db()
        conn.execute(
            "UPDATE jobs SET resume_claimed_at=NULL, updated_at=? WHERE job_id=? AND resume_claimed_at IS NOT NULL",
            (datetime.now(timezone.utc).isoformat(), job_id),
        )
        conn.commit()
    except Exception as clear_err:
        logger.warning("Job %s: could not clear resume_claimed_at after child creation: %s",
                       job_id, clear_err)

    # NOTE: deliberately do NOT pre-seed the new job's checkpoints with original
    # row indices — that was an index-space bug (the new job's total is the filtered
    # count, not the original's). The new job checkpoints its own rows per-batch as it runs.

    # Set up signals and background task
    _job_signals[new_job_id] = asyncio.Event()
    _active_jobs.add(new_job_id)

    # Always use _run_domain_enrich_job for restarts (it now has provider selection support)
    runner_kwargs = dict(
        job_id=new_job_id,
        rows=deduped_rows,
        domain_col=original_job['domain_col'],
        name_col=original_job.get('name_col'),
        first_name_col=original_job.get('first_name_col'),
        last_name_col=original_job.get('last_name_col'),
        linkedin_url_col=original_job.get('linkedin_url_col'),
        phone_col=original_job.get('phone_col'),
        company_name_col=original_job.get('company_name_col'),
        existing_email_col=original_job.get('existing_email_col'),
        max_results=original_job.get('max_results', 5),
        selected_providers=selected_providers,
        normalize_domains=orig_normalize,
        website_only=bool(original_job.get('website_only')),
        prepend_rows=prepend_rows,
    )

    if background_tasks is not None:
        background_tasks.add_task(_run_domain_enrich_job, **runner_kwargs)
    else:
        # Auto-resume path: no request scope, run as a bare asyncio task in
        # this worker (same lifecycle as every other enrichment runner).
        asyncio.create_task(_run_domain_enrich_job(**runner_kwargs))

    logger.info("Restarted enrichment job %s as new job %s with providers %s (auto=%s)",
                job_id, new_job_id, selected_providers, auto)

    return {
        "job_id": new_job_id,
        "total": len(deduped_rows),
        "restarted_from": job_id,
        "deduped_count": deduped_count,
    }


@router.post("/jobs/{job_id}/cancel")
async def cancel_enrichment_job(
    job_id: str,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    Cancel a running or queued enrichment job.

    Marks the job as cancelled in both the database (persistent) and in-memory set (for fast checking).
    Background task will check both sources and stop processing.
    """
    store = job_store.get_store()
    job = store.get_job(job_id)

    if not job:
        raise HTTPException(status_code=404, detail="Job not found")

    if job.get("job_type") != "enrichment":
        raise HTTPException(status_code=400, detail="Only enrichment jobs can be cancelled")

    if not _owns_job(job, current_user):
        raise HTTPException(status_code=403, detail="Access denied")

    if job["status"] not in ("queued", "running"):
        raise HTTPException(status_code=400, detail="Only running or queued jobs can be cancelled")

    # Add to in-memory cancelled set for fast checking by background task
    _cancelled_jobs.add(job_id)

    # Persist to database (survives worker restarts)
    store.save_job_state(job_id, "cancelled")

    # Also update database for persistent cancellation
    store.set_cancelled(job_id)

    # Remove from active jobs set and remove from persistence
    _active_jobs.discard(job_id)
    store.remove_job_state(job_id)

    # Wake up any SSE listeners
    sig = _job_signals.pop(job_id, None)
    if sig:
        sig.set()

    logger.info("Enrichment job %s cancellation requested by user %s", job_id, current_user["user_id"])

    return {
        "job_id": job_id,
        "status": "cancelled",
        "message": "Job has been cancelled. Any partial results can still be downloaded."
    }


def cleanup_stale_jobs() -> None:
    """Mark jobs as abandoned if they were running when server restarted.

    Uses heartbeat-based detection: a job is stale only if it has not received
    a heartbeat in the last 2 minutes. This prevents false positives when the
    server is restarted but the underlying job is still healthy.
    """
    store = job_store.get_store()
    stale = store.get_stale_running_jobs_by_heartbeat()
    for job_id in stale:
        store.set_abandoned(
            job_id,
            "Job was interrupted by a server restart. Your results so far are saved — "
            "use Resume/Restart to continue from where it stopped."
        )
        logger.warning("Marked stale enrichment job %s as abandoned on startup", job_id)


# =============================================================================
# List Building Tool - New Endpoints for Flow 1, 2, 3
# =============================================================================

# --- Request Models ---

class CompanySearchRequest(BaseModel):
    """Request model for company search (Flow 2)."""
    name: Optional[str] = None
    industry: Optional[list[str]] = None
    employee_range: Optional[list[str]] = None
    company_type: Optional[list[str]] = None
    country_code: Optional[str] = None
    limit: int = 100
    offset: int = 0


class SearchAndEnrichRequest(BaseModel):
    """Request model for search + enrich (Flow 2)."""
    name: Optional[str] = None
    industry: Optional[list[str]] = None
    employee_range: Optional[list[str]] = None
    company_type: Optional[list[str]] = None
    country_code: Optional[str] = None
    max_decision_makers: int = 5
    include_generic_emails: bool = True


# Canonical lead-universe buckets accepted by the Find People filter.
# Kept in sync with the DB classifier core.fn_classify_industry outputs and
# the frontend #findUniverse dropdown. Invalid values are rejected (422) so a
# typo or case error surfaces clearly instead of silently returning no leads.
_VALID_LEAD_UNIVERSES = frozenset({"local_business", "b2b_agency", "saas", "ecom"})


class EmployeeSearchRequest(BaseModel):
    """Request model for direct people search (Flow: Find People)."""
    seniority: Optional[list[str]] = None
    function: Optional[list[str]] = None
    geo_country: Optional[list[str]] = None
    industry: Optional[list[str]] = None
    title_keywords: Optional[str] = None
    name_contains: Optional[str] = None
    has_email: Optional[bool] = None
    universe: Optional[str] = None
    limit: int = 50
    offset: int = 0

    @field_validator("universe")
    @classmethod
    def _normalize_universe(cls, v: Optional[str]) -> Optional[str]:
        """Normalize case and reject unknown buckets so a typo returns a clear
        422 instead of a silent empty result. Empty/None means 'all universes'."""
        if v is None or not v.strip():
            return None
        norm = v.strip().lower()
        if norm not in _VALID_LEAD_UNIVERSES:
            raise ValueError(
                "universe must be one of "
                f"{sorted(_VALID_LEAD_UNIVERSES)} (or omitted for all); got {v!r}"
            )
        return norm


class LinkedInEnrichRequest(BaseModel):
    """Request model for LinkedIn enrichment (Flow 3)."""
    upload_id: str
    linkedin_col: str
    include_company: bool = True


class LinkedInV2Request(BaseModel):
    """Request model for unified LinkedIn enrichment (personal + company).

    include_phone (2026-09): attach provider-returned phone numbers to the
    job's output rows (no extra paid phone lookups). Default False omits
    phones (unchanged behavior).
    """
    upload_id: str
    personal_linkedin_col: Optional[str] = None
    company_linkedin_col: Optional[str] = None
    max_dms: int = 5
    include_company: bool = True
    include_phone: bool = False


# =============================================================================
# LEGACY ENDPOINTS
# These endpoints are kept for backward compatibility but are NOT used by
# the current frontend. The frontend now uses:
#   - /flows/domain-enrich (with provider selection)
#   - /by-linkedin-v2 (unified LinkedIn enrichment)
#
# To revert: Update frontend to call these endpoints instead of the new ones.
# =============================================================================

# --- Legacy Flow 1: Domain Enrichment (Extended) ---
# FRONTEND NOW USES: /flows/domain-enrich (with provider selection)

@router.post("/by-domains")
async def enrich_by_domains(
    req: StartJobRequest,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    [LEGACY] Flow 1: Domain → Generic Emails + Decision Makers

    DEPRECATED: Use /flows/domain-enrich instead for provider selection.

    Upload a CSV with domains and get:
    - Generic emails per domain
    - Up to 5 decision makers per company

    This extends the existing enrichment endpoint with additional options.
    Uses _run_job (pipeline-based) instead of _run_domain_enrich_job.
    """
    upload_path = UPLOAD_DIR / f"{req.upload_id}.csv"
    if not upload_path.exists():
        raise HTTPException(status_code=404, detail="Upload not found.")

    try:
        df = pd.read_csv(str(upload_path), skipinitialspace=True)
    except pd.errors.ParserError as pe:
        # 2026-12-01: malformed CSVs (unescaped quotes) crashed endpoints with
        # unhandled 500s ("EOF inside string starting at row N") — return a
        # clean, actionable 400 instead.
        raise HTTPException(
            status_code=400,
            detail={
                "error": "malformed_csv",
                "message": f"Your CSV could not be parsed: {pe}",
                "action": "Check for unescaped quotation marks in the reported row; re-save the file as clean CSV and re-upload.",
            },
        )
    if req.domain_col not in df.columns:
        raise HTTPException(
            status_code=400, detail=f"Column '{req.domain_col}' not found in CSV."
        )

    rows = df.fillna("").astype(str).to_dict(orient="records")
    # Build cascade from titles if provided, otherwise use default
    title_cascade = _titles_to_cascade(req.titles or "")
    cascade = title_cascade if title_cascade else blitz_client.DEFAULT_CASCADE
    # strict_titles=False escape hatch (persisted so resume keeps the opt-out)
    if req.strict_titles is False and title_cascade:
        cascade = title_filter.mark_cascade_strict_off(cascade)

    # Read metadata
    metadata_path = UPLOAD_DIR / f"{req.upload_id}.metadata.json"
    original_filename = ""
    if metadata_path.exists():
        try:
            metadata = json.loads(metadata_path.read_text())
            original_filename = metadata.get("original_filename", "")
        except Exception:
            pass

    job_id = str(uuid.uuid4())
    store = job_store.get_store()
    cascade_json = json.dumps(cascade) if cascade else None

    store.create_enrichment_job(
        job_id=job_id,
        user_id=current_user["user_id"],
        total=len(rows),
        filename=str(req.upload_id),
        domain_col=req.domain_col,
        original_filename=original_filename,
        name_col=req.name_col,
        first_name_col=req.first_name_col,
        last_name_col=req.last_name_col,
        cascade_config=cascade_json,
        max_results=req.max_results,
        linkedin_url_col=req.linkedin_url_col,
        phone_col=req.phone_col,
        company_name_col=req.company_name_col,
        existing_email_col=req.existing_email_col,
        source_type="csv_upload",
    )

    _job_signals[job_id] = asyncio.Event()
    _active_jobs.add(job_id)

    background_tasks.add_task(
        _run_job,
        job_id=job_id,
        rows=rows,
        domain_col=req.domain_col,
        name_col=req.name_col,
        first_name_col=req.first_name_col,
        last_name_col=req.last_name_col,
        cascade=cascade,
        max_results=req.max_results,
        write_incremental=True,
        linkedin_url_col=req.linkedin_url_col,
        phone_col=req.phone_col,
        company_name_col=req.company_name_col,
        existing_email_col=req.existing_email_col,
    )

    return {"job_id": job_id, "total": len(rows), "flow": "domain_enrichment"}


class ProviderToggleRequest(BaseModel):
    """
    Request with optional provider selection for Flow 1 using list_builder.

    Fields:
        upload_id: ID of the uploaded CSV file to process.
        domain_col: Name of the column containing company domains. OPTIONAL
            since 2026-11-11 (PR-2.1): a CSV with only company LinkedIn URLs
            (or company names, when ENABLE_NAME_RESOLVER arms resolution) is
            accepted — at least ONE identifier column (domain, company
            LinkedIn, linkedin_url carrying /company/ URLs, company_name)
            must be present and exist in the CSV.
        name_col: Optional column name for full names.
        first_name_col: Optional column name for first names.
        last_name_col: Optional column name for last names.
        max_results: Maximum number of contacts per domain (default: 5).
        providers: List of providers to use (e.g., ["blitz", "better_enrich"]).
            contacts_db is always used first and cannot be disabled.
            If None, all enabled providers are used.
        linkedin_url_col: Optional column name for LinkedIn URLs.
        phone_col: Optional column name for phone numbers.
        company_name_col: Optional column name for company names.
        existing_email_col: Optional column name for existing emails.
        titles: Optional comma-separated titles for fuzzy search.
            Example: "dentist,orthodontist,dmd"
            Enables fuzzy matching against LinkedIn headlines.
            Leave empty for default business titles (Owner, CEO, VP, Director).
            Max 50 titles.
        normalize_domains: Whether to normalize domain formats (default: True).
        dedupe_by_domain: Whether to deduplicate results by domain (default: True).
        exact_titles: When True, title tokens are sent to providers as
            bracket-wrapped exact matches ([CEO]) instead of fuzzy
            substrings. Default False keeps the historical fuzzy behavior.
        include_phone: Attach provider-returned phone numbers to the job's
            output rows (no extra paid phone lookups). Default False omits
            phones.
        phone_for_all: Attach phones to ALL contacts per domain, not just
            the winning one — may trigger extra phone lookups. Default
            False. No effect when include_phone is False.
    """
    upload_id: str
    domain_col: Optional[str] = None  # PR-2.1: optional when other identifiers exist
    name_col: Optional[str] = None
    first_name_col: Optional[str] = None
    last_name_col: Optional[str] = None
    max_results: int = 5
    # List of providers to use (e.g., ["blitz", "better_enrich"])
    # contacts_db is always used first and cannot be disabled
    # If None, all enabled providers are used
    providers: Optional[list[str]] = None
    # Optional column mappings for high-value identifiers. All optional and
    # backward-compatible: when omitted, the request behaves as before.
    linkedin_url_col: Optional[str] = None
    company_linkedin_col: Optional[str] = None
    phone_col: Optional[str] = None
    company_name_col: Optional[str] = None
    existing_email_col: Optional[str] = None
    # Optional comma-separated titles for fuzzy search
    # Example: "dentist,orthodontist,dmd"
    # Enables fuzzy matching against LinkedIn headlines
    # Leave empty for default business titles (Owner, CEO, VP, Director)
    titles: Optional[str] = None
    # strict_titles=False disables the LOCAL title gate (escape hatch for
    # volume-over-precision: provider-fuzzy matches pass through untouched).
    # Default True: contacts must match the requested titles locally
    # (synonym-aware) after every discovery path, or they are dropped.
    strict_titles: bool = True
    # Pre-processing flags. Both default ON to preserve existing behavior.
    normalize_domains: bool = True
    dedupe_by_domain: bool = True
    # Phase 2 (2026-07-22): optional Contacts DB source filter (e.g.
    # "outscraper"). When set, narrows the by-company internal-DB lookup to
    # contacts tagged with that source only. ``None`` → all sources (today's
    # behavior — no regression). NOT a cascade provider; ignored by the paid
    # waterfall.
    source: Optional[str] = None
    # Website-only mode (2026-08-27): read exclusively from the website_scrape
    # cohort already synced into the Contacts DB. ZERO paid providers, no
    # company fallback, no mailtester — emails preserved as stored. Data is as
    # fresh as the last nightly sync (see /api/enrichment/website-scrape/status).
    website_only: bool = False
    # Scraper.tech provenance fix: tag all enriched leads with this universe
    # (e.g., 'local_business') so write-back carries the origin forward.
    lead_universe: Optional[str] = None
    # Exact-title mode (2026-09): bracket-wrapped ([CEO]) provider title
    # matching instead of fuzzy substrings. Default False = fuzzy (unchanged).
    exact_titles: bool = False
    # Recent hires only (2026-10-15): Blitz is_recent_hire — only people who
    # changed jobs in the last 90 days (waterfall cascades + find-people
    # prepass). Default False = full coverage (unchanged). NARROWS results.
    recent_hires_only: bool = False
    # Optional human-readable name shown on the Jobs page (jobs.display_name).
    job_name: Optional[str] = None
    # Phone bundle (2026-09): attach provider-returned phones to output rows.
    # Default False keeps output phone-free (unchanged).
    include_phone: bool = False
    # Phone for ALL contacts per domain; may trigger extra paid phone
    # lookups. Default False. No effect when include_phone is off.
    phone_for_all: bool = False
    # PR-2.4 (2026-11-11): QuickEnrich dataset-search depth, 1..20 pages of
    # 20 employees-with-email (server clamps to the
    # QUICKENRICH_DATASET_MAX_PAGES_CEIL ceiling — raised 10→20 on the
    # unlimited plan, 2026-11-26). Default None = env
    # QUICKENRICH_DATASET_MAX_PAGES (2). Each extra page can return up to 20
    # more employee rows per company — bounded opt-in, still capped.
    dataset_max_pages: Optional[int] = None
    # PR-2.5 (2026-11-11): optional person country for the BLITZ search lane
    # only (cascade location filter). Other providers match on their own
    # data and may return other locations — the UI says so explicitly.
    person_location_country: Optional[str] = None
    # 2026-11-25 (B1): per-request name-resolution opt-in for name-only rows.
    # Tri-state with ENABLE_NAME_RESOLVER: env "false" stays a hard kill-switch
    # (flag ignored), env "true" resolves regardless, unset -> this flag decides.
    resolve_names: bool = False


@router.post("/flows/domain-enrich")
async def domain_enrich_with_providers(
    req: ProviderToggleRequest,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    Flow 1: Domain → Generic Emails + Decision Makers

    This endpoint uses the list_builder pipeline with provider selection.
    Provider selection allows users to choose which enrichment providers to use.

    Cascade order: Contacts DB (always) → (selected providers in order)
    Stop on first hit - if a provider finds contacts, later providers are skipped.

    Title Filtering:
    - Use the 'titles' field for fuzzy search against LinkedIn headlines.
    - Example: "dentist,orthodontist,dmd" finds professionals with those titles.
    - Leave empty for default business titles (Owner, CEO, VP, Director).
    - Max 50 titles supported.
    """
    upload_path = UPLOAD_DIR / f"{req.upload_id}.csv"
    if not upload_path.exists():
        raise HTTPException(status_code=404, detail="Upload not found.")

    try:
        df = pd.read_csv(str(upload_path), skipinitialspace=True)
    except pd.errors.ParserError as pe:
        # 2026-12-01: malformed CSVs (unescaped quotes) crashed endpoints with
        # unhandled 500s ("EOF inside string starting at row N") — return a
        # clean, actionable 400 instead.
        raise HTTPException(
            status_code=400,
            detail={
                "error": "malformed_csv",
                "message": f"Your CSV could not be parsed: {pe}",
                "action": "Check for unescaped quotation marks in the reported row; re-save the file as clean CSV and re-upload.",
            },
        )
    # PR-2.1 (2026-11-11): at least ONE company identifier column must be
    # supplied AND exist. domain remains first-class; company-LinkedIn-only
    # and name-only lists are accepted (name-only rows resolve to domains
    # only when ENABLE_NAME_RESOLVER arms the resolver — otherwise they are
    # skipped with row-level reasons, never silently dropped).
    identifier_cols = [
        ("domain", req.domain_col),
        ("company_linkedin_col", req.company_linkedin_col),
        ("linkedin_url_col", req.linkedin_url_col),
        ("company_name_col", req.company_name_col),
    ]
    present = [label for label, col in identifier_cols if col]
    if not present:
        raise HTTPException(
            status_code=400,
            detail="Provide at least one company identifier column: domain, "
                   "company_linkedin_col, linkedin_url_col, or company_name_col.",
        )
    for label, col in identifier_cols:
        if col and col not in df.columns:
            raise HTTPException(
                status_code=400, detail=f"Column '{col}' ({label}) not found in CSV."
            )

    # Validate titles if provided
    if req.titles is not None and req.titles != "":
        title_list = [t.strip() for t in req.titles.split(",")]
        if not title_list or all(t == "" for t in title_list):
            raise HTTPException(
                status_code=400,
                detail="Titles cannot be empty"
            )
        if len(title_list) > 50:
            raise HTTPException(
                status_code=400,
                detail="Maximum 50 titles allowed. Contact support for bulk operations."
            )

    # Convert titles to cascade_config if provided
    cascade_json = None
    if req.titles and req.titles.strip():
        cascade = _titles_to_cascade(req.titles)
        if cascade:
            # strict_titles=False escape hatch: stamp the marker into the
            # persisted cascade so resume/restart preserves the opt-out.
            if req.strict_titles is False:
                cascade = title_filter.mark_cascade_strict_off(cascade)
            # PR-2.5: person-location rides INSIDE the persisted cascade
            # (Blitz `location` tier field) so restart/resume keeps it.
            loc = (req.person_location_country or "").strip()
            if loc:
                cascade = [{**tier, "location": [loc]} for tier in cascade]
            cascade_json = json.dumps(cascade)

    rows = df.fillna("").astype(str).to_dict(orient="records")

    # Inject lead_universe tag (for scraper.tech/local-business provenance fix)
    if hasattr(req, 'lead_universe') and req.lead_universe:
        for row in rows:
            row['lead_universe'] = req.lead_universe

    # Pre-processing: dedupe by domain column (default ON). Runs BEFORE
    # job creation so total reflects unique rows. deduped_count and the
    # raw skipped values are persisted for auditability.
    if req.dedupe_by_domain and req.domain_col:
        deduped_rows, deduped_count, skipped_domains = identifier_utils.dedupe_rows_by_domain(
            rows, req.domain_col, req.normalize_domains
        )
    elif req.dedupe_by_domain:
        # No domain column: dedupe by company-URL identity (explicit column
        # first, then any /company/ URL in linkedin_url_col); rows with
        # neither keep first-wins by company_name, blanks pass through.
        from enrichment import list_builder as _lb

        def _row_key(row):
            for col in (req.company_linkedin_col, req.linkedin_url_col):
                if col:
                    url = identifier_utils.normalize_linkedin_url(row.get(col) or "")
                    if url and _lb._is_company_linkedin_url(url):
                        return "li:" + url
            nm = str(row.get(req.company_name_col) or "").strip().lower() if req.company_name_col else ""
            return ("name:" + nm) if nm else ""

        seen_keys: set = set()
        deduped_rows, skipped_domains = [], []
        for row in rows:
            key = _row_key(row)
            if key and key in seen_keys:
                skipped_domains.append(key)
                continue
            if key:
                seen_keys.add(key)
            deduped_rows.append(row)
        deduped_count = len(skipped_domains)
    else:
        deduped_rows, deduped_count, skipped_domains = rows, 0, []

    # Read metadata
    metadata_path = UPLOAD_DIR / f"{req.upload_id}.metadata.json"
    original_filename = ""
    if metadata_path.exists():
        try:
            metadata = json.loads(metadata_path.read_text())
            original_filename = metadata.get("original_filename", "")
        except Exception:
            pass

    # Validate providers if provided
    if req.providers:
        invalid = [p for p in req.providers if p not in list_builder.VALID_PROVIDERS]
        if invalid:
            raise HTTPException(
                status_code=400,
                detail=f"Invalid providers: {invalid}. Valid: {list(list_builder.VALID_PROVIDERS)}"
            )

    job_id = str(uuid.uuid4())
    store = job_store.get_store()

    store.create_enrichment_job(
        job_id=job_id,
        user_id=current_user["user_id"],
        total=len(deduped_rows),
        filename=str(req.upload_id),
        domain_col=req.domain_col or "",
        original_filename=original_filename,
        name_col=req.name_col,
        first_name_col=req.first_name_col,
        last_name_col=req.last_name_col,
        cascade_config=cascade_json,
        max_results=req.max_results,
        selected_providers=req.providers,
        linkedin_url_col=req.linkedin_url_col,
        source_type="csv_upload",
        phone_col=req.phone_col,
        company_name_col=req.company_name_col,
        existing_email_col=req.existing_email_col,
        normalize_domains=req.normalize_domains,
        dedupe_by_domain=req.dedupe_by_domain,
        deduped_rows=deduped_count,
        dedupe_skipped_domains=json.dumps(skipped_domains),
        website_only=req.website_only,
        display_name=_sanitize_job_name(req.job_name),
    )

    _job_signals[job_id] = asyncio.Event()
    _active_jobs.add(job_id)

    # PR-2.4: arm the per-job QE page-cap override (clamped) BEFORE the
    # runner task is created so it inherits the context.
    quickenrich_client.PAGE_CAP_OVERRIDE.set(
        quickenrich_client.clamp_page_cap_override(req.dataset_max_pages)
    )

    background_tasks.add_task(
        _run_domain_enrich_job,
        job_id=job_id,
        rows=deduped_rows,
        domain_col=req.domain_col or "",
        name_col=req.name_col,
        first_name_col=req.first_name_col,
        last_name_col=req.last_name_col,
        linkedin_url_col=req.linkedin_url_col,
        company_linkedin_col=req.company_linkedin_col,
        phone_col=req.phone_col,
        company_name_col=req.company_name_col,
        existing_email_col=req.existing_email_col,
        max_results=req.max_results,
        selected_providers=req.providers,
        normalize_domains=req.normalize_domains,
        source=req.source,
        website_only=req.website_only,
        exact_titles=req.exact_titles,
        recent_hires_only=req.recent_hires_only,
        include_phone=req.include_phone,
        phone_for_all=req.phone_for_all,
        resolve_names=req.resolve_names,
    )

    return {
        "job_id": job_id,
        "total": len(deduped_rows),
        "flow": "domain_enrichment",
        "deduped_count": deduped_count,
    }


async def _run_domain_enrich_job(
    job_id: str,
    rows: list[dict[str, Any]],
    domain_col: str,  # PR-2.1: '' when the CSV carries no domain column (LinkedIn/name-only lists)
    name_col: Optional[str],
    first_name_col: Optional[str],
    last_name_col: Optional[str],
    linkedin_url_col: Optional[str] = None,
    company_linkedin_col: Optional[str] = None,
    phone_col: Optional[str] = None,
    company_name_col: Optional[str] = None,
    existing_email_col: Optional[str] = None,
    max_results: int = 5,
    selected_providers: Optional[list[str]] = None,
    normalize_domains: bool = True,
    source: Optional[str] = None,
    website_only: bool = False,
    prepend_rows: Optional[list[dict]] = None,
    exact_titles: bool = False,  # 2026-09: bracket-exact provider title matching
    recent_hires_only: bool = False,  # 2026-10-15: Blitz is_recent_hire (<90d job-changers)
    include_phone: bool = False,  # 2026-09: attach provider-returned phones
    phone_for_all: bool = False,  # 2026-09: phones for every contact (extra cost)
    resolve_names: bool = False,  # 2026-11-25 (B1): per-request name-resolution opt-in
):
    """Background task to run domain enrichment using list_builder."""
    store = job_store.get_store()
    store.set_running(job_id)
    # Set initial heartbeat so cleanup_stale_jobs doesn't mark us as abandoned too soon
    store.heartbeat(job_id)
    seq = [0]

    output_path = OUTPUT_DIR / f"{job_id}.csv"

    # Phase 1: per-job collector; drained by ``_run_background_sync``.
    collector = RawContactCollector(job_id=job_id)

    # Start heartbeat task (updates last_heartbeat every 30s)
    async def heartbeat_loop():
        try:
            while True:
                await asyncio.sleep(30)
                try:
                    heartbeat_store = job_store.get_store()
                    heartbeat_store.heartbeat(job_id)
                except Exception as hb_err:
                    logger.warning("Heartbeat failed for %s: %s", job_id, hb_err)
        except asyncio.CancelledError:
            pass

    heartbeat_task = asyncio.create_task(heartbeat_loop())

    async def on_progress(e: dict[str, Any]):
        try:
            # Get fresh store instance and commit immediately
            progress_store = job_store.get_store()
            progress_store.append_event(job_id, seq[0], e)
            # Force commit to ensure event is saved
            progress_store.conn.commit()
            seq[0] += 1
            sig = _job_signals.get(job_id)
            if sig:
                sig.set()
                sig.clear()
        except Exception as prog_err:
            logger.error("Progress callback failed for job %s: %s", job_id, prog_err)

    # Shared progress store for record_provider_use closure below
    progress_store = job_store.get_store()

    try:
        # Check job cancellation
        def check_job_cancelled(jid: str) -> bool:
            check_store = job_store.get_store()
            return check_store.is_job_cancelled_or_abandoned(jid)

        # Track which providers are actually used
        used_providers_set: set[str] = set()
        def record_provider_use(provider: str) -> None:
            if provider not in used_providers_set:
                used_providers_set.add(provider)
                # Also persist to DB periodically
                progress_store.update_used_providers(job_id, provider)

        output_rows = await list_builder.run_domain_enrichment(
            rows=rows,
            domain_col=domain_col,
            name_col=name_col,
            first_name_col=first_name_col,
            last_name_col=last_name_col,
            max_decision_makers=max_results,
            include_generic_emails=True,
            on_progress=on_progress,
            selected_providers=selected_providers,
            cancelled_jobs=_cancelled_jobs,
            check_cancelled=check_job_cancelled,
            job_id=job_id,
            record_provider_use=record_provider_use,
            normalize_domains=normalize_domains,
            collector=collector,
            company_linkedin_col=company_linkedin_col,
            linkedin_url_col=linkedin_url_col,
            source=source,
            website_only=website_only,
            output_path=output_path,
            write_incremental=True,
            dedupe_on=_job_dedupe_on(job_id),
            phone_col=phone_col,
            company_name_col=company_name_col,
            existing_email_col=existing_email_col,
            return_partial_on_cancel=True,
            prepend_rows=prepend_rows,
            **_forward_compat_kwargs(
                list_builder.run_domain_enrichment,
                exact_titles=exact_titles,
                recent_hires_only=recent_hires_only,
                include_phone=include_phone,
                phone_for_all=phone_for_all,
                resolve_names=resolve_names,
            ),
        )

        # The incremental writer (write_incremental=True above) already flushed
        # every completed batch to output_path WITH input_* columns attached.
        # This block is now a FALLBACK: it runs only if the incremental writer
        # could not initialise (csv_writer came back None) and no file exists —
        # so the job never ends up 'done'/'partial' without a CSV. Dead path on
        # the normal incremental run (file already exists -> skipped).
        if output_rows and not output_path.exists():
            for out_row in output_rows:
                payload = identifier_utils.build_row_identifier_payload(
                    out_row,
                    domain_col=domain_col,
                    name_col=name_col,
                    first_name_col=first_name_col,
                    last_name_col=last_name_col,
                    linkedin_url_col=linkedin_url_col,
                    phone_col=phone_col,
                    company_name_col=company_name_col,
                    existing_email_col=existing_email_col,
                )
                identifier_utils.attach_input_columns(out_row, payload)
            out_df = pd.DataFrame(output_rows)
            input_cols = [c for c in out_df.columns if c not in list_builder.ENRICHED_COLUMNS]
            ordered = input_cols + [c for c in list_builder.ENRICHED_COLUMNS if c in out_df.columns]
            out_df[ordered].to_csv(str(output_path), index=False)
            logger.warning("Job %s: incremental writer was inactive; wrote %d rows end-of-run as fallback", job_id, len(output_rows))
        elif not output_rows and not output_path.exists():
            output_path.write_text("")

        # Cancel/abandon handling. With return_partial_on_cancel=True the
        # pipeline RETURNS whatever completed (it does not raise), and the
        # incremental writer has already flushed those batches to output_path.
        # Mark the job 'partial' (downloadable + resumable), register the partial
        # path so the UI's "Download Partial" button appears, and drain any
        # remaining contacts to the DB as a safety net (idempotent). For a normal
        # completed job this check is False and is skipped.
        _cancelled_mid_run = (job_id in _cancelled_jobs) or check_job_cancelled(job_id)
        if _cancelled_mid_run:
            _cancelled_jobs.discard(job_id)
            _has_partial = output_path.exists() and output_path.stat().st_size > 0
            if output_rows or _has_partial:
                store.set_status(job_id, "partial")
                try:
                    store.set_partial_output_path(job_id, str(output_path))
                except Exception as perr:
                    logger.warning("Job %s: set_partial_output_path failed: %s", job_id, perr)
                logger.info("Domain enrich job %s stopped mid-run: partial CSV at %s (%d output rows)", job_id, output_path, len(output_rows))
            else:
                store.set_failed(job_id, "Job was cancelled by user.")
                logger.info("Domain enrich job %s cancelled before any rows completed", job_id)
            try:
                await _run_background_sync(job_id, output_path, collector=collector)
            except Exception as drain_err:
                logger.error("Partial-job contacts drain failed for %s: %s", job_id, drain_err)
            return

        # Defensive guard: 0 output rows on a non-empty input is always a bug.
        # Phase 1a in list_builder raises when every row fails, but a silent
        # zero (e.g. every row returned [] legitimately, which shouldn't be
        # possible) should still surface as `failed` — not `done` with a
        # 0-byte CSV the user might try to download. See csv_jobs_silent_failure_2026-07-13.md.
        rows_param_count = len(rows) if 'rows' in dir() else 0
        if len(output_rows) == 0 and rows_param_count > 0:
            raise RuntimeError(
                f"Job produced 0 output rows from {rows_param_count} input rows. "
                f"This is always a bug — check logs for 'Row processing failed' warnings."
            )

        store._mark_done_and_cleanup(job_id, output_path)
        logger.info("Domain enrich job %s completed, %d output rows", job_id, len(output_rows))

        # Sync results back to Contacts DB (async, non-blocking)
        asyncio.create_task(_run_background_sync(job_id, output_path, collector=collector))

        # Website-email followup (2026-09-29): auto-submit the job's no-email
        # misses to the webscrapedash scrape-emails API. Fire-and-forget with a
        # blanket guard inside — a followup outage must never touch this job.
        asyncio.create_task(webscrape_followup.auto_submit_for_job(job_id, output_path))

        # Send notification
        job = store.get_enrichment_job(job_id)
        if job:
            await send_job_notification(
                recipients=get_notification_recipients(),
                job_type="enrichment",
                filename=job.get("original_filename") or job.get("filename", "Unknown"),
                status="done",
                total=job.get("total", 0),
                processed=job.get("processed", 0),
                emails_found=job.get("emails_found", 0)
            )

    except RuntimeError as e:
        error_msg = str(e)
        if "was cancelled" in error_msg or "was abandoned" in error_msg:
            # Check what kind of cancellation it was
            if "abandoned" in error_msg:
                final_error = "Job was abandoned due to server restart. Please retry from the jobs page."
            elif "cancelled by user" in error_msg:
                final_error = "Job was cancelled by user."
            else:
                final_error = error_msg

            logger.info("Domain enrich job %s stopped: %s", job_id, final_error)
            _cancelled_jobs.discard(job_id)

            if output_path.exists():
                partial_size = output_path.stat().st_size
                if partial_size > 0:
                    store.set_status(job_id, "partial")
                    try:
                        store.set_partial_output_path(job_id, str(output_path))
                    except Exception as perr:
                        logger.warning("Job %s: set_partial_output_path failed: %s", job_id, perr)
                    try:
                        await _run_background_sync(job_id, output_path, collector=collector)
                    except Exception as drain_err:
                        logger.error("Partial-job contacts drain failed for %s: %s", job_id, drain_err)
                    logger.info("Job %s has partial output: %d bytes", job_id, partial_size)
                else:
                    store.set_failed(job_id, final_error)
            else:
                store.set_failed(job_id, final_error)
        else:
            logger.exception("Domain enrich job %s failed: %s", job_id, e)
            store.set_failed(job_id, f"Job failed: {str(e)}")

    except Exception as e:
        logger.exception("Domain enrich job %s crashed: %s", job_id, e)
        store.set_failed(job_id, f"Job crashed: {str(e)}")

    finally:
        # Cancel heartbeat task
        if 'heartbeat_task' in locals():
            heartbeat_task.cancel()
        # Clean up state persistence
        try:
            cleanup_store = job_store.get_store()
            cleanup_store.remove_job_state(job_id)
        except Exception as cleanup_err:
            logger.warning("Failed to clean job state for %s: %s", job_id, cleanup_err)


# --- Flow 2: Company Search & Enrich ---

@router.post("/search/companies")
async def search_companies(
    req: CompanySearchRequest,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    Flow 2a: Search companies by criteria

    Search Blitz API for companies matching the given criteria.
    Returns list of companies with their LinkedIn URLs and details.
    """
    async with httpx.AsyncClient() as client:
        try:
            result = await blitz_client.company_search(
                client,
                name=req.name,
                industry=req.industry,
                employee_range=req.employee_range,
                company_type=req.company_type,
                country_code=req.country_code,
                limit=req.limit,
                offset=req.offset,
            )
            return {
                "count": result.get("count", 0),
                "total": result.get("total", 0),
                "results": result.get("results", []),
                "flow": "company_search",
            }
        except Exception as e:
            logger.error("Company search failed: %s", e)
            raise HTTPException(status_code=500, detail=f"Search failed: {str(e)}")


@router.post("/search/employees")
async def search_employees(
    req: EmployeeSearchRequest,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    Find People: direct people search against the internal contacts DB by
    role / function / location / industry (index-backed, free — no Blitz cost).
    Returns matching people with one best email each.
    """
    async with httpx.AsyncClient() as client:
        try:
            result = await contacts_client.search_people(
                client,
                seniority=",".join(req.seniority) if req.seniority else None,
                function=",".join(req.function) if req.function else None,
                geo_country=",".join(req.geo_country) if req.geo_country else None,
                industry=",".join(req.industry) if req.industry else None,
                title_keywords=req.title_keywords,
                name_contains=req.name_contains,
                has_email=req.has_email,
                universe=req.universe,
                limit=req.limit,
                offset=req.offset,
            )
            data = result or {}
            # SEG MX classification per person (flag-gated; verbatim pass-
            # through when the flag is off — rows are NOT filtered by
            # _strip_internal_fields_from_response on this endpoint).
            people = await _hydrate_people_with_seg(data.get("people", []))
            return {
                "total": data.get("total", 0),
                "limit": req.limit,
                "offset": req.offset,
                "people": people,
                "flow": "people_search",
            }
        except Exception as e:
            logger.error("People search failed: %s", e)
            raise HTTPException(status_code=500, detail=f"People search failed: {str(e)}")


@router.post("/search/companies/enrich")
async def search_and_enrich(
    req: SearchAndEnrichRequest,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    [LEGACY] Flow 2b: Search companies + Enrich

    DEPRECATED: This endpoint does not support provider selection.
    Use /flows/domain-enrich instead after extracting domains.

    1. Search for companies matching criteria
    2. Enrich each company with decision makers and emails

    Returns a job_id for tracking the enrichment process.
    Uses _run_job (pipeline-based) instead of _run_domain_enrich_job.
    """
    # First, search for companies
    async with httpx.AsyncClient() as client:
        try:
            search_result = await blitz_client.company_search(
                client,
                name=req.name,
                industry=req.industry,
                employee_range=req.employee_range,
                company_type=req.company_type,
                country_code=req.country_code,
                limit=500,  # Max companies to enrich
                offset=0,
            )
        except Exception as e:
            logger.error("Company search failed: %s", e)
            raise HTTPException(status_code=500, detail=f"Search failed: {str(e)}")

    companies = search_result.get("results", [])
    if not companies:
        raise HTTPException(status_code=400, detail="No companies found matching criteria.")

    # Create a job to track this enrichment
    job_id = str(uuid.uuid4())
    store = job_store.get_store()

    # Extract domains from companies (if available)
    domain_col = "domain"
    rows = []
    for company in companies:
        # Try to extract domain from LinkedIn URL or name
        domain = company.get("domain", "")
        if not domain and company.get("linkedin_url"):
            # Extract company name from LinkedIn URL as fallback
            name = company.get("name", "")
            if name:
                # Use lowercase, remove spaces as domain guess
                domain = name.lower().replace(" ", "") + ".com"
        if domain:
            row = {domain_col: domain}
            # Include original company data
            row["company_name"] = company.get("name", "")
            row["company_linkedin_url"] = company.get("linkedin_url", "")
            row["company_industry"] = company.get("industry", "")
            row["company_employee_count"] = str(company.get("employee_count", ""))
            rows.append(row)

    if not rows:
        raise HTTPException(status_code=400, detail="Could not extract domains from companies.")

    # Create enrichment job
    cascade_json = json.dumps(blitz_client.DEFAULT_CASCADE)

    store.create_enrichment_job(
        job_id=job_id,
        user_id=current_user["user_id"],
        total=len(rows),
        filename=f"search_enrich_{job_id[:8]}",
        domain_col=domain_col,
        original_filename=f"search_enrich_{job_id[:8]}.csv",
        cascade_config=cascade_json,
        max_results=req.max_decision_makers,
        source_type="search",
    )

    _job_signals[job_id] = asyncio.Event()
    _active_jobs.add(job_id)

    # Use _run_domain_enrich_job for provider selection support
    background_tasks.add_task(
        _run_domain_enrich_job,
        job_id=job_id,
        rows=rows,
        domain_col=domain_col,
        name_col=None,
        first_name_col=None,
        last_name_col=None,
        max_results=req.max_decision_makers,
        selected_providers=None,  # None = use all enabled providers
    )

    return {
        "job_id": job_id,
        "total": len(rows),
        "companies_found": len(companies),
        "flow": "search_and_enrich",
    }


# --- Legacy Flow 3: LinkedIn Enrichment ---
# FRONTEND NOW USES: /by-linkedin-v2 (unified personal + company LinkedIn)

@router.post("/by-linkedin")
async def enrich_by_linkedin(
    req: LinkedInEnrichRequest,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    [LEGACY] Flow 3: LinkedIn URLs → Full Enrichment

    DEPRECATED: Use /by-linkedin-v2 instead for personal + company URL support.

    Upload a CSV with LinkedIn URLs and get fully enriched data:
    - Person details (name, title, company)
    - Work email
    - Phone (if available)
    - Company details

    Uses _run_linkedin_job (pipeline-based) instead of _run_linkedin_v2_job.
    """
    upload_path = UPLOAD_DIR / f"{req.upload_id}.csv"
    if not upload_path.exists():
        raise HTTPException(status_code=404, detail="Upload not found.")

    try:
        df = pd.read_csv(str(upload_path), skipinitialspace=True)
    except pd.errors.ParserError as pe:
        # 2026-12-01: malformed CSVs (unescaped quotes) crashed endpoints with
        # unhandled 500s ("EOF inside string starting at row N") — return a
        # clean, actionable 400 instead.
        raise HTTPException(
            status_code=400,
            detail={
                "error": "malformed_csv",
                "message": f"Your CSV could not be parsed: {pe}",
                "action": "Check for unescaped quotation marks in the reported row; re-save the file as clean CSV and re-upload.",
            },
        )
    if req.linkedin_col not in df.columns:
        raise HTTPException(
            status_code=400, detail=f"Column '{req.linkedin_col}' not found in CSV."
        )

    rows = df.fillna("").astype(str).to_dict(orient="records")

    # Read metadata
    metadata_path = UPLOAD_DIR / f"{req.upload_id}.metadata.json"
    original_filename = ""
    if metadata_path.exists():
        try:
            metadata = json.loads(metadata_path.read_text())
            original_filename = metadata.get("original_filename", "")
        except Exception:
            pass

    job_id = str(uuid.uuid4())
    store = job_store.get_store()

    store.create_enrichment_job(
        job_id=job_id,
        user_id=current_user["user_id"],
        total=len(rows),
        filename=str(req.upload_id),
        domain_col=req.linkedin_col,  # Using domain_col to store linkedin_col reference
        source_type="linkedin",
        original_filename=original_filename,
        name_col=None,
        first_name_col=None,
        last_name_col=None,
        cascade_config=None,
        max_results=1,
    )

    _job_signals[job_id] = asyncio.Event()
    _active_jobs.add(job_id)

    background_tasks.add_task(
        _run_linkedin_job,
        job_id=job_id,
        rows=rows,
        linkedin_col=req.linkedin_col,
        include_company=req.include_company,
    )

    return {"job_id": job_id, "total": len(rows), "flow": "linkedin_enrichment"}


async def _run_linkedin_job(
    job_id: str,
    rows: list[dict[str, Any]],
    linkedin_col: str,
    include_company: bool = True,
):
    """Background task to run LinkedIn enrichment job."""
    store = job_store.get_store()
    store.set_running(job_id)
    # Set initial heartbeat so cleanup_stale_jobs doesn't mark us as abandoned too soon
    store.heartbeat(job_id)
    seq = [0]

    output_path = OUTPUT_DIR / f"{job_id}.csv"

    # Phase 1: per-job collector. The legacy ``run_linkedin_enrichment``
    # path does not feed the collector (person-level captures come in a
    # later phase), but we still create + drain so the code path is
    # uniform with the other job runners and any future captures land
    # automatically.
    collector = RawContactCollector(job_id=job_id)

    # Start heartbeat task (updates last_heartbeat every 30s)
    async def heartbeat_loop():
        try:
            while True:
                await asyncio.sleep(30)
                try:
                    heartbeat_store = job_store.get_store()
                    heartbeat_store.heartbeat(job_id)
                except Exception as hb_err:
                    logger.warning("Heartbeat failed for %s: %s", job_id, hb_err)
        except asyncio.CancelledError:
            pass

    heartbeat_task = asyncio.create_task(heartbeat_loop())

    async def on_progress(e: dict[str, Any]):
        progress_store = job_store.get_store()
        progress_store.append_event(job_id, seq[0], e)
        seq[0] += 1

        # Write checkpoint every 100 rows for incremental resume
        row_index = e.get("index", 0)
        if row_index % 100 == 0:
            progress_store.write_checkpoint(job_id, row_index)

        sig = _job_signals.get(job_id)
        if sig:
            sig.set()
            sig.clear()

    try:
        # Check job cancellation (mirrors _run_domain_enrich_job)
        def check_job_cancelled(jid: str) -> bool:
            check_store = job_store.get_store()
            return check_store.is_job_cancelled_or_abandoned(jid)

        output_rows = await list_builder.run_linkedin_enrichment(
            rows=rows,
            linkedin_col=linkedin_col,
            on_progress=on_progress,
            record_provider_use=None,
            cancelled_jobs=_cancelled_jobs,
            check_cancelled=check_job_cancelled,
            job_id=job_id,
            output_path=output_path,
            write_incremental=True,
            return_partial_on_cancel=True,
        )

        # The incremental writer (write_incremental=True above) already flushed
        # every completed batch to output_path WITH input_* columns attached.
        # This block is now a FALLBACK: it runs only if the incremental writer
        # could not initialise (csv_writer came back None) and no file exists —
        # so the job never ends up 'done'/'partial' without a CSV. Dead path on
        # the normal incremental run (file already exists -> skipped). Mirrors
        # _run_domain_enrich_job.
        if output_rows and not output_path.exists():
            for out_row in output_rows:
                payload = identifier_utils.build_row_identifier_payload(
                    out_row,
                    linkedin_url_col=linkedin_col,
                )
                identifier_utils.attach_input_columns(out_row, payload)
            out_df = pd.DataFrame(output_rows)
            input_cols = [c for c in out_df.columns if c not in list_builder.ENRICHED_COLUMNS]
            ordered = input_cols + [c for c in list_builder.ENRICHED_COLUMNS if c in out_df.columns]
            out_df[ordered].to_csv(str(output_path), index=False)
            logger.warning("Job %s: incremental writer was inactive; wrote %d rows end-of-run as fallback", job_id, len(output_rows))
        elif not output_rows and not output_path.exists():
            output_path.write_text("")

        # Cancel/abandon handling. With return_partial_on_cancel=True the
        # pipeline RETURNS whatever completed (it does not raise), and the
        # incremental writer has already flushed those batches to output_path.
        # Mark the job 'partial' (downloadable + resumable), register the partial
        # path so the UI's "Download Partial" button appears, and drain any
        # remaining contacts to the DB as a safety net (idempotent). For a normal
        # completed job this check is False and is skipped. Mirrors
        # _run_domain_enrich_job.
        _cancelled_mid_run = (job_id in _cancelled_jobs) or check_job_cancelled(job_id)
        if _cancelled_mid_run:
            _cancelled_jobs.discard(job_id)
            _has_partial = output_path.exists() and output_path.stat().st_size > 0
            if output_rows or _has_partial:
                store.set_status(job_id, "partial")
                try:
                    store.set_partial_output_path(job_id, str(output_path))
                except Exception as perr:
                    logger.warning("Job %s: set_partial_output_path failed: %s", job_id, perr)
                logger.info("LinkedIn enrich job %s stopped mid-run: partial CSV at %s (%d output rows)", job_id, output_path, len(output_rows))
            else:
                store.set_failed(job_id, "Job was cancelled by user.")
                logger.info("LinkedIn enrich job %s cancelled before any rows completed", job_id)
            try:
                await _run_background_sync(job_id, output_path, collector=collector)
            except Exception as drain_err:
                logger.error("Partial-job contacts drain failed for %s: %s", job_id, drain_err)
            return

        store._mark_done_and_cleanup(job_id, output_path)
        logger.info("LinkedIn enrichment job %s completed, %d output rows", job_id, len(output_rows))

        # Sync results back to Contacts DB (async, non-blocking)
        asyncio.create_task(_run_background_sync(job_id, output_path, collector=collector))

    except Exception as e:
        error_msg = str(e)
        # Cancel/abandon exception path: the incremental writer has already
        # flushed completed batches to output_path. Mark 'partial' if a
        # non-empty file exists, drain contacts as a safety net. Mirrors
        # _run_domain_enrich_job.
        if "was cancelled" in error_msg or "was abandoned" in error_msg:
            if "abandoned" in error_msg:
                final_error = "Job was abandoned due to server restart. Please retry from the jobs page."
            elif "cancelled by user" in error_msg:
                final_error = "Job was cancelled by user."
            else:
                final_error = error_msg

            logger.info("LinkedIn enrich job %s stopped: %s", job_id, final_error)
            _cancelled_jobs.discard(job_id)

            if output_path.exists() and output_path.stat().st_size > 0:
                store.set_status(job_id, "partial")
                try:
                    store.set_partial_output_path(job_id, str(output_path))
                except Exception as perr:
                    logger.warning("Job %s: set_partial_output_path failed: %s", job_id, perr)
                try:
                    await _run_background_sync(job_id, output_path, collector=collector)
                except Exception as drain_err:
                    logger.error("Partial-job contacts drain failed for %s: %s", job_id, drain_err)
                logger.info("Job %s has partial output at %s", job_id, output_path)
            else:
                store.set_failed(job_id, final_error)
        else:
            logger.exception("LinkedIn enrichment job %s failed: %s", job_id, e)
            if output_path.exists() and output_path.stat().st_size > 0:
                store._mark_done_and_cleanup(job_id, output_path)
                # Even on partial success, attempt a sync of whatever rows landed.
                asyncio.create_task(_run_background_sync(job_id, output_path, collector=collector))
            else:
                store.set_failed(job_id, str(e))

    finally:
        # Cancel heartbeat task
        if 'heartbeat_task' in locals():
            heartbeat_task.cancel()
        _active_jobs.discard(job_id)
        sig = _job_signals.pop(job_id, None)
        if sig:
            sig.set()


# --- Unified LinkedIn Enrichment (personal + company) ---

@router.post("/by-linkedin-v2")
async def enrich_by_linkedin_v2(
    req: LinkedInV2Request,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    Unified enrichment using personal and/or company LinkedIn URLs.

    Accepts a CSV upload and supports two LinkedIn columns:
    - personal_linkedin_col: personal LinkedIn profile URLs
    - company_linkedin_col: company LinkedIn Page URLs

    At least one column must be provided. The endpoint calls
    list_builder.run_unified_linkedin_enrichment() in the background.
    """
    # Step 1: Validate at least one column is provided
    if not req.personal_linkedin_col and not req.company_linkedin_col:
        raise HTTPException(
            status_code=400,
            detail="At least one of personal_linkedin_col or company_linkedin_col must be provided.",
        )

    # Step 2: Locate upload CSV
    upload_path = UPLOAD_DIR / f"{req.upload_id}.csv"
    if not upload_path.exists():
        raise HTTPException(status_code=404, detail="Upload not found.")

    # Step 3: Read CSV and validate columns
    try:
        df = pd.read_csv(str(upload_path), skipinitialspace=True)
    except pd.errors.ParserError as pe:
        # 2026-12-01: malformed CSVs (unescaped quotes) crashed endpoints with
        # unhandled 500s ("EOF inside string starting at row N") — return a
        # clean, actionable 400 instead.
        raise HTTPException(
            status_code=400,
            detail={
                "error": "malformed_csv",
                "message": f"Your CSV could not be parsed: {pe}",
                "action": "Check for unescaped quotation marks in the reported row; re-save the file as clean CSV and re-upload.",
            },
        )

    if req.personal_linkedin_col and req.personal_linkedin_col not in df.columns:
        raise HTTPException(
            status_code=400,
            detail=f"Column '{req.personal_linkedin_col}' not found in CSV.",
        )
    if req.company_linkedin_col and req.company_linkedin_col not in df.columns:
        raise HTTPException(
            status_code=400,
            detail=f"Column '{req.company_linkedin_col}' not found in CSV.",
        )

    rows = df.fillna("").astype(str).to_dict(orient="records")

    # Step 4: Count valid rows (rows with at least one URL)
    valid_count = sum(
        1
        for r in rows
        if (req.personal_linkedin_col and str(r.get(req.personal_linkedin_col, "")).strip())
        or (req.company_linkedin_col and str(r.get(req.company_linkedin_col, "")).strip())
    )

    # Step 5: Read original filename from metadata
    metadata_path = UPLOAD_DIR / f"{req.upload_id}.metadata.json"
    original_filename = ""
    if metadata_path.exists():
        try:
            metadata = json.loads(metadata_path.read_text())
            original_filename = metadata.get("original_filename", "")
        except Exception:
            pass

    # Step 6: Create enrichment job
    job_id = str(uuid.uuid4())
    store = job_store.get_store()

    store.create_enrichment_job(
        job_id=job_id,
        user_id=current_user["user_id"],
        total=valid_count,
        filename=str(req.upload_id),
        domain_col=None,
        original_filename=original_filename,
        name_col=None,
        first_name_col=None,
        last_name_col=None,
        cascade_config=None,
        max_results=req.max_dms,
        source_type="linkedin",
    )

    _job_signals[job_id] = asyncio.Event()
    _active_jobs.add(job_id)

    # Step 7: Start background task
    background_tasks.add_task(
        _run_linkedin_v2_job,
        job_id=job_id,
        rows=rows,
        personal_linkedin_col=req.personal_linkedin_col,
        company_linkedin_col=req.company_linkedin_col,
        max_dms=req.max_dms,
        include_company=req.include_company,
        include_phone=req.include_phone,
    )

    return {"job_id": job_id, "total": valid_count, "flow": "linkedin_v2_enrichment"}


async def _run_linkedin_v2_job(
    job_id: str,
    rows: list[dict[str, Any]],
    personal_linkedin_col: Optional[str],
    company_linkedin_col: Optional[str],
    max_dms: int,
    include_company: bool,
    include_phone: bool = False,  # 2026-09: attach provider-returned phones
):
    """Background task to run unified LinkedIn (personal + company) enrichment job."""
    store = job_store.get_store()
    store.set_running(job_id)
    # Set initial heartbeat so cleanup_stale_jobs doesn't mark us as abandoned too soon
    store.heartbeat(job_id)
    seq = [0]

    output_path = OUTPUT_DIR / f"{job_id}.csv"

    # Phase 1: per-job collector; drained by ``_run_background_sync``.
    collector = RawContactCollector(job_id=job_id)

    # Start heartbeat task (updates last_heartbeat every 30s). Mirrors the
    # domain-enrich path. Without it the stale-job reaper marks LinkedIn jobs
    # abandoned after ~3 minutes even while healthy (the 2026-07-15 outage).
    async def heartbeat_loop():
        try:
            while True:
                await asyncio.sleep(30)
                try:
                    heartbeat_store = job_store.get_store()
                    heartbeat_store.heartbeat(job_id)
                except Exception as hb_err:
                    logger.warning("Heartbeat failed for %s: %s", job_id, hb_err)
        except asyncio.CancelledError:
            pass

    heartbeat_task = asyncio.create_task(heartbeat_loop())

    def on_progress(e: dict[str, Any]):
        progress_store = job_store.get_store()
        progress_store.append_event(job_id, seq[0], e)
        seq[0] += 1

        # Write checkpoint every 100 rows for incremental resume
        row_index = e.get("index", 0)
        if row_index % 100 == 0:
            progress_store.write_checkpoint(job_id, row_index)

        sig = _job_signals.get(job_id)
        if sig:
            sig.set()

    # Track which providers are actually used so the job's ``used_providers``
    # tally stays accurate (mirrors the domain-enrich path). Without this the
    # LinkedIn flow always reported only the default ``["contacts_db"]``.
    used_providers_set: set[str] = set()

    def record_provider_use(provider: str) -> None:
        if provider not in used_providers_set:
            used_providers_set.add(provider)
            try:
                usage_store = job_store.get_store()
                usage_store.update_used_providers(job_id, provider)
            except Exception as e:
                logger.warning("update_used_providers(%s, %s) failed: %s", job_id, provider, e)

    try:
        # Check job cancellation (mirrors _run_domain_enrich_job)
        def check_job_cancelled(jid: str) -> bool:
            check_store = job_store.get_store()
            return check_store.is_job_cancelled_or_abandoned(jid)

        output_rows = await list_builder.run_unified_linkedin_enrichment(
            rows=rows,
            personal_col=personal_linkedin_col,
            company_col=company_linkedin_col,
            max_dms=max_dms,
            include_company=include_company,
            on_progress=on_progress,
            collector=collector,
            record_provider_use=record_provider_use,
            cancelled_jobs=_cancelled_jobs,
            check_cancelled=check_job_cancelled,
            job_id=job_id,
            output_path=output_path,
            write_incremental=True,
            return_partial_on_cancel=True,
            **_forward_compat_kwargs(
                list_builder.run_unified_linkedin_enrichment,
                include_phone=include_phone,
            ),
        )

        # The incremental writer (write_incremental=True above) already flushed
        # every completed batch to output_path WITH input_* columns attached.
        # This block is now a FALLBACK: it runs only if the incremental writer
        # could not initialise (csv_writer came back None) and no file exists —
        # so the job never ends up 'done'/'partial' without a CSV. Dead path on
        # the normal incremental run (file already exists -> skipped). Mirrors
        # _run_domain_enrich_job.
        if output_rows and not output_path.exists():
            for out_row in output_rows:
                payload = identifier_utils.build_row_identifier_payload(
                    out_row,
                    linkedin_url_col=personal_linkedin_col,
                )
                identifier_utils.attach_input_columns(out_row, payload)
            out_df = pd.DataFrame(output_rows)
            input_cols = [c for c in out_df.columns if c not in list_builder.ENRICHED_COLUMNS]
            ordered = input_cols + [c for c in list_builder.ENRICHED_COLUMNS if c in out_df.columns]
            out_df[ordered].to_csv(str(output_path), index=False)
            logger.warning("Job %s: incremental writer was inactive; wrote %d rows end-of-run as fallback", job_id, len(output_rows))
        elif not output_rows and not output_path.exists():
            output_path.write_text("")

        # Cancel/abandon handling. With return_partial_on_cancel=True the
        # pipeline RETURNS whatever completed (it does not raise), and the
        # incremental writer has already flushed those batches to output_path.
        # Mark the job 'partial' (downloadable + resumable), register the partial
        # path so the UI's "Download Partial" button appears, and drain any
        # remaining contacts to the DB as a safety net (idempotent). For a normal
        # completed job this check is False and is skipped. Mirrors
        # _run_domain_enrich_job.
        _cancelled_mid_run = (job_id in _cancelled_jobs) or check_job_cancelled(job_id)
        if _cancelled_mid_run:
            _cancelled_jobs.discard(job_id)
            _has_partial = output_path.exists() and output_path.stat().st_size > 0
            if output_rows or _has_partial:
                store.set_status(job_id, "partial")
                try:
                    store.set_partial_output_path(job_id, str(output_path))
                except Exception as perr:
                    logger.warning("Job %s: set_partial_output_path failed: %s", job_id, perr)
                logger.info("LinkedIn v2 enrich job %s stopped mid-run: partial CSV at %s (%d output rows)", job_id, output_path, len(output_rows))
            else:
                store.set_failed(job_id, "Job was cancelled by user.")
                logger.info("LinkedIn v2 enrich job %s cancelled before any rows completed", job_id)
            try:
                await _run_background_sync(job_id, output_path, collector=collector)
            except Exception as drain_err:
                logger.error("Partial-job contacts drain failed for %s: %s", job_id, drain_err)
            return

        store._mark_done_and_cleanup(job_id, output_path)
        logger.info(
            "LinkedIn v2 enrichment job %s completed, %d output rows",
            job_id,
            len(output_rows),
        )

        # Sync results back to Contacts DB (async, non-blocking)
        asyncio.create_task(_run_background_sync(job_id, output_path, collector=collector))

    except Exception as e:
        error_msg = str(e)
        # Cancel/abandon exception path: the incremental writer has already
        # flushed completed batches to output_path. Mark 'partial' if a
        # non-empty file exists, drain contacts as a safety net. Mirrors
        # _run_domain_enrich_job.
        if "was cancelled" in error_msg or "was abandoned" in error_msg:
            if "abandoned" in error_msg:
                final_error = "Job was abandoned due to server restart. Please retry from the jobs page."
            elif "cancelled by user" in error_msg:
                final_error = "Job was cancelled by user."
            else:
                final_error = error_msg

            logger.info("LinkedIn v2 enrich job %s stopped: %s", job_id, final_error)
            _cancelled_jobs.discard(job_id)

            if output_path.exists() and output_path.stat().st_size > 0:
                store.set_status(job_id, "partial")
                try:
                    store.set_partial_output_path(job_id, str(output_path))
                except Exception as perr:
                    logger.warning("Job %s: set_partial_output_path failed: %s", job_id, perr)
                try:
                    await _run_background_sync(job_id, output_path, collector=collector)
                except Exception as drain_err:
                    logger.error("Partial-job contacts drain failed for %s: %s", job_id, drain_err)
                logger.info("Job %s has partial output at %s", job_id, output_path)
            else:
                store.set_failed(job_id, final_error)
        else:
            logger.exception("LinkedIn v2 enrichment job %s failed: %s", job_id, e)
            if output_path.exists() and output_path.stat().st_size > 0:
                store._mark_done_and_cleanup(job_id, output_path)
                # Even on partial success, attempt a sync of whatever rows landed.
                asyncio.create_task(_run_background_sync(job_id, output_path, collector=collector))
            else:
                store.set_failed(job_id, str(e))

    finally:
        # Cancel heartbeat task
        if 'heartbeat_task' in locals():
            heartbeat_task.cancel()
        _active_jobs.discard(job_id)
        sig = _job_signals.pop(job_id, None)
        if sig:
            sig.set()


# --- Search Filter Options Endpoint ---

@router.get("/search/options")
async def get_search_options(_current_user: dict = Depends(auth.get_current_user_with_api_key)):
    """
    Get available search filter options for Flow 2.

    Returns normalized values for:
    - Industries
    - Employee ranges
    - Company types
    - Countries
    - Job levels
    - Job functions
    - Sales regions
    """
    return {
        "industries": [
            "Accounting", "Airlines and Aviation", "Animation", "Apparel and Fashion",
            "Architecture and Planning", "Automotive", "Banking", "Biotechnology",
            "Broadcast Media", "Computer Software", "Construction", "Defense and Space",
            "E-Learning", "Education Management", "Electrical/Electronic Manufacturing",
            "Entertainment", "Financial Services", "Food and Beverages",
            "Government Administration", "Health, Wellness and Fitness",
            "Hospital and Health Care", "Hospitality", "Information Technology and Services",
            "Insurance", "Internet", "Legal Services", "Logistics and Supply Chain",
            "Marketing and Advertising", "Mechanical or Industrial Engineering",
            "Medical Devices", "Music", "Non-Profit Organization Management",
            "Oil and Energy", "Pharmaceuticals", "Professional Training and Coaching",
            "Real Estate", "Restaurants", "Retail", "Security and Investigations",
            "Sports", "Staffing and Recruiting", "Telecommunications",
            "Venture Capital and Private Equity",
            # AM feedback 2026-11-27 (Gaius: no travel category; Akshat:
            # Discolike-level granularity). Every value below live-probed
            # 200 against Blitz's strict industry enum (2026-11-27; invalid
            # candidates like "Travel Agencies"/"Airlines"/"Zoos and Aquaria"
            # were removed after 422 probes).
            "Leisure, Travel and Tourism", "Hospitality", "Hotels and Motels", "Restaurants",
            "Events Services", "Recreational Facilities and Services",
            "Museums and Institutions",
            "Consumer Services", "Farming", "Fishery",
            "Forestry and Logging", "Mining and Metals",
            "Chemicals", "Plastics", "Rubber and Plastics",
            "Paper and Forest Products", "Glass and Ceramics",
            "Textiles", "Apparel and Fashion", "Luxury Goods and Jewelry",
            "Furniture", "Home Furnishings", "Consumer Electronics",
            "Consumer Goods", "Retail", "Wholesale",
            "Import and Export", "Warehousing and Storage",
            "Package and Freight Delivery", "Transportation Trucks and Rail",
            "Maritime", "Aviation and Aerospace", "Renewable Energy",
            "Utilities", "Environmental Services", "Facilities Services",
            "Individual and Family Services", "Religious Institutions",
            "Arts and Crafts", "Photography", "Design Services",
            "Writing and Editing", "Publishing", "Printing",
        ],
        "employee_ranges": [
            "1-10", "11-50", "51-200", "201-500",
            "501-1000", "1001-5000", "5001-10000", "10001+"
        ],
        "company_types": [
            "Educational", "Government Agency", "Nonprofit", "Partnership",
            "Privately Held", "Public Company", "Self-Employed"
        ],
        "countries": [
            {"code": "US", "name": "United States"},
            {"code": "GB", "name": "United Kingdom"},
            {"code": "CA", "name": "Canada"},
            {"code": "DE", "name": "Germany"},
            {"code": "FR", "name": "France"},
            {"code": "AU", "name": "Australia"},
            {"code": "NL", "name": "Netherlands"},
            {"code": "IN", "name": "India"},
            {"code": "JP", "name": "Japan"},
            {"code": "BR", "name": "Brazil"},
            {"code": "SG", "name": "Singapore"},
            {"code": "SE", "name": "Sweden"},
        ],
        "job_levels": [
            "C-Team", "VP", "Director", "Manager", "Staff", "Other"
        ],
        "job_functions": [
            "Advertising & Marketing", "Art, Culture and Creative Professionals",
            "Construction", "Customer/Client Service", "Education", "Engineering",
            "Finance & Accounting", "General Business & Management",
            "Healthcare & Human Services", "Human Resources", "Information Technology",
            "Legal", "Manufacturing & Production", "Operations",
            "Public Administration & Safety", "Purchasing", "Research & Development",
            "Sales & Business Development", "Science", "Supply Chain & Logistics",
            "Writing/Editing"
        ],
        "sales_regions": [
            {"code": "NORAM", "name": "North America"},
            {"code": "LATAM", "name": "Latin America"},
            {"code": "EMEA", "name": "Europe, Middle East, Africa"},
            {"code": "APAC", "name": "Asia-Pacific"},
        ],
    }


# --- Source Statistics Endpoint ---

@router.get("/blitz/fair-use")
async def get_blitz_fair_use(
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    Latest Blitz fair-usage snapshot — the 15M records/month FUP gauge.

    Captured passively by the call tracker from every 2xx Blitz response
    (top-level ``fair_usage`` object). Returns the current snapshot plus the
    per-UTC-day history so burn rate is visible before the cap bites.
    """
    try:
        conn = db.get_db()
        snapshot = conn.execute(
            """
            SELECT endpoint, records_used, records_remaining, next_reset_at,
                   rate_limit, request_id, updated_at
            FROM blitz_fair_use WHERE id = 1
            """
        ).fetchone()
        history = conn.execute(
            """
            SELECT day, records_remaining, next_reset_at, updated_at
            FROM blitz_fair_use_daily ORDER BY day DESC LIMIT 31
            """
        ).fetchall()
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read Blitz fair-use meter: {exc}")

    if snapshot is None:
        return {"enabled": False, "snapshot": None, "history": []}

    return {
        "enabled": True,
        "snapshot": {
            "endpoint": snapshot["endpoint"],
            "records_used": snapshot["records_used"],
            "records_remaining": snapshot["records_remaining"],
            "next_reset_at": snapshot["next_reset_at"],
            "updated_at": snapshot["updated_at"],
        },
        "history": [
            {
                "day": row["day"],
                "records_remaining": row["records_remaining"],
            }
            for row in history
        ],
    }


@router.get("/leadocean/usage")
async def get_leadocean_usage(
    live: bool = Query(False, description="Also call LeadOcean /v1/usage (free endpoint) for a fresh snapshot"),
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    LeadOcean quota gauge — cooldown state, miss-store stats, usage ledger.

    LeadOcean (Agency UGC): 1M enrichments/day (the daily wall THROTTLES
    ~400x instead of erroring past it — the cooldown makes that an instant
    skip until 00:00 UTC), 25M search records/month, 200 RPS account-wide.
    The vendor's own dashboard under-counts (LEADOCEAN_PROVIDER_TEST_REPORT
    §7.8) — this endpoint is the source of truth. ``?live=true`` refreshes
    from the free /v1/usage endpoint (no quota consumed).
    """
    from . import leadocean_client
    from . import leadocean_guards

    payload: dict = {
        "enabled": leadocean_client._is_enabled(),
        "api_key_configured": bool(leadocean_client.API_KEY),
        **leadocean_guards.usage_status(),
    }

    if live:
        if not leadocean_client.API_KEY:
            raise HTTPException(status_code=400, detail="LEADOCEAN_API_KEY not configured")
        try:
            async with httpx.AsyncClient() as client:
                snapshot = await leadocean_client.get_usage(client)
            if isinstance(snapshot, dict):
                payload["live_usage"] = snapshot
            else:
                payload["live_usage"] = {
                    "error": getattr(snapshot, "message", None) or "no data returned",
                    "error_type": getattr(snapshot, "error_type", None),
                }
        except Exception as exc:
            payload["live_usage"] = {"error": str(exc)}

    return payload


@router.delete("/leadocean/cooldown")
async def clear_leadocean_cooldown(
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """Operator escape hatch — clear an armed LeadOcean daily-wall cooldown."""
    from . import leadocean_guards

    leadocean_guards.clear_cooldown()
    return {"cleared": True}


@router.get("/leadocean/count")
async def leadocean_company_count(
    industry: Optional[list[str]] = Query(
        None,
        description="Exact LeadOcean industry value(s); repeatable, OR-combined "
        "(?industry=Dentists&industry=Construction). Enum via GET /leadocean/industries",
    ),
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    FREE company count by industry (LeadOcean GET /v1/companies/count — no
    quota lane consumed, live-verified 2026-11-07). Zero-cost TAM sizing:
    returns the exact company total plus industry and employee_range facets.

    Industries are validated against the stored 532-value enum before the
    vendor is hit — invalid values 422 with near-miss suggestions.
    """
    from . import leadocean_client
    from . import leadocean_industries

    wanted = [i.strip() for i in (industry or []) if i and i.strip()]
    if not wanted:
        raise HTTPException(
            status_code=400,
            detail="Pass one or more industry values: ?industry=Dentists&industry=Construction "
            "(valid values: GET /api/enrichment/leadocean/industries)",
        )
    invalid = [i for i in wanted if not leadocean_industries.is_valid_industry(i)]
    if invalid:
        pool = sorted(leadocean_industries.LEADOCEAN_INDUSTRIES)
        suggestions = sorted(
            pool,
            key=lambda v: sum(1 for c in invalid[0].lower() if c in v.lower()),
            reverse=True,
        )[:10]
        raise HTTPException(
            status_code=422,
            detail={
                "message": "Not valid LeadOcean industry values (case-sensitive, exact)",
                "invalid": invalid[:5],
                "suggestions": suggestions,
                "hint": "GET /api/enrichment/leadocean/industries lists all "
                f"{leadocean_industries.LEADOCEAN_INDUSTRY_COUNT} values",
            },
        )

    async with httpx.AsyncClient() as client:
        result = await leadocean_client.count_companies(client, wanted)
    if isinstance(result, dict):
        return {
            "success": True,
            "data": result,
            "meta": {
                "industries_queried": wanted,
                "or_semantics": True,
                "free": True,
            },
        }
    raise HTTPException(
        status_code=502,
        detail=getattr(result, "message", None) or "LeadOcean count returned no data",
    )


@router.get("/leadocean/industries")
async def leadocean_industry_values(
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """The 532 exact industry values LeadOcean's count endpoint accepts."""
    from . import leadocean_industries

    return {
        "count": leadocean_industries.LEADOCEAN_INDUSTRY_COUNT,
        "values": sorted(leadocean_industries.LEADOCEAN_INDUSTRIES),
        "usage": "GET /api/enrichment/leadocean/count?industry=<value> (repeatable, OR-combined, free)",
    }


@router.get("/moltsets/usage")
async def get_moltsets_usage(
    live: bool = Query(False, description="Also call MoltSets get_usage (account endpoint) for a fresh snapshot"),
    period: str = Query("today", pattern="^(today|week|month|billing_cycle)$"),
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    MoltSets quota gauge — cooldown state, miss-store stats, usage ledger.

    MoltSets runs on tight fair-use windows ($97/mo plan: 15k records/5h,
    75k records/week, 7.5k searches/5h). When a window is exhausted the
    provider arms a cross-worker cooldown and the cascade skips it with
    zero added latency — this endpoint shows whether that is happening and
    how much quota has been burned (``metadata.fair_use`` blocks captured
    passively from 2xx responses).

    ``?live=true`` additionally calls the account ``get_usage`` endpoint
    for a fresh authoritative snapshot (no enrichment quota consumed).
    """
    from . import moltsets_client
    from . import moltsets_guards

    payload: dict = {
        "enabled": moltsets_client._is_enabled(),
        "api_key_configured": bool(moltsets_client.API_KEY),
        **moltsets_guards.usage_status(),
    }

    if live:
        if not moltsets_client.API_KEY:
            raise HTTPException(status_code=400, detail="MOLTSETS_API_KEY not configured")
        try:
            async with httpx.AsyncClient() as client:
                snapshot = await moltsets_client.get_usage(client, period=period)
            if isinstance(snapshot, dict):
                payload["live_usage"] = snapshot
            else:
                payload["live_usage"] = {
                    "error": getattr(snapshot, "message", None) or "no data returned",
                    "error_type": getattr(snapshot, "error_type", None),
                }
        except Exception as exc:
            payload["live_usage"] = {"error": str(exc)}

    return payload


@router.delete("/moltsets/cooldown")
async def clear_moltsets_cooldown(
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    Operator escape hatch — manually clear an armed MoltSets fair-use
    cooldown (e.g. after a plan upgrade raised the caps). The cooldown
    re-arms automatically on the next fair-use error if quotas are still
    exhausted.
    """
    from . import moltsets_guards

    moltsets_guards.clear_cooldown()
    return {"cleared": True}


@router.get("/stats/email-quality")
async def get_email_quality_stats(
    days: int = Query(30, ge=1, le=90, description="Lookback window in days"),
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    Email-quality scoreboard: per-provider distribution of email statuses.

    Providers that report per-email verification (GetLeads VALID /
    CATCH_ALL / INVALID; SmartProspect verification_status) break out real
    buckets; everything else lands in UNKNOWN — which for providers without
    a native status (Blitz, WizLeads, BetterEnrich) is itself the finding:
    their quality needs an external sample test, not response parsing.
    """
    try:
        conn = db.get_db()
        rows = conn.execute(
            """
            SELECT provider, email_status, SUM(emails) AS emails, SUM(responses) AS responses
            FROM provider_email_quality_daily
            WHERE day >= date('now', ?)
            GROUP BY provider, email_status
            """,
            (f"-{days} days",),
        ).fetchall()
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read email-quality stats: {exc}")

    providers: dict[str, dict] = {}
    for row in rows:
        entry = providers.setdefault(
            row["provider"],
            {"emails": 0, "responses": 0, "status_breakdown": {}},
        )
        entry["emails"] += row["emails"] or 0
        entry["responses"] += row["responses"] or 0
        entry["status_breakdown"][row["email_status"]] = {
            "emails": row["emails"] or 0,
            "responses": row["responses"] or 0,
        }

    for entry in providers.values():
        total = entry["emails"] or 0
        for bucket in entry["status_breakdown"].values():
            bucket["pct"] = round(100.0 * bucket["emails"] / total, 1) if total else 0.0

    return {
        "days": days,
        "providers": providers,
        "notes": {
            "VALID": "verified safe-to-send by the provider",
            "CATCH_ALL": "domain accepts all mail — deliverability risk",
            "INVALID": "provider reports the address as dead",
            "UNKNOWN": "provider does not report per-email status (or status "
                       "absent) — needs an external sample test to grade",
        },
    }


@router.get("/stats/sources")
async def get_source_stats(
    start_date: Optional[str] = Query(None, description="Start date (ISO format)"),
    end_date: Optional[str] = Query(None, description="End date (ISO format)"),
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    Get aggregated enrichment source statistics.

    Returns counts of emails found per source provider.
    """
    from . import stats_store

    # Admin can see all, regular users see only their own
    user_id = None
    if not current_user.get("is_admin"):
        user_id = current_user.get("user_id")

    totals = stats_store.EnrichmentStatsStore.get_total_stats(
        user_id=user_id,
        start_date=start_date,
        end_date=end_date,
    )

    grand_total = sum(totals.values()) if totals else 0

    return {
        "totals": totals,
        "grand_total": grand_total,
        "breakdown": {
            source: {
                "count": count,
                "percentage": round(count / grand_total * 100, 1) if grand_total > 0 else 0,
            }
            for source, count in totals.items()
        },
        "date_range": {"start": start_date, "end": end_date},
    }
