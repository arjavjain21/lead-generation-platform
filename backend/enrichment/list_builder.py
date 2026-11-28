"""
List Building Pipeline - Unified Enrichment Tool

Supports 3 flows:
1. Domain Upload → Generic Emails + Decision Makers
2. Search Criteria → Companies → Enrich
3. LinkedIn URLs → Full Enrichment

Always prioritizes internal Contacts DB over Blitz API for cost savings.
"""

from __future__ import annotations

import asyncio
import csv
import json
import logging
import os
import urllib.parse
import uuid
from pathlib import Path
from typing import Any, Callable, Optional

import httpx

from . import blitz_client
from . import blitz_batch
from . import blitz_miss_store
from . import contacts_client
from . import better_enrich_client
from . import wizleads_client
from . import smartprospect_client
from . import getleads_client
from . import quickenrich_client
from . import leadocean_client
from . import moltsets_client
from . import providers
from . import mailtester_client
from . import job_store
from . import identifier_utils
from . import company_fallback
from . import fallback_config as fb_cfg
from . import seg
from . import title_filter
from . import company_resolver
from .env_flags import env_flag
from .pipeline import _getleads_dm_snapshot, _is_provider_error, _leadocean_domain_discovery, _quickenrich_domain_discovery
from shared.circuit_breaker import CircuitBreakerError
from .response_normalizer import previous_companies_titles as _previous_companies_titles

logger = logging.getLogger(__name__)


def _is_company_linkedin_url(url: str) -> bool:
    """Check if LinkedIn URL is a company page (not personal profile)."""
    if not url or "linkedin.com" not in url:
        return False
    return "/company/" in url or "/school/" in url or "/organization/" in url


# ---------------------------------------------------------------------------
# Title-based filtering.
# Canonical implementation lives in ``title_filter.py`` (shared with
# pipeline.py). It applies the user's `titles` input to EVERY discovery path —
# Contacts DB results, the paid Blitz waterfall fallback (whose server-side
# fuzzy matching was returning 77% off-ICP contacts on a 2026-08-25 job), and
# the no-LinkedIn generic fallback. Comma-separated titles = OR; words within
# one title = AND. Common abbreviations expanded via synonyms so "CEO" matches
# "Chief Executive Officer", "VP" matches "Vice President", etc.
# ---------------------------------------------------------------------------

TITLE_SEARCH_POOL = title_filter.TITLE_SEARCH_POOL

# Aliases kept so existing call sites (and tests) continue to work.
_person_matches_titles = title_filter.person_matches_titles
_parse_cascade_titles = title_filter.parse_cascade_titles


_RESOLVER_STORE_CONN = None


def _resolver_conn():
    """jobs.db connection for the name_resolution cache table (lazy; the
    thread-local store is shared with every other jobs.db user)."""
    global _RESOLVER_STORE_CONN
    if _RESOLVER_STORE_CONN is None:
        try:
            _RESOLVER_STORE_CONN = job_store.get_store().conn
        except Exception:
            return None
    return _RESOLVER_STORE_CONN


def _record_gate_drops(gate_stats: Optional[dict], dropped: int) -> None:
    """Accumulate strict-title gate drops into the per-domain stats bag the
    runner reads (flows into the job's ``title_gate_dropped`` counter via the
    progress event → append_event). No-op when the caller passed no bag."""
    if gate_stats is not None and dropped:
        gate_stats["dropped"] = gate_stats.get("dropped", 0) + dropped


def _is_personal_linkedin_url(url: str) -> bool:
    """Check if LinkedIn URL is a personal profile."""
    if not url or "linkedin.com" not in url:
        return False
    return "/in/" in url


def _detect_linkedin_url_type(url: str) -> str:
    """Detect if URL is 'personal', 'company', or 'unknown'."""
    if _is_company_linkedin_url(url):
        return "company"
    elif _is_personal_linkedin_url(url):
        return "personal"
    return "unknown"


# Valid provider values for force_provider parameter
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
        selected_providers: List of user-selected providers to use (or None for all enabled)

    Returns:
        True if the provider should be skipped, False otherwise

    Checks (in priority order — matches pipeline.py and routes.py):
      1. Global ENABLED_PROVIDERS kill switch (beats everything below)
      2. force_provider (if set) — only that provider passes
      3. selected_providers (if set) — only those providers pass; contacts_db
         is always allowed
    """
    # Global enablement check — beats force_provider and selected_providers.
    # A globally disabled provider (e.g. better_enrich since 2026-09-29) can
    # never be re-enabled per-request. Before this ordering, force_provider /
    # selected_providers bypassed the kill switch and kept hammering the dead
    # better_enrich key with 403s (~950/hr) even after the disable.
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
    # that provider passes.
    if force_provider:
        return provider != force_provider

    # selected_providers is an allowlist. contacts_db is ALWAYS included
    # (mandatory first step) — it cannot be skipped by omission. For every
    # other provider this lets a request narrow an enabled cascade.
    if selected_providers is not None:
        if provider == "contacts_db":
            return False
        return provider not in selected_providers

    return False

# Concurrency settings - increased for better throughput
DOMAIN_CONCURRENCY = 25  # Increased from 5 for faster domain processing
LINKEDIN_CONCURRENCY = 15  # Increased from 10
SEARCH_CONCURRENCY = 5  # Increased from 3

# Rate limits
CONTACTS_DB_RATE_LIMIT = 50  # requests per second
BLITZ_API_RATE_LIMIT = 25  # requests per second


# =============================================================================
# Data Types
# =============================================================================

OutputRow = dict[str, Any]

# Status values
STATUS_ENRICHED = "enriched"
STATUS_NO_LINKEDIN = "no_linkedin"
STATUS_NO_CONTACTS = "no_contacts"
STATUS_NOT_FOUND = "not_found"
STATUS_ERROR = "error"
STATUS_SKIPPED = "skipped"

# Terminal-row reason when the free contacts_db tier was skipped because its
# circuit breaker was OPEN (service unavailable). 2026-10-21 RCA: breaker-open
# skips were invisible — a 0-email job read as "these domains have nobody".
NO_EMAIL_REASON_CONTACTS_DB_UNAVAILABLE = "contacts_db_unavailable"


def _stamp_unavailability(
    row: dict[str, Any],
    company_errors: Optional[list[dict[str, Any]]] = None,
) -> None:
    """Serialize company-level provider errors onto a terminal row.

    Sets ``provider_errors`` (JSON list, same shape as pipeline's
    ``_stamp_company_errors``) and stamps ``no_email_reason`` when the
    contacts_db lookups were skipped by its open circuit breaker. Fill-if-empty
    semantics for ``no_email_reason`` so company_fallback stamping downstream
    is never clobbered.
    """
    if not company_errors:
        return
    try:
        row["provider_errors"] = json.dumps(company_errors, ensure_ascii=False)
    except (TypeError, ValueError) as json_err:
        logger.warning("Failed to serialize provider_errors: %s", json_err)
        return
    if not row.get("no_email_reason") and any(
        e.get("error_type") == "breaker_open" and e.get("provider") == "contacts_db"
        for e in company_errors
    ):
        row["no_email_reason"] = NO_EMAIL_REASON_CONTACTS_DB_UNAVAILABLE

# Email source values (prioritized)
SOURCE_CONTACTS_DB_LINKEDIN = "contacts_db_linkedin"
SOURCE_CONTACTS_DB_NAME = "contacts_db_name"
SOURCE_CONTACTS_DB_DOMAIN = "contacts_db_domain"
SOURCE_BLITZ_LINKEDIN = "blitz_linkedin"
SOURCE_BLITZ_NAME = "blitz_name"
SOURCE_BLITZ_DOMAIN = "blitz_domain"
SOURCE_WIZLEADS = "wizleads_email"
SOURCE_EMAIL_FINDER = "email_finder_email"
SOURCE_SMARTPROSPECT = "smartprospect_email"
SOURCE_GETLEADS = "getleads_email"
SOURCE_QUICKENRICH = "quickenrich_email"
SOURCE_MOLTSETS = "moltsets_email"
SOURCE_LEADOCEAN = "leadocean_email"
SOURCE_BETTER_ENRICH = "better_enrich"
SOURCE_BLITZ_COMPANY = "blitz_company"
SOURCE_NOT_FOUND = "not_found"


# =============================================================================
# Helper Functions
# =============================================================================

# All enrichment columns (for output ordering)
ENRICHED_COLUMNS = [
    "company_linkedin_url",
    "company_name",
    "company_industry",
    "company_employee_count",
    "company_revenue",
    "dm_first_name",
    "dm_last_name",
    "dm_full_name",
    "dm_title",
    "dm_job_level",
    "dm_job_function",
    "dm_linkedin_url",
    "dm_linkedin_connections",
    "dm_email",
    "dm_email_source",
    "dm_email_verified",
    "dm_email_last_verified_at",
    "mailtester_code",
    "mailtester_message",
    "dm_phone",
    "dm_headline",
    "dm_location_city",
    "dm_location_country",
    "dm_icp_tier",
    "row_status",
    # Input identifiers for visibility and debugging
    "input_domain",
    "input_full_name",
    "input_linkedin_url",
    "input_phone",
    "input_company_name",
    "input_existing_email",
    "input_facebook_url",
    "normalized_linkedin_url",
    "linkedin_username",
    "input_fields_used",
    # Routing diagnostics (audit trail)
    "source_path",
    "provider_attempts",
    "provider_attempts_json",
    "providers_called",
    "providers_skipped",
    "no_email_reason",
    "final_email_status",
    "final_email_verification_source",
    # Provider errors (user-facing error information)
    "provider_errors",
    # Company / page-level fallback outputs (BetterEnrich).
    "company_email",
    "company_email_source",
    "company_email_verified",
    "company_email_type",
    "company_email_source_path",
    "final_email",
    "final_email_level",
    "final_email_source_path",
    # seg: appended at END — resume carry-over rows from pre-feature partials get blanks via restval=''
    "seg_classification",
    "seg_provider",
    # mx: Blitz summer-followup release (2026-10-15) — SEG-vocabulary
    # provider label from the raw MX records Blitz now returns with emails.
    # Sits after seg (matching pipeline's tail) and BEFORE the
    # past-experiences pair so pipeline remains an exact prefix.
    "dm_mx_provider",
    # PR-1.2 (2026-11-11): catch-all (`mb`) candidates rejected by the accept
    # policy, retained for the operator. Additive column placed right after
    # dm_mx_provider in BOTH column lists so pipeline's ENRICHED_COLUMNS
    # stays an exact prefix; restval='' keeps pre-feature partial CSVs
    # lining up. dm_email semantics unchanged.
    "dm_email_catch_all",
    # past-experiences (2026-09-16): "|"-joined NON-current companies/titles
    # from Blitz experiences[]. Appended at the VERY END (after seg) for the
    # same resume-compat reason — carry-over rows get blanks via restval=''.
    "dm_previous_companies",
    "dm_previous_titles",
    # PR-2.2 (2026-11-11): name-only row resolution provenance. Trailing
    # additive columns (resume-compat restval=''); blank unless a name was
    # resolved/reviewed.
    "name_resolution_status",
    "name_resolution_source",
    "name_candidates",
]


def _empty_enriched() -> dict[str, Any]:
    """Return empty enriched columns."""
    return {
        "company_linkedin_url": "",
        "company_name": "",
        "company_industry": "",
        "company_employee_count": "",
        "company_revenue": "",
        "dm_first_name": "",
        "dm_last_name": "",
        "dm_full_name": "",
        "dm_title": "",
        "dm_job_level": "",
        "dm_job_function": "",
        "dm_linkedin_url": "",
        "dm_linkedin_connections": "",
        "dm_email": "",
        "dm_email_source": "",
        "dm_email_verified": "unknown",
        "dm_email_last_verified_at": "",
        "mailtester_code": "",
        "mailtester_message": "",
        "dm_phone": "",
        "dm_headline": "",
        "dm_location_city": "",
        "dm_location_country": "",
        "dm_icp_tier": "",
        "row_status": "",
        "input_domain": "",
        "input_full_name": "",
        "input_linkedin_url": "",
        "input_phone": "",
        "input_company_name": "",
        "input_existing_email": "",
        "input_facebook_url": "",
        "normalized_linkedin_url": "",
        "linkedin_username": "",
        "input_fields_used": "",
        "source_path": "",
        "provider_attempts": "",
        "provider_attempts_json": "",
        "providers_called": "",
        "providers_skipped": "",
        "no_email_reason": "",
        "final_email_status": "",
        "final_email_verification_source": "",
        "provider_errors": "",
        "company_email": "",
        "company_email_source": "",
        "company_email_verified": "",
        "company_email_type": "",
        "company_email_source_path": "",
        "final_email": "",
        "final_email_level": "",
        "final_email_source_path": "",
        "seg_classification": "",
        "seg_provider": "",
        "dm_mx_provider": "",
        "dm_email_catch_all": "",
        "name_resolution_status": "",
        "name_resolution_source": "",
        "name_candidates": "",
        "dm_previous_companies": "",
        "dm_previous_titles": "",
    }


# --- Person-location OUTPUT filter (2026-11-25, A1) -------------------------
# The person-location country rides INSIDE the persisted cascade (injected by
# routes for the Blitz lane since PR-2.5). It doubles as a cross-leg OUTPUT
# filter: rows whose dm_location_country is KNOWN and does not match are
# dropped from the export. Unknown-location rows, skipped rows and error rows
# (empty country) are always kept — nothing silently vanishes. Contacts DB
# write-back is unaffected (the collector captured contacts at
# provider-response time; this shapes exported rows only).

_LOCATION_ALIASES: dict[str, str] = {
    "us": "united states", "usa": "united states",
    "uk": "united kingdom", "gb": "united kingdom",
    "uae": "united arab emirates",
}


def _cascade_location_country(cascade_config) -> str:
    """First non-empty location riding any cascade tier ('' when absent).

    'WORLD' is Blitz's any-location SENTINEL (stamped by every
    _titles_to_cascade tier), not a real filter — reading it as a country
    made the 2026-11-25 cross-leg location filter drop every contact with
    a known country (P0 found live 2026-11-28: travel E2E job f24c0bb1,
    6/6 domains -> location_filtered_out, 0 emails). Ignore it here."""
    if not cascade_config:
        return ""
    try:
        tiers = json.loads(cascade_config) if isinstance(cascade_config, str) else cascade_config
        for tier in tiers or []:
            for loc in (tier.get("location") or []):
                val = str(loc).strip()
                if val and val.upper() != "WORLD":
                    return val
    except Exception:
        pass
    return ""


def _location_matches(row_country: str, wanted: str) -> bool:
    """Case-insensitive equality, with a small code<->name alias map so a
    'US' filter matches rows stored as 'United States' (and vice versa).
    Never substring-based ('US' must not match 'Russia')."""
    a = (row_country or "").strip().lower()
    b = (wanted or "").strip().lower()
    if not a or not b:
        return False
    if a == b:
        return True
    return _LOCATION_ALIASES.get(a, a) == _LOCATION_ALIASES.get(b, b)


def _filter_rows_by_person_location(rows: list, wanted: str) -> tuple[list, int]:
    """(kept_rows, dropped_count) — drops ONLY rows with a known non-matching
    dm_location_country. Rows with no country data pass through untouched."""
    kept: list = []
    dropped = 0
    for r in rows:
        rc = str(r.get("dm_location_country") or "").strip()
        if rc and not _location_matches(rc, wanted):
            dropped += 1
            continue
        kept.append(r)
    return kept, dropped


def _current_title(experiences: list[dict], direct_title: str = "") -> str:
    """
    Extract current job title from experiences or direct title field.

    Args:
        experiences: List of experience dicts from Blitz API
        direct_title: Direct title field from Contacts DB or other sources

    Returns:
        Current job title, prioritizing experiences array over direct_title
    """
    # First try experiences array (Blitz data - has historical context)
    for exp in experiences or []:
        if exp.get("job_is_current"):
            return exp.get("job_title", "")
    if experiences:
        return experiences[0].get("job_title", "")
    # Fallback to direct title field (Contacts DB data)
    return direct_title or ""


def _normalize_source(source: str) -> str:
    """Map raw source value to provider group."""
    if source.startswith("contacts_db"):
        return "contacts_db"
    elif source.startswith("blitz"):
        return "blitz"
    elif source.startswith("smartprospect"):
        return "smartprospect"
    elif source.startswith("quickenrich"):
        return "quickenrich"
    elif source.startswith("better_enrich"):
        return "better_enrich"
    elif source.startswith("wizleads"):
        return "wizleads"
    elif source.startswith("prospeo"):
        return "prospeo"
    return source


def _blitz_find_people_prepass_enabled() -> bool:
    """ENABLE_BLITZ_FIND_PEOPLE_BATCH (default true) gates the Flow-1
    find-people batch prepass.

    Kill-switch only — the prepass is a pure cost optimization (1
    domain-to-linkedin + ceil(N/50) /v2/search/people calls replacing N
    per-domain waterfalls), so it ships on by default."""
    return env_flag("ENABLE_BLITZ_FIND_PEOPLE_BATCH")


def _blitz_miss_wiring_armed() -> bool:
    """Resolve the ENABLE_BLITZ_MISS_SKIP gate (default true).

    Mirrors pipeline._blitz_miss_wiring_armed. The miss store writes to
    jobs.db via shared.db — whose DB_PATH points at the LIVE database even
    under pytest (see backend/conftest.py). The env kill-switch therefore
    only disables the wiring wholesale (TTL flip, outage debugging); test
    isolation comes from ``_enrich_single_domain``'s ``blitz_miss_skip``
    parameter defaulting to False so direct-call tests never touch the
    store, while ``run_domain_enrichment`` (the only production caller)
    arms it from this flag.

    Vocabulary: env_flags.env_flag (true/false/1/0/yes/no/on/off,
    case-insensitive) — one parser for every enrichment gate.
    """
    return env_flag("ENABLE_BLITZ_MISS_SKIP")


def _noop_recent_miss(domain: str) -> None:
    """Disarmed is_recent_miss callback for the prepass (fail-open)."""
    return None


def _noop_record_miss(domain: str, kind: str) -> None:
    """Disarmed record_miss callback for the prepass (never writes)."""
    return None


def _stored_miss_info(domain: str) -> Optional[dict[str, str]]:
    """Normalized miss-marker read for ``_enrich_single_domain``.

    Returns the store's ``{"kind", "company_url"}`` dict when `domain` has
    an unexpired marker, else None. Normalizes any legacy/str return into
    the dict shape so call sites can rely on ``.get()``. Best-effort
    fail-open: a store error reads as "no marker" (Blitz is simply asked
    again — the safe direction).
    """
    try:
        info = blitz_miss_store.is_recent_miss(domain)
    except Exception:
        logger.debug("blitz miss-marker read failed for %s", domain, exc_info=True)
        return None
    if info is None:
        return None
    if isinstance(info, dict):
        return {
            "kind": str(info.get("kind") or ""),
            "company_url": str(info.get("company_url") or ""),
        }
    # Legacy string shape ("company"/"contacts") — no URL known.
    return {"kind": str(info), "company_url": ""}


def _phone_bundle_enabled() -> bool:
    """ENABLE_PHONE_BUNDLE (default true) gates the Flow-1 phone bundle.

    Kill-switch only — the bundle is opt-in per request via include_phone;
    this flag exists to disable the paid /v2/enrichment/phone lane globally
    (e.g. a plan change) without a deploy."""
    return env_flag("ENABLE_PHONE_BUNDLE")


def _is_us_or_unknown_country(country: Any) -> bool:
    """True when a dm_location_country value is US or unknown.

    The Blitz /v2/enrichment/phone lane is US-only — a known non-US row is
    skipped so the bundle never burns a phone record on a guaranteed miss.
    Unknown (blank / non-string) is treated as US-eligible: Blitz's
    location_country_code is frequently absent even for US profiles."""
    if not isinstance(country, str) or not country.strip():
        return True
    normalized = country.strip().lower().rstrip(".")
    return normalized in ("us", "usa", "u.s", "united states", "united states of america")


def _prepass_persons_to_waterfall_shape(
    flat_persons: Any,
) -> list[dict[str, Any]]:
    """Map find_people_batch waterfall-flat rows to the ``{"person": ...}``
    waterfall shape consumed by Step 2/3 of ``_enrich_single_domain``
    (local title gate, email resolve, row build).

    experiences[] rides along verbatim so dm_previous_companies /
    dm_previous_titles derive exactly like waterfall-sourced persons.
    Non-dict entries are dropped (defensive — blitz_batch guarantees dicts,
    but a mocked/stubbed prepass in tests may not)."""
    out: list[dict[str, Any]] = []
    if not isinstance(flat_persons, list):
        return out
    for fp in flat_persons:
        if not isinstance(fp, dict):
            continue
        out.append({
            "person": {
                "title": fp.get("title", ""),
                "first_name": fp.get("first_name", ""),
                "last_name": fp.get("last_name", ""),
                "full_name": fp.get("full_name", ""),
                "headline": fp.get("headline", ""),
                "linkedin_url": fp.get("linkedin_url", ""),
                "location": {
                    "city": fp.get("location_city", ""),
                    "country_code": fp.get("location_country", ""),
                },
                "experiences": fp.get("experiences") or [],
            },
            "icp": fp.get("icp_tier") or 0,
        })
    return out


async def _attach_phone_bundle(
    blitz_http: httpx.AsyncClient,
    rows: list[OutputRow],
    *,
    phone_for_all: bool = False,
) -> list[OutputRow]:
    """Attach phone numbers to finished Flow-1 rows in place.

    Ladder (2026-10-28, QE fallback tier added — mirrors
    pipeline._attach_dm_phones):
      1. rows whose ``dm_phone`` is already set (stored core.phone fill or a
         provider overlay) are skipped for FREE — fill-only, never overwrite.
      2. QuickEnrich ``/api/employees/phone-search`` — 1 credit ONLY on a
         hit (miss free), NOT US-gated. Kill switch
         ``ENABLE_QUICKENRICH_PHONE_SEARCH`` (default on).
      3. Blitz Direct Phone — 1 FUP record per call regardless of found,
         US-only (the /v2/enrichment/phone lane has no international
         coverage) — last resort.

    Targets email-bearing rows with a ``dm_linkedin_url`` (the identity key
    every tier uses). Default: only the FIRST target per domain gets a
    resolution; ``phone_for_all`` targets every one. One attempt unit = one
    row's QE-then-Blitz resolution. Per-row failures are swallowed with a
    debug log — phone is strictly additive and must never fail the
    enrichment row. In single-phone mode exactly ONE attempt is made, even
    when it raises (an exception must not cascade into more paid calls).
    """
    # Lazy import: phone_enrichment is a sibling top-level package; keeping
    # it out of module scope avoids any import-order coupling for callers
    # that never use the bundle.
    from phone_enrichment import client as phone_client

    qe_phone_on = quickenrich_client.phone_search_enabled()
    attempted = False
    for row in rows:
        if attempted and not phone_for_all:
            break
        if not row.get("dm_email") or not row.get("dm_linkedin_url"):
            continue
        if row.get("dm_phone"):
            continue  # cascade already produced a phone — never overwrite
        blitz_eligible = _is_us_or_unknown_country(row.get("dm_location_country", ""))
        if not qe_phone_on and not blitz_eligible:
            continue
        attempted = True

        # Tier 2: QuickEnrich — free on miss, not US-gated.
        if qe_phone_on:
            try:
                qe_result = await quickenrich_client.find_person_phone(
                    blitz_http, linkedin_url=row["dm_linkedin_url"]
                )
                if (
                    isinstance(qe_result, dict)
                    and qe_result.get("found")
                    and qe_result.get("phone")
                ):
                    row["dm_phone"] = str(qe_result["phone"]).strip()
                    continue
            except Exception as exc:  # noqa: BLE001 — additive, never fatal
                logger.debug(
                    "phone bundle QE lookup failed (%s): %s",
                    type(exc).__name__, exc,
                )

        # Tier 3: Blitz Direct Phone — bills per call, US-only.
        if not blitz_eligible:
            continue
        try:
            result = await phone_client.find_phone(
                blitz_http, row["dm_linkedin_url"]
            )
            if (
                isinstance(result, dict)
                and result.get("found")
                and result.get("phone")
            ):
                row["dm_phone"] = str(result["phone"]).strip()
        except Exception as exc:  # noqa: BLE001 — additive feature, never fatal
            logger.debug(
                "phone bundle lookup failed (%s): %s",
                type(exc).__name__, exc,
            )
    return rows


# =============================================================================
# Flow 1: Domain → Generic Emails + Decision Makers
# =============================================================================

async def _resolve_person_email(
    blitz_http: httpx.AsyncClient,
    contacts_http: httpx.AsyncClient,
    person_data: dict[str, Any],
    domain: str,
    input_full_name: str = "",
    force_provider: Optional[str] = None,
    selected_providers: Optional[list[str]] = None,
    validate_email: bool = True,  # NEW PARAMETER
    record_provider_use: Optional[callable] = None,  # NEW: callback to record provider usage
    pre_resolved_getleads: Optional[dict[str, Any]] = None,  # Phase 3: batch pre-pass result
    catch_all_sink: Optional[list] = None,  # PR-1.2: retained `mb` candidates appended here (dm_email policy unchanged)
) -> tuple[str, str, str, str, str, str, dict[str, str]]:
    """
    Resolve email for a person using the 2026-10-10 cascade order.

    Returns: (email, phone, source, verified, mailtester_code, mailtester_message, getleads_dm)

    ``getleads_dm`` is the GetLeads DM-attribute snapshot (Phase 2) when
    GetLeads won the email race, else {} — the row-building callers overlay
    it onto the output row (mirrors pipeline._build_person_row).

    Priority cascade (2026-10-10 reorder — blitz demoted for FUP relief,
    smartprospect promoted, quickenrich added; mirrors pipeline):
      1. Contacts DB by name + domain (PRIMARY - FREE)
      2. Contacts DB by LinkedIn URL (SECONDARY - FREE)
      3. SmartProspect person email (self-verifying, shared 1900 RPM)
      4. QuickEnrich person email (linkedin_url OR first+last+domain)
      5. GetLeads person email (first + last + domain, batch-capable)
      6. Blitz person enrich by name + domain (PRIMARY - PAID, demoted)
      7. Blitz email from LinkedIn URL (SECONDARY - PAID, demoted)
      8. WizLeads person email (catchall verified, 10 RPS)
      9. BetterEnrich work email (provider disabled 2026-09-29)

    Args:
        force_provider: If set, only use that specific provider.
        selected_providers: List of user-selected providers to use (or None for all enabled).
        validate_email: If True, verify Contacts DB emails with mailtester.
        record_provider_use: Optional callback called with provider name when that provider is actually queried.
        pre_resolved_getleads: Phase 3 — pre-resolved find_emails_batch result
            for this person. When set with a truthy email, Strategy 5 returns
            it without calling the single endpoint; when set with an empty
            email it falls through to the single call.
    """
    # QuickEnrich dataset-search discovery short-circuit (2026-10-10): the
    # domain orchestrator's QuickEnrich discovery tier puts the email it
    # already returned (has_email=true search) INSIDE the person dict — the
    # whole cascade short-circuits, nothing is re-asked. Guarded by the
    # EXPLICIT email_provider tag set only by _quickenrich_domain_discovery:
    # flat waterfall rows (_enrich_by_company_waterfall) also carry
    # person["email"] from Blitz, and inferring from the bare key
    # mislabeled those as quickenrich_email (adversarial-review, 2026-10-10).
    if (
        person_data.get("email")
        and person_data.get("email_provider") == "quickenrich"
        and not _should_skip_provider(
            "quickenrich", force_provider, selected_providers
        )
    ):
        if record_provider_use:
            record_provider_use("quickenrich")
        return (
            str(person_data["email"]).strip(),
            "",
            SOURCE_QUICKENRICH,
            "yes" if person_data.get("email_verification_date") else "unknown",
            "",
            "",
            {},
        )

    linkedin_url = (person_data.get("linkedin_url") or "").strip()
    full_name = (person_data.get("full_name") or "").strip()
    first_name = (person_data.get("first_name") or "").strip()
    last_name = (person_data.get("last_name") or "").strip()
    # Split-only names (first+last, empty full_name) previously failed every
    # ``search_name and domain`` gate and skipped the whole name arm — compose
    # the missing direction (mirrors pipeline._resolve_email_for_person).
    if not full_name and (first_name or last_name):
        full_name = " ".join(p for p in (first_name, last_name) if p)
    # Normalize the LinkedIn URL once here so every downstream by-LinkedIn
    # step (contacts_db / blitz / quickenrich) sees the same canonical form
    # the routed path enforces. Unparseable -> "" (LinkedIn steps
    # capability-skip instead of firing doomed calls).
    if linkedin_url:
        _norm_li = identifier_utils.normalize_linkedin_url(linkedin_url)
        if _norm_li:
            linkedin_url = _norm_li
        elif "linkedin.com" not in linkedin_url.lower():
            # normalize only accepts (www.)linkedin.com — keep country
            # subdomains (uk.linkedin.com) that contacts_db can still resolve.
            linkedin_url = ""

    # Initialize verification fields
    mailtester_code = ""
    mailtester_message = ""
    verified = "unknown"

    # Determine search name (prefer person full_name, fall back to input_full_name)
    search_name = full_name or input_full_name

    # Strategy 1: Contacts DB by name + domain (PRIMARY - FREE)
    # When both name and LinkedIn URL are available, prefer name+domain to avoid
    # returning stale emails from previous employers via person_by_linkedin
    if search_name and domain and not _should_skip_provider("contacts_db", force_provider, selected_providers):
        if record_provider_use:
            record_provider_use("contacts_db")
        try:
            contacts_data = await contacts_client.person_by_name_and_domain(
                contacts_http, search_name, domain
            )
            email = contacts_client.extract_email_from_contacts_response(contacts_data)
            if email:
                phone = contacts_data.get("phone", "") if contacts_data else ""

                # Verify email with mailtester if enabled
                if validate_email:
                    try:
                        result = await mailtester_client.verify_email(blitz_http, email)
                        mailtester_code = result["code"]
                        mailtester_message = result["message"]
                        verified = "yes" if result["valid"] else "no"

                        if result["valid"]:
                            # Email is valid - use it
                            logger.debug("Email verified: %s (code: %s)", email, result["code"])
                            return email, phone, SOURCE_CONTACTS_DB_NAME, verified, mailtester_code, mailtester_message, {}
                        else:
                            # Email rejected. Only poison the Contacts DB row
                            # on hard-invalid (ko); policy-rejected codes (e.g.
                            # mb under the ok-only policy) skip the write so the
                            # row can resurface if the policy is later relaxed.
                            if mailtester_code == "ko":
                                logger.info("Email verification failed: %s (code: %s) - marking invalid", email, mailtester_code)
                                await contacts_client.mark_email_invalid(
                                    contacts_http,
                                    email=email,
                                    domain=domain,
                                )
                            else:
                                logger.info("Email rejected by policy: %s (code: %s) - skipping mark_email_invalid", email, mailtester_code)
                            # NOTE: not `catch_all_sink or []` — an empty list is falsy and `or` would
                            # swap in a throwaway list, silently dropping the retention.
                            mailtester_client.note_rejected_candidate(catch_all_sink if catch_all_sink is not None else [], email, mailtester_code)
                            # Continue to next strategy
                    except RuntimeError:
                        # Mailtester unavailable - FAIL OPEN
                        logger.warning("Mailtester unavailable for %s - accepting without verification", email)
                        mailtester_code = "unavailable"
                        verified = "unknown"
                        return email, phone, SOURCE_CONTACTS_DB_NAME, verified, mailtester_code, mailtester_message, {}
                else:
                    # Verification disabled - use email as-is
                    return email, phone, SOURCE_CONTACTS_DB_NAME, "no", "", "", {}
        except Exception as e:
            logger.debug("Contacts DB name+domain lookup failed: %s", e)

    # Strategy 2: Contacts DB by LinkedIn URL (SECONDARY - FREE)
    # Fall back to LinkedIn if name+domain didn't find email, or if name not available
    if linkedin_url and not _should_skip_provider("contacts_db", force_provider, selected_providers):
        if record_provider_use:
            record_provider_use("contacts_db")
        try:
            contacts_data = await contacts_client.person_by_linkedin(
                contacts_http, linkedin_url
            )
            email = contacts_client.extract_email_from_contacts_response(contacts_data)
            if email:
                phone = contacts_data.get("phone", "") if contacts_data else ""

                # Verify email with mailtester if enabled
                if validate_email:
                    try:
                        result = await mailtester_client.verify_email(blitz_http, email)
                        mailtester_code = result["code"]
                        mailtester_message = result["message"]
                        verified = "yes" if result["valid"] else "no"

                        if result["valid"]:
                            # Email is valid - use it
                            logger.debug("Email verified: %s (code: %s)", email, result["code"])
                            return email, phone, SOURCE_CONTACTS_DB_LINKEDIN, verified, mailtester_code, mailtester_message, {}
                        else:
                            # Email rejected. Only poison the Contacts DB row
                            # on hard-invalid (ko); policy-rejected codes (e.g.
                            # mb under the ok-only policy) skip the write so the
                            # row can resurface if the policy is later relaxed.
                            if mailtester_code == "ko":
                                logger.info("Email verification failed: %s (code: %s) - marking invalid", email, mailtester_code)
                                await contacts_client.mark_email_invalid(
                                    contacts_http,
                                    email=email,
                                )
                            else:
                                logger.info("Email rejected by policy: %s (code: %s) - skipping mark_email_invalid", email, mailtester_code)
                            # NOTE: not `catch_all_sink or []` — an empty list is falsy and `or` would
                            # swap in a throwaway list, silently dropping the retention.
                            mailtester_client.note_rejected_candidate(catch_all_sink if catch_all_sink is not None else [], email, mailtester_code)
                            # Continue to next strategy
                    except RuntimeError:
                        # Mailtester unavailable - FAIL OPEN
                        logger.warning("Mailtester unavailable for %s - accepting without verification", email)
                        mailtester_code = "unavailable"
                        verified = "unknown"
                        return email, phone, SOURCE_CONTACTS_DB_LINKEDIN, verified, mailtester_code, mailtester_message, {}
                else:
                    # Verification disabled - use email as-is
                    return email, phone, SOURCE_CONTACTS_DB_LINKEDIN, "no", "", "", {}
        except Exception as e:
            logger.debug("Contacts DB LinkedIn lookup failed: %s", e)

    # Strategy 3: SmartProspect by first + last + domain (self-verifying, batch-capable)
    # First PAID tier (2026-10-10 reorder — promoted above quickenrich/getleads/blitz;
    # mirrors pipeline._resolve_email_for_person Step 3). Gates on first_name +
    # last_name + domain presence only — decoupled from Blitz.
    if search_name and domain and not _should_skip_provider("smartprospect", force_provider, selected_providers):
        first_name = search_name.split(" ")[0] if search_name else ""
        last_name = " ".join(search_name.split(" ")[1:]) if " " in search_name else ""
        if first_name and last_name:
            if record_provider_use:
                record_provider_use("smartprospect")
            try:
                result = await smartprospect_client.find_email(
                    blitz_http,
                    first_name=first_name,
                    last_name=last_name,
                    company_domain=domain,
                )
                if result and result.get("email"):
                    email = result["email"]
                    vs = result.get("verification_status")
                    verified = "yes" if vs == "Valid" else "unknown"
                    logger.debug("SmartProspect found email for %s: %s (verification_status: %s)", search_name, email, vs)
                    return email, "", SOURCE_SMARTPROSPECT, verified, "", "", {}
            except Exception as e:
                logger.debug("SmartProspect lookup failed: %s", e)

    # Strategy 4: QuickEnrich person email (employee-search; linkedin_url OR
    # first+last+domain — 2026-10-10 provider add, 3rd tier). Hit emails carry
    # email_verification_date: a dated email counts as verified. Mirrors
    # pipeline._resolve_email_for_person Step 4.
    if not _should_skip_provider("quickenrich", force_provider, selected_providers) and (
        linkedin_url or (search_name and domain)
    ):
        # Capability gate: never fire without one of the two documented
        # identity patterns (the API 400s otherwise). Read the person's own
        # first/last (the locals above are reassigned by earlier strategies'
        # name splits).
        _qe_first = (str(person_data.get("first_name") or "").strip()
                     or (search_name.split(" ")[0] if search_name else ""))
        _qe_last = (str(person_data.get("last_name") or "").strip()
                    or (" ".join(search_name.split(" ")[1:]) if " " in search_name else ""))
        if linkedin_url or (_qe_first and _qe_last and domain):
            if record_provider_use:
                record_provider_use("quickenrich")
            try:
                if linkedin_url:
                    _qe_result = await quickenrich_client.find_person_email(
                        blitz_http,
                        linkedin_url=linkedin_url,
                    )
                else:
                    _qe_result = await quickenrich_client.find_person_email(
                        blitz_http,
                        first_name=_qe_first,
                        last_name=_qe_last,
                        company_url=domain,
                    )
                if _is_provider_error(_qe_result):
                    logger.warning(
                        "QuickEnrich find_person_email provider error: %s",
                        getattr(_qe_result, "message", ""),
                    )
                elif _qe_result and _qe_result.get("found") and _qe_result.get("email"):
                    verified = "yes" if _qe_result.get("email_verification_date") else "unknown"
                    logger.debug("QuickEnrich found email for %s: %s", search_name, _qe_result["email"])
                    return _qe_result["email"], "", SOURCE_QUICKENRICH, verified, "", "", {}
            except Exception as e:
                logger.debug("QuickEnrich lookup failed for %s / %s: %s", search_name, domain, e)

    # Strategy 4.5: LeadOcean work email + personal fallback (tier 4,
    # 2026-11-06 — directly after QuickEnrich; team-tested at 82% yield on
    # QE misses). LinkedIn-URL keyed only. The client guards a spent daily
    # 1M window (instant skip), negative-caches misses 7d (enrich lookups
    # bill whether found or not), and returns risk-graded statuses: verified
    # accepted directly, everything else mailtester-gated by callers.
    if linkedin_url and not _should_skip_provider(
        "leadocean", force_provider, selected_providers
    ):
        if record_provider_use:
            record_provider_use("leadocean")
        try:
            lo_result = await leadocean_client.find_person_email(
                blitz_http, linkedin_url=linkedin_url,
            )
            if _is_provider_error(lo_result):
                logger.warning(
                    "LeadOcean provider error: %s", getattr(lo_result, "message", "")
                )
            elif lo_result and lo_result.get("email"):
                verified = lo_result.get("verified_hint") or "unknown"
                logger.debug("LeadOcean found %s email for %s: %s",
                             lo_result.get("email_type"), search_name or linkedin_url,
                             lo_result["email"])
                return lo_result["email"], "", SOURCE_LEADOCEAN, verified, "", "", {}
        except Exception as e:
            logger.debug("LeadOcean lookup failed: %s", e)

    # Strategy 5: GetLeads by first + last + domain (batch-capable)
    # Runs after SmartProspect + QuickEnrich, before the demoted Blitz tiers
    # (2026-10-10 reorder). Gates on first_name + last_name + domain presence
    # only — decoupled from Blitz (mirrors smartprospect gate).
    if search_name and domain and not _should_skip_provider("getleads", force_provider, selected_providers):
        first_name = search_name.split(" ")[0] if search_name else ""
        last_name = " ".join(search_name.split(" ")[1:]) if " " in search_name else ""
        if first_name and last_name:
            # Phase 3 (batch coverage): when the orchestrator ran a batch
            # pre-pass, reuse its result instead of re-calling the single
            # endpoint. Mirrors pipeline._resolve_email_for_person Step 5.
            if pre_resolved_getleads is not None:
                pre_email = pre_resolved_getleads.get("email", "")
                if pre_email:
                    if record_provider_use:
                        record_provider_use("getleads")
                    vs = pre_resolved_getleads.get("verification_status")
                    verified = "yes" if vs == "Valid" else "unknown"
                    logger.debug("GetLeads (batch pre-pass) found email for %s: %s", search_name, pre_email)
                    return pre_email, "", SOURCE_GETLEADS, verified, "", "", _getleads_dm_snapshot(pre_resolved_getleads)
                # Batch already asked GetLeads for this person and missed —
                # skip the single call (strictly 1 GetLeads call per person).
                if record_provider_use:
                    record_provider_use("getleads")
            else:
                if record_provider_use:
                    record_provider_use("getleads")
                try:
                    result = await getleads_client.find_email(
                        blitz_http,
                        first_name=first_name,
                        last_name=last_name,
                        company_domain=domain,
                    )
                    if result and result.get("email"):
                        email = result["email"]
                        vs = result.get("verification_status")
                        verified = "yes" if vs == "Valid" else "unknown"
                        logger.debug("GetLeads found email for %s: %s (verification_status: %s)", search_name, email, vs)
                        return email, "", SOURCE_GETLEADS, verified, "", "", _getleads_dm_snapshot(result)
                except Exception as e:
                    logger.debug("GetLeads lookup failed: %s", e)

    # Strategy 6: Blitz person enrich by name + domain (PRIMARY - PAID)
    # Demoted 2026-10-10 (FUP relief — sits after contacts_db/smartprospect/
    # quickenrich/getleads). Prioritize name+domain for the same reason as
    # Contacts DB.
    if search_name and domain and not _should_skip_provider("blitz", force_provider, selected_providers):
        if record_provider_use:
            record_provider_use("blitz")
        try:
            result = await blitz_client.person_enrich(
                blitz_http,
                full_name=search_name,
                domain=domain,
                include_phone=True,
            )
            if result.get("found") and result.get("person"):
                person = result.get("person", {})
                # Check for verified_email field - if present, it's verified
                verified_email = person.get("verified_email", "")
                if verified_email:
                    email = verified_email
                    verified = "yes"
                else:
                    # Fall back to unverified emails list
                    emails_list = person.get("emails", [])
                    email = emails_list[0].get("email", "") if emails_list else ""
                    verified = "no"
                phone = person.get("phone", "")
                if email:
                    source = SOURCE_BLITZ_NAME
                    return email, phone, source, verified, "", "", {}
        except Exception as e:
            logger.debug("Blitz person enrich failed: %s", e)

    # Strategy 7: Blitz API by LinkedIn URL (SECONDARY - PAID)
    # Demoted 2026-10-10. Fall back to LinkedIn if name+domain didn't find
    # email, or if name not available. Only name-less path in the cascade —
    # the strategies above it all gate on a splittable name.
    if linkedin_url and not _should_skip_provider("blitz", force_provider, selected_providers):
        if record_provider_use:
            record_provider_use("blitz")
        try:
            result = await blitz_client.find_work_email(blitz_http, linkedin_url)
            if result.get("found") and result.get("email"):
                # Blitz email endpoint - check if there's verification info
                all_emails = result.get("all_emails", [])
                verified = "yes" if all_emails and all_emails[0].get("verified") else "unknown"
                mx_extras = (
                    {"mx_provider": result["mx_provider"]} if result.get("mx_provider") else {}
                )
                return result.get("email", ""), "", SOURCE_BLITZ_LINKEDIN, verified, "", "", mx_extras
        except Exception as e:
            logger.debug("Blitz email lookup failed: %s", e)

    # Strategy 8: MoltSets best email (6th tier, 2026-10-14 add)
    # Slow API + tight fair-use windows (15k records/5h, 75k/week, 7.5k
    # searches/5h) — the client checks the cross-worker fair-use cooldown
    # and the person miss-store BEFORE any HTTP call, so an exhausted
    # window costs zero latency here. One request per attempt: LinkedIn URL
    # when held, else search_business_email_by_name.
    if (linkedin_url or (search_name and domain)) and not _should_skip_provider(
        "moltsets", force_provider, selected_providers
    ):
        mo_first = search_name.split(" ")[0] if search_name else ""
        mo_last = " ".join(search_name.split(" ")[1:]) if " " in search_name else ""
        if linkedin_url or (mo_first and mo_last and domain):
            if record_provider_use:
                record_provider_use("moltsets")
            try:
                result = await moltsets_client.find_person_email(
                    blitz_http,
                    linkedin_url=linkedin_url,
                    first_name=mo_first,
                    last_name=mo_last,
                    company_domain=domain,
                )
                if _is_provider_error(result):
                    logger.warning(
                        "MoltSets provider error: %s", getattr(result, "message", "")
                    )
                elif result and result.get("email"):
                    # Risk A/B arrive provider-verified; C/F surface unknown
                    # (the mailtester gate at the unified-API layer decides,
                    # same policy as Blitz unverified emails).
                    verified = result.get("verified_hint") or "unknown"
                    logger.debug("MoltSets found email for %s: %s (risk: %s)",
                                 search_name or linkedin_url, result["email"], result.get("risk_score"))
                    return result["email"], "", SOURCE_MOLTSETS, verified, "", "", {}
            except Exception as e:
                logger.debug("MoltSets lookup failed: %s", e)

    # Strategy 9: Better Enrich by name + domain (TERTIARY - PAID)
    # Re-enabled 2026-10-14 and moved BEFORE wizleads (owner reorder:
    # blitz -> moltsets -> better_enrich -> wizleads). G19 fix: the paid
    # call rides the same http client the other paid strategies use
    # (blitz_http) — contacts_http is the free contacts_db lane.
    if search_name and domain and not _should_skip_provider("better_enrich", force_provider, selected_providers):
        if record_provider_use:
            record_provider_use("better_enrich")
        try:
            result = await better_enrich_client.find_work_email_v3(blitz_http, search_name, domain, linkedin_url)
            if result and result.get("email"):
                email = result["email"]
                # V3 provides email_status - map to verified status
                email_status = result.get("email_status", "verified")
                if email_status in ("verified", "valid"):
                    verified = "yes"
                else:
                    verified = "unknown"
                logger.debug("Better Enrich V3 found email for %s: %s (status: %s)", search_name, email, email_status)
                return email, "", SOURCE_BETTER_ENRICH, verified, "", "", {}
        except Exception as e:
            logger.debug("Better Enrich V3 lookup failed: %s", e)

    # Strategy 10: WizLeads by name + domain (catchall verified, 10 RPS)
    # TERMINAL tier (2026-10-14 reorder — after moltsets and the re-enabled
    # BetterEnrich). G1 fix: WizLeads needs a real first+last split — a
    # single-token full_name used to reach it with an empty last_name
    # (mirrors pipeline._resolve_email_for_person Step 10).
    if search_name and domain and not _should_skip_provider("wizleads", force_provider, selected_providers):
        first_name = search_name.split(" ")[0] if search_name else ""
        last_name = " ".join(search_name.split(" ")[1:]) if " " in search_name else ""
        if first_name and last_name:
            if record_provider_use:
                record_provider_use("wizleads")
            try:
                result = await wizleads_client.find_email(blitz_http, first_name=first_name, last_name=last_name, website=domain)
                if result and result.get("email"):
                    email = result["email"]
                    logger.debug("WizLeads found email for %s: %s (catchall: %s)", search_name, email, result.get("catchall"))
                    return email, "", SOURCE_WIZLEADS, "yes", "", "", {}
            except Exception as e:
                logger.debug("WizLeads lookup failed: %s", e)

    # Terminal tier (ENABLE_EMAIL_FINDER, default off): internal Email Finder
    # service — pattern brute-force validated via the shared MailTester proxy.
    # Mirrors pipeline.py ROUTE_METHOD_EMAIL_FINDER_FIND.
    if (
        search_name and domain
        and not _should_skip_provider("email_finder", force_provider, selected_providers)
        and providers.email_finder_rollout_allows(
            f"{search_name.lower()}|{domain.lower()}", force_provider or ""
        )
    ):
        ef_first = search_name.split(" ")[0] if search_name else ""
        ef_last = " ".join(search_name.split(" ")[1:]) if " " in search_name else ""
        if ef_first and ef_last:
            if record_provider_use:
                record_provider_use("email_finder")
            try:
                from . import email_finder_client
                result = await email_finder_client.find_email(
                    blitz_http, first_name=ef_first, last_name=ef_last, domain=domain,
                )
                if result and result.get("email") and result.get("verified", True):
                    # Unverified catch-all guesses are never returned as found
                    return (
                        result["email"],
                        "",
                        SOURCE_EMAIL_FINDER,
                        "yes",
                        "",
                        "",
                        {
                            "email_finder_pattern": result.get("pattern") or "",
                            "email_finder_hint_status": result.get("hint_status") or "",
                            "email_finder_mailtester_calls": result.get("mailtester_calls", 0),
                        },
                    )
            except Exception as e:
                logger.debug("Email Finder lookup failed: %s", e)

    return "", "", SOURCE_NOT_FOUND, "unknown", "", "", {}


def _qe_stitch_verification_dates(
    qe_persons: list[dict[str, Any]],
    qe_pre: dict[int, dict[str, Any]],
) -> list[dict[str, Any]]:
    """Attach QuickEnrich dataset-search ``email_verification_date`` to the
    discovery person dicts (immutably — new dicts, callers' inputs untouched).

    ``_quickenrich_domain_discovery`` (pipeline) returns the date in the
    index-keyed pre-resolved map while the email lives in the person dict;
    the discovery-hit short-circuit in ``_resolve_person_email`` reads
    ``person["email_verification_date"]`` to decide verified yes/unknown."""
    if not qe_pre:
        return qe_persons
    stitched: list[dict[str, Any]] = []
    for idx, item in enumerate(qe_persons):
        pre = qe_pre.get(idx) or {}
        date = str(pre.get("email_verification_date", "") or "")
        if not date:
            stitched.append(item)
            continue
        stitched.append({
            **item,
            "person": {**item.get("person", {}), "email_verification_date": date},
        })
    return stitched


async def _getleads_dm_fallback(
    blitz_http: httpx.AsyncClient,
    domain: str,
    *,
    company_linkedin_url: str = "",
    force_provider: Optional[str] = None,
    selected_providers: Optional[list[str]] = None,
    max_decision_makers: int = 5,
    collector: Optional[Any] = None,
    include_titles: Optional[list[str]] = None,
    exclude_titles: Optional[list[str]] = None,
    title_filter_active: bool = False,
    gate_stats: Optional[dict[str, int]] = None,
    record_provider_use: Optional[Callable[[str], None]] = None,
    record_error: Optional[Callable[[str, str, Any, str], None]] = None,
) -> tuple[list[dict[str, Any]], dict[tuple[str, str], dict[str, Any]]]:
    """GetLeads decision-makers fallback (coverage layer, 2026-09-13;
    extracted 2026-10-21 so the no-LinkedIn path can reach it too).

    Ask GetLeads' contact DB by domain (C-Team/VP/Director/Head titles,
    verified emails) when every LinkedIn-keyed discovery tier came up
    empty. One call per domain; store-before-filter capture; local title
    gate applies. Returns ``(persons, pre_resolved)`` — persons in the
    ``{"person": {...}, "icp": 0}`` shape, pre-resolved keyed by
    ``(first_name, last_name)`` lowercased so the per-person cascade never
    re-asks an email already in hand. Never raises: provider errors go to
    ``record_error`` (when provided) and return empty.
    """
    persons: list[dict[str, Any]] = []
    pre_resolved: dict[tuple[str, str], dict[str, Any]] = {}
    dm_limit = max(1, min(
        max_decision_makers if isinstance(max_decision_makers, int) and max_decision_makers > 0 else 25,
        50,
    ))
    if record_provider_use:
        try:
            record_provider_use("getleads")
        except Exception:
            pass
    try:
        dm_contacts = await getleads_client.lookup_decision_makers(
            blitz_http, domain, limit=dm_limit
        )
    except Exception as dm_exc:
        logger.debug("GetLeads decision-makers fallback failed for %s: %s", domain, dm_exc)
        if record_error is not None:
            record_error("getleads", "lookup_decision_makers", dm_exc, "exception")
        dm_contacts = []
    # Store-before-filter (2026-10-06): every PAID decision-makers record
    # (1 credit each, always-verified emails) is captured to the collector
    # — which drains to the Contacts DB per batch — BEFORE the title gate.
    # Retrieval is storage; the gate only decides what reaches the CSV.
    if dm_contacts and collector is not None:
        for _dm_c in dm_contacts:
            if isinstance(_dm_c, dict):
                try:
                    collector.capture_company_contact(
                        source="getleads",
                        domain=domain,
                        company_linkedin_url=company_linkedin_url,
                        contact=_dm_c,
                    )
                except Exception:
                    pass
    # LOCAL TITLE GATE (2026-10-06): the decision-makers layer returns
    # generic C-Team/VP/Director/Head people by design — under a strict
    # title request they must pass the same gate as every other discovery
    # path or the CSV fills with rows the user never asked for.
    if dm_contacts and title_filter_active:
        _dm_before = len(dm_contacts)
        dm_contacts = [
            c for c in dm_contacts
            if isinstance(c, dict)
            and _person_matches_titles(
                str(c.get("job_title", "")), "", include_titles or [], exclude_titles or [],
            )
        ]
        _dm_dropped = _dm_before - len(dm_contacts)
        if _dm_dropped:
            logger.info(
                "Title gate (getleads dm fallback) %s: dropped %d/%d off-ICP",
                domain, _dm_dropped, _dm_before,
            )
            _record_gate_drops(gate_stats, _dm_dropped)
    if dm_contacts:
        persons = [
            {
                "person": {
                    "full_name": c.get("person_full_name") or "",
                    "first_name": c.get("first_name", ""),
                    "last_name": c.get("last_name", ""),
                    "linkedin_url": c.get("linkedin_url", ""),
                    "title": c.get("job_title", ""),
                    "headline": "",
                },
                "icp": 0,
            }
            for c in dm_contacts
            if isinstance(c, dict)
        ]
        for c in dm_contacts:
            if isinstance(c, dict) and c.get("email"):
                key = (str(c.get("first_name", "")).strip().lower(), str(c.get("last_name", "")).strip().lower())
                if key[0] and key[1]:
                    pre_resolved[key] = c
        logger.info(
            "GetLeads decision-makers fallback for %s: %d persons (%d with email)",
            domain, len(persons), len(pre_resolved),
        )
    return persons, pre_resolved


async def _enrich_single_domain(
    blitz_http: httpx.AsyncClient,
    contacts_http: httpx.AsyncClient,
    base_row: dict[str, Any],
    domain: str,
    max_decision_makers: int = 5,
    include_generic_emails: bool = True,
    domain_semaphore: asyncio.Semaphore = None,
    email_semaphore: asyncio.Semaphore = None,
    force_provider: Optional[str] = None,
    selected_providers: Optional[list[str]] = None,
    validate_email: bool = True,  # NEW PARAMETER
    record_provider_use: Optional[callable] = None,  # NEW: callback to record provider usage
    cascade_config: Optional[str] = None,  # NEW: JSON cascade config from job
    collector: Optional[Any] = None,  # RawContactCollector; Phase 1 capture
    blitz_prepass: Optional[dict[str, Any]] = None,  # find-people batch prepass result (2026-09)
    blitz_miss_skip: bool = False,  # arm the miss-marker store wiring (2026-09)
    gate_stats: Optional[dict[str, int]] = None,  # strict-title drop counter bag (2026-10-06)
    recent_hires_only: bool = False,  # Blitz is_recent_hire on waterfall cascades (2026-10-15)
) -> list[OutputRow]:
    """
    Enrich a single domain: get company info, generic emails, and decision makers.

    Returns list of output rows (one per decision maker + generic emails if requested).

    Args:
        force_provider: If set, only use that specific provider.
        selected_providers: List of user-selected providers to use (or None for all enabled).
        record_provider_use: Optional callback to record which providers were actually queried.
        cascade_config: Optional JSON string with custom cascade config from job.
        collector: Optional ``RawContactCollector``. Captures every contact
            returned at the company-level lookup step (Contacts DB + Blitz).
        blitz_prepass: Optional ``blitz_batch.blitz_find_people_prepass``
            result (same dict for every domain of the run; lookups are
            domain-keyed). When the prepass covered this domain, its
            company URL and persons are consumed WITHOUT re-billing the
            per-domain Blitz waterfall; uncovered domains keep the legacy
            path.
        blitz_miss_skip: Arm the miss-marker store wiring (blitz_miss_store):
            with a stored recent definitive miss the paid domain_to_linkedin
            replay is skipped. A stored 'contacts' miss that cached the
            company LinkedIn URL re-INJECTS it, so the domain re-enters the
            waterfall-empty path (Contacts DB DMs -> GetLeads
            decision-makers fallback -> no_contacts) instead of dying on the
            early no-LinkedIn return that fires BEFORE the GetLeads
            fallback; a 'company' miss (or a URL-less 'contacts' miss) keeps
            the no-LinkedIn path, where the free Contacts DB domain lookup
            still surfaces any emails it has. Clean not-found answers are
            recorded (with the company URL for 'contacts' misses) for
            future runs. DEFAULTS TO FALSE so direct-call tests never touch
            the shared jobs.db — ``run_domain_enrichment`` (the only
            production caller) arms it from ENABLE_BLITZ_MISS_SKIP (mirrors
            the pipeline wave's parameter of the same name).
    """
    if not domain_semaphore:
        domain_semaphore = asyncio.Semaphore(DOMAIN_CONCURRENCY)
    if not email_semaphore:
        email_semaphore = asyncio.Semaphore(LINKEDIN_CONCURRENCY)

    # Title filter (from cascade_config): applies to EVERY discovery path —
    # Contacts DB results, the paid Blitz waterfall fallback, and the
    # no-LinkedIn generic fallback. Empty -> no filtering (today's behavior).
    # ``strict_titles: False`` stamped in the cascade (request escape hatch)
    # disables the gate entirely.
    include_titles, exclude_titles = title_filter.gate_title_filter(
        strict_titles=not title_filter.cascade_config_allows_strict_off(cascade_config),
        cascade_config=cascade_config,
        default_cascade=blitz_client.DEFAULT_CASCADE,
    )
    title_filter_active = bool(include_titles or exclude_titles)

    output_rows = []
    company_linkedin_url = ""
    company_name = ""
    company_industry = ""
    company_employee_count = ""

    # Pattern C (mirrors pipeline._enrich_domain): per-row provider error list
    # for company-level lookups, serialized into the terminal row's
    # provider_errors CSV column. 2026-10-21 RCA: with the contacts_db
    # breaker open and Blitz 402-dead, terminal rows carried no errors at all
    # — a 0-email job was indistinguishable from "no data exists".
    company_errors: list[dict[str, Any]] = []

    def _record_company_error(
        provider: str, method: str, error: Any, error_type: str = "exception"
    ) -> None:
        company_errors.append({
            "provider": provider,
            "method": method,
            "error_type": error_type,
            "message": str(error)[:300],
        })

    def _contacts_db_skipped() -> bool:
        """True when the contacts_db breaker is OPEN — lookups are skips, not misses."""
        try:
            return contacts_client.breaker_state() == "open"
        except Exception:
            return False

    # Stored-'contacts'-miss waterfall skip (set in Step 1 when a cached
    # marker's company URL is injected): the miss already answered the
    # waterfall with a definitive zero, so Step 2 must not re-bill it —
    # execution continues to the Step-2.4 GetLeads fallback instead.
    _blitz_waterfall_skip = False

    async with domain_semaphore:
        # Step 1: Get company info from Contacts DB (PRIMARY - FREE)
        # G12 (2026-10-10): company-level tiers honor force_provider /
        # selected_providers too — a narrowed request must not query the
        # excluded providers even for company metadata (mirrors pipeline).
        if not _should_skip_provider("contacts_db", force_provider, selected_providers):
            contacts_company = None
            try:
                contacts_company = await contacts_client.company_by_domain(contacts_http, domain)
                if contacts_company:
                    company_linkedin_url = contacts_company.get("linkedin_url", "")
                    company_name = contacts_company.get("name", "")
                    company_industry = contacts_company.get("industry", "")
                    # Employee count might be in different field
                    company_employee_count = str(contacts_company.get("employee_count", ""))
                    logger.debug("Found company via Contacts DB: %s", company_name)
            except Exception as e:
                _record_company_error("contacts_db", "company_by_domain", e)
                logger.debug("Contacts DB company lookup failed: %s", e)
            if contacts_company is None and _contacts_db_skipped():
                # The breaker skipped the request — this is NOT a miss.
                _record_company_error(
                    "contacts_db", "company_by_domain",
                    "circuit breaker OPEN — lookup skipped (service unavailable)",
                    "breaker_open",
                )

        # Fallback: Blitz API if not found in Contacts DB.
        #
        # 2026-09 wiring (cost control, in priority order):
        #   1. find-people prepass company URL — already paid for by the
        #      job-level batch, no domain_to_linkedin call at all;
        #   2. miss-marker store — a stored recent definitive Blitz miss
        #      skips the paid replay entirely. A 'contacts' miss that cached
        #      the company URL re-injects it (waterfall skipped in Step 2,
        #      flow continues to the GetLeads DM fallback); otherwise the
        #      no-LI path proceeds (free Contacts DB domain lookup still
        #      surfaces any emails it has);
        #   3. live domain_to_linkedin — a CLEAN found=false records a
        #      'company' miss for future runs; exceptions NEVER record
        #      (a transient failure is not an answer).
        if not company_linkedin_url:
            _prepass_urls = (
                blitz_prepass.get("company_url_by_domain")
                if isinstance(blitz_prepass, dict)
                else None
            )
            _prepass_url = ""
            if isinstance(_prepass_urls, dict):
                _prepass_url = str(_prepass_urls.get(domain) or "").strip()
            _miss_info = _stored_miss_info(domain) if blitz_miss_skip else None
            if _prepass_url:
                company_linkedin_url = _prepass_url
                logger.debug("Found company via blitz find-people prepass: %s", company_linkedin_url)
            elif _miss_info is not None:
                if (
                    _miss_info.get("kind") == "contacts"
                    and _miss_info.get("company_url", "").strip()
                ):
                    company_linkedin_url = _miss_info["company_url"].strip()
                    _blitz_waterfall_skip = True
                    logger.debug(
                        "Blitz 'contacts' miss-marker hit for %s - company URL "
                        "re-injected, d2l and waterfall skipped (GetLeads DM "
                        "fallback proceeds)",
                        domain,
                    )
                else:
                    logger.debug("Blitz miss-marker hit for %s - skipping domain_to_linkedin replay", domain)
            elif not _should_skip_provider("blitz", force_provider, selected_providers):
                # G12: only the LIVE d2l call is provider-gated — prepass-URL
                # and cached-miss-marker reuse above stay free/ungated (an
                # already-paid answer is never re-billed).
                try:
                    d2l = await blitz_client.domain_to_linkedin(blitz_http, domain)
                    if d2l.get("found"):
                        company_linkedin_url = d2l.get("company_linkedin_url", "")
                        logger.debug("Found company via Blitz: %s", company_linkedin_url)
                    elif blitz_miss_skip:
                        # Clean found=false — definitive company miss.
                        blitz_miss_store.record_miss(domain, "company")
                except Exception as e:
                    _record_company_error(
                        "blitz", "domain_to_linkedin", e,
                        "breaker_open" if isinstance(e, CircuitBreakerError) else "exception",
                    )
                    logger.debug("Blitz domain_to_linkedin failed: %s", e)

    # QuickEnrich no-LI rescue (2026-10-10): dataset-search is domain-keyed
    # (company_url IS the domain) — the one DM-discovery tier that needs NO
    # company LinkedIn URL. Domains where Contacts DB + Blitz d2l both failed
    # previously died on the no_linkedin return below; QuickEnrich now answers
    # them. Success continues into Step 2 (contacts_db DMs may still win —
    # free tier precedence, its persons REPLACE the rescue rows) with the
    # QE-discovered emails riding inside the person dicts (discovery-hit
    # short-circuit in _resolve_person_email). Mirrors pipeline._enrich_domain.
    #
    # 2026-10-21: the ``not cascade_config`` gate is GONE. A title cascade
    # must not disable the rescue — dataset-search takes the titles
    # server-side and the local gate re-checks, so title jobs keep their ICP
    # while retaining a live discovery tier when contacts_db is down and
    # Blitz is 402-dead (RCA: 2842/3000 rows died as no_linkedin with every
    # rescue gated off).
    qe_discovery_met = False
    qe_persons: list[dict[str, Any]] = []
    if (
        not company_linkedin_url
        and not _should_skip_provider("quickenrich", force_provider, selected_providers)
    ):
        _qep, _qe_pre = await _quickenrich_domain_discovery(
            blitz_http,
            domain,
            include_titles=include_titles,
            exclude_titles=exclude_titles,
            title_filter_active=title_filter_active,
            max_results=max_decision_makers,
            collector=collector,
            company_linkedin_url="",
            record_provider_use=record_provider_use,
        )
        if _qep:
            qe_persons = _qe_stitch_verification_dates(_qep, _qe_pre)
            qe_discovery_met = True
            logger.info(
                "QuickEnrich no-LI rescue: %d decision makers for %s",
                len(qe_persons), domain,
            )

    # 2026-10-21: GetLeads DM rescue seeding for the no-LI branch below, plus
    # the pre-resolved email map shared with the Step-2.4 fallback (both
    # write here; whoever runs first wins, the other no-ops on ``persons``).
    no_li_gl_persons: list[dict[str, Any]] = []
    dm_gl_pre_resolved: dict[tuple[str, str], dict[str, Any]] = {}

    if not company_linkedin_url and not qe_persons:
        # No company found - return error row
        row = {**base_row, **_empty_enriched()}
        row["row_status"] = STATUS_NO_LINKEDIN
        output_rows.append(row)

        # Still try to get generic emails from Contacts DB by domain
        if include_generic_emails:
            _gc_done = False
            try:
                # FIX: previously hardcoded ``limit=10`` regardless of the
                # user-selected ``max_decision_makers``. Use the user cap
                # so the audit capture and the user-facing CSV agree on
                # how many records the provider returned for this domain.
                # With a title filter active, widen the pool the same way
                # Step 2 does so matches survive the local gate below.
                _gc_limit = (
                    max(max_decision_makers, TITLE_SEARCH_POOL)
                    if title_filter_active else max_decision_makers
                )
                contacts = await contacts_client.company_contacts_enriched(
                    contacts_http, domain, limit=_gc_limit
                )
                _gc_done = True
                if contacts and len(contacts) > 0:
                    # Phase 1: capture every contact before any filtering.
                    if collector is not None:
                        for _gc in contacts:
                            try:
                                collector.capture_company_contact(
                                    source="contacts_db",
                                    domain=domain,
                                    company_linkedin_url="",
                                    contact=_gc,
                                )
                            except Exception:
                                pass
                    # Extract any emails found (subject to the local title
                    # gate — generic fallback must respect the ICP too).
                    for contact in contacts:
                        if title_filter_active and not _person_matches_titles(
                            contact.get("title", ""), contact.get("headline", ""),
                            include_titles, exclude_titles,
                            contact.get("seniority", ""), contact.get("function", ""),
                        ):
                            continue
                        email = contact.get("email", "")
                        if email and "@" in email:
                            row = {**base_row, **_empty_enriched()}
                            row["company_name"] = domain
                            row["dm_full_name"] = contact.get("full_name", "")
                            row["dm_email"] = email
                            row["dm_email_source"] = SOURCE_CONTACTS_DB_DOMAIN
                            # Stored phone from core.phone (2026-10-28).
                            row["dm_phone"] = str(contact.get("phone") or "").strip()
                            row["row_status"] = STATUS_ENRICHED
                            output_rows.append(row)
            except Exception as e:
                _record_company_error("contacts_db", "company_contacts_enriched", e)
                logger.debug("Contacts DB domain contacts lookup failed: %s", e)
            if not _gc_done and _contacts_db_skipped():
                _record_company_error(
                    "contacts_db", "company_contacts_enriched",
                    "circuit breaker OPEN — lookup skipped (service unavailable)",
                    "breaker_open",
                )

        # GetLeads DM no-LI rescue (2026-10-21): the early return below used
        # to fire BEFORE the Step-2.4 GetLeads fallback, so no-LinkedIn rows
        # could never reach the last live discovery tier. When the generic
        # contacts fallback found nothing, ask GetLeads by domain; hits seed
        # ``persons`` and the row flow continues into Step 2 instead of
        # returning (mirrors the QE no-LI rescue seeding).
        if len(output_rows) == 1 and not _should_skip_provider(
            "getleads", force_provider, selected_providers
        ):
            _gl_persons, _gl_pre = await _getleads_dm_fallback(
                blitz_http,
                domain,
                company_linkedin_url="",
                force_provider=force_provider,
                selected_providers=selected_providers,
                max_decision_makers=max_decision_makers,
                collector=collector,
                include_titles=include_titles,
                exclude_titles=exclude_titles,
                title_filter_active=title_filter_active,
                gate_stats=gate_stats,
                record_provider_use=record_provider_use,
                record_error=_record_company_error,
            )
            if _gl_persons:
                no_li_gl_persons = _gl_persons
                dm_gl_pre_resolved.update(_gl_pre)
                # Drop the no_linkedin marker row — the rescue succeeded, so
                # the domain continues into Step 2 and real person rows are
                # built below (the marker must not leak into the CSV).
                output_rows = []
                logger.info(
                    "GetLeads DM no-LI rescue: %d persons for %s",
                    len(_gl_persons), domain,
                )

        # LeadOcean domain-people no-LI rescue (phase 2, 2026-11-07): last
        # resort before the no_linkedin return. Domain-keyed — no company
        # LinkedIn URL needed — and bills the (untouched) 25M/mo search
        # window, not the 1M/day enrich wall. Mirrors the GetLeads rescue
        # seeding above.
        if len(output_rows) == 1 and not no_li_gl_persons and not _should_skip_provider(
            "leadocean", force_provider, selected_providers
        ):
            _lo_persons = await _leadocean_domain_discovery(
                blitz_http,
                domain,
                include_titles=include_titles,
                exclude_titles=exclude_titles,
                title_filter_active=title_filter_active,
                max_results=max_decision_makers,
                collector=collector,
                company_linkedin_url="",
                record_provider_use=record_provider_use,
            )
            if _lo_persons:
                no_li_gl_persons = _lo_persons
                output_rows = []
                logger.info(
                    "LeadOcean domain-people no-LI rescue: %d persons for %s",
                    len(_lo_persons), domain,
                )

        if not no_li_gl_persons:
            for _terminal in output_rows:
                _stamp_unavailability(_terminal, company_errors)
            return output_rows if output_rows else [
                {**base_row, **_empty_enriched(), "row_status": STATUS_NOT_FOUND}
            ]

    # Step 2: Get decision makers from Contacts DB first (FREE). A QuickEnrich
    # no-LI rescue seeds ``persons``; if the free contacts_db tier meets the
    # quality gate its persons REPLACE the rescue rows (free-tier precedence).
    persons: list[dict[str, Any]] = list(qe_persons) or list(no_li_gl_persons)
    use_blitz = False

    async with domain_semaphore:
        # G12 (2026-10-10): skip the contacts_db DM tier under a custom
        # cascade or when contacts_db is provider-narrowed out (mirrors
        # pipeline._enrich_domain Step 2 — only its wording differs).
        if not cascade_config and not _should_skip_provider(
            "contacts_db", force_provider, selected_providers
        ):
            try:
                _cd_limit = max(max_decision_makers, TITLE_SEARCH_POOL) if title_filter_active else max_decision_makers
                contacts_contacts = await contacts_client.company_contacts_enriched(
                    contacts_http, domain, limit=_cd_limit
                )
                if contacts_contacts and len(contacts_contacts) > 0:
                    # Phase 1: capture every Contacts DB contact BEFORE the
                    # ``[:max_decision_makers]`` truncation in the loop below.
                    if collector is not None:
                        for _cc in contacts_contacts:
                            try:
                                collector.capture_company_contact(
                                    source="contacts_db",
                                    domain=domain,
                                    company_linkedin_url=company_linkedin_url,
                                    contact=_cc,
                                )
                            except Exception:
                                pass
                    # Check quality: need at least 1 person with email
                    emails_count = sum(1 for c in contacts_contacts if c.get("email"))
                    if len(contacts_contacts) >= 1 and emails_count >= 1:
                        # Convert to standard format. Built into a FRESH list so
                        # a QuickEnrich no-LI rescue result is REPLACED (free
                        # tier wins) rather than mixed in; when the local title
                        # gate drops every contact the rescue rows survive.
                        _cd_persons: list[dict[str, Any]] = []
                        for contact in contacts_contacts:
                            if title_filter_active and not _person_matches_titles(
                                contact.get("title", ""), contact.get("headline", ""),
                                include_titles, exclude_titles,
                                contact.get("seniority", ""), contact.get("function", ""),
                            ):
                                continue
                            _cd_persons.append({
                                "person": {
                                    "title": contact.get("title", ""),  # Preserve title field
                                    "first_name": contact.get("first_name", ""),
                                    "last_name": contact.get("last_name", ""),
                                    "full_name": contact.get("full_name", ""),
                                    "headline": contact.get("headline", ""),
                                    "linkedin_url": contact.get("linkedin_url", ""),
                                    "location": {
                                        "city": contact.get("city", ""),
                                        "country_code": contact.get("country_code", ""),
                                    },
                                    "experiences": [],  # Empty - Contacts DB doesn't provide historical data
                                    # Stored phone from core.phone (2026-10-28) —
                                    # fills dm_phone in the row build below.
                                    "phone": str(contact.get("phone") or "").strip(),
                                },
                                "icp": 0,  # Contacts DB doesn't provide ICP
                            })
                            if len(_cd_persons) >= max_decision_makers:
                                break
                        if _cd_persons:
                            persons = _cd_persons
                        logger.debug("Using Contacts DB for %d decision makers (title_filter=%s)", len(persons), title_filter_active)
            except Exception as e:
                logger.debug("Contacts DB contacts lookup failed: %s", e)
                use_blitz = True

        # Fallback: Blitz waterfall search if Contacts DB didn't meet quality threshold
        if not persons:
            use_blitz = True

        # QuickEnrich dataset-search — 2nd DM-discovery tier (2026-10-10
        # reorder: contacts_db -> quickenrich -> blitz -> getleads). Runs
        # BEFORE the blitz-waterfall-skip check on purpose: a stored Blitz
        # 'contacts' miss says BLITZ found nobody; QuickEnrich is a different
        # source and still gets its chance. Emails ride inside the person
        # dicts (discovery-hit short-circuit in _resolve_person_email).
        # Mirrors pipeline._enrich_domain's QE tier.
        # 2026-10-21: ``not cascade_config`` dropped — dataset-search takes
        # titles server-side (local gate re-checks), so title jobs keep this
        # tier even when contacts_db is down and Blitz is 402-dead.
        if (
            not persons
            and not qe_discovery_met
            and not _should_skip_provider("quickenrich", force_provider, selected_providers)
        ):
            _qep, _qe_pre = await _quickenrich_domain_discovery(
                blitz_http,
                domain,
                include_titles=include_titles,
                exclude_titles=exclude_titles,
                title_filter_active=title_filter_active,
                max_results=max_decision_makers,
                collector=collector,
                company_linkedin_url=company_linkedin_url,
                record_provider_use=record_provider_use,
            )
            if _qep:
                persons = _qe_stitch_verification_dates(_qep, _qe_pre)
                qe_discovery_met = True
                logger.info(
                    "QuickEnrich dataset-search: %d decision makers for %s",
                    len(persons), domain,
                )

        if use_blitz and not qe_discovery_met:
            # Prepass consumption (2026-09): when the job-level
            # find_people_batch prepass CONCLUSIVELY covered this domain
            # (hit or confirmed miss — see blitz_batch.blitz_find_people_prepass),
            # reuse its persons and skip the per-domain waterfall entirely.
            # Persons flow through the SAME collector capture + local title
            # gate as waterfall persons.
            _prepass_covered = (
                isinstance(blitz_prepass, dict)
                and domain in (blitz_prepass.get("prepass_domains") or ())
            )
            if _prepass_covered:
                _flat_persons = (
                    (blitz_prepass.get("persons_by_domain") or {}).get(domain)
                    or []
                )
                persons = _prepass_persons_to_waterfall_shape(_flat_persons)
                if not _flat_persons and blitz_miss_skip:
                    # Confirmed-zero prepass answer. blitz_batch recorded the
                    # 'contacts' marker through a callback seam that cannot
                    # carry the company URL — backfill it (with the URL this
                    # flow has in hand) when no marker exists yet OR the
                    # stored one has no URL, so later jobs re-enter this
                    # exact waterfall-empty flow.
                    _existing_miss = _stored_miss_info(domain)
                    if _existing_miss is None or not _existing_miss.get(
                        "company_url", ""
                    ).strip():
                        blitz_miss_store.record_miss(
                            domain, "contacts",
                            company_url=company_linkedin_url or None,
                        )
                # Phase 1: capture every prepass person (flat shape carries
                # experiences[] — the collector derives dm_previous_*).
                if collector is not None and _flat_persons:
                    for _bp in _flat_persons:
                        try:
                            collector.capture_company_contact(
                                source="blitz",
                                domain=domain,
                                company_linkedin_url=company_linkedin_url,
                                contact=_bp,
                            )
                        except Exception:
                            pass
                # Same LOCAL TITLE GATE as the waterfall path.
                if title_filter_active:
                    _persons_before = len(persons)
                    persons, _dropped = title_filter.filter_blitz_persons(
                        persons, include_titles, exclude_titles,
                        _current_title_fn=_current_title,
                    )
                    if _dropped:
                        logger.info(
                            "Title gate (blitz prepass) %s: dropped %d/%d off-ICP",
                            domain, _dropped, _persons_before,
                        )
                        _record_gate_drops(gate_stats, _dropped)
                logger.debug("Using blitz prepass for %d decision makers", len(persons))
            elif _blitz_waterfall_skip:
                # Stored 'contacts' miss whose company URL Step 1 injected:
                # the marker already answered the waterfall with a
                # definitive zero — do not re-bill it. Persons stays [] and
                # the flow continues to the Step-2.4 GetLeads DM fallback
                # exactly like the waterfall-empty path.
                logger.debug(
                    "Blitz waterfall skipped for %s (stored 'contacts' miss within TTL)",
                    domain,
                )
            elif not _should_skip_provider("blitz", force_provider, selected_providers):
                # G12 (2026-10-10): the LIVE waterfall is provider-gated; the
                # prepass-consume branch above stays ungated (already paid).
                try:
                    # Use cascade_config from job if available, otherwise use default
                    if cascade_config:
                        import json
                        cascade = json.loads(cascade_config)
                    else:
                        cascade = blitz_client.DEFAULT_CASCADE
                    if recent_hires_only and cascade:
                        # Blitz summer-followup (live-verified 2026-10-15):
                        # is_recent_hire rides INSIDE each cascade entry
                        # (top-level keys are rejected). New dict per entry —
                        # never mutate the shared DEFAULT_CASCADE.
                        cascade = [
                            {**entry, "is_recent_hire": True}
                            for entry in cascade
                            if isinstance(entry, dict)
                        ]
                    icp_result = await blitz_client.waterfall_icp_search(
                        blitz_http, company_linkedin_url, cascade, max_decision_makers
                    )
                    persons = icp_result.get("results", [])
                    # Miss store: a CLEAN waterfall with zero results is a
                    # definitive 'contacts' miss (the prepass records its
                    # own; this covers the non-prepass path) — recorded
                    # WITH the company URL so later jobs re-enter this
                    # exact waterfall-empty flow (GetLeads DM fallback)
                    # without re-billing d2l. Title-gate drops are NOT
                    # misses — Blitz answered, the ICP said no. Exceptions
                    # never record.
                    if not persons and blitz_miss_skip:
                        blitz_miss_store.record_miss(
                            domain, "contacts",
                            company_url=company_linkedin_url or None,
                        )
                    # Phase 1: capture every Blitz contact.
                    if collector is not None and persons:
                        for _bp in persons:
                            try:
                                collector.capture_company_contact(
                                    source="blitz",
                                    domain=domain,
                                    company_linkedin_url=company_linkedin_url,
                                    contact=_bp,
                                )
                            except Exception:
                                pass
                    # LOCAL TITLE GATE: Blitz's server-side matching is fuzzy
                    # (include_headline_search=True + substring tiers), so e.g.
                    # "President" pulls in "Vice President of Product Management".
                    # Re-apply the user's titles locally and drop non-matches
                    # BEFORE email resolution (which then only spends provider
                    # credits on people the user actually asked for).
                    if title_filter_active:
                        _persons_before = len(persons)
                        persons, _dropped = title_filter.filter_blitz_persons(
                            persons, include_titles, exclude_titles,
                            _current_title_fn=_current_title,
                        )
                        if _dropped:
                            logger.info(
                                "Title gate (blitz waterfall) %s: dropped %d/%d off-ICP",
                                domain, _dropped, _persons_before,
                            )
                            _record_gate_drops(gate_stats, _dropped)
                    logger.debug("Using Blitz for %d decision makers", len(persons))
                except Exception as e:
                    _record_company_error(
                        "blitz", "waterfall_icp_search", e,
                        "breaker_open" if isinstance(e, CircuitBreakerError) else "exception",
                    )
                    logger.debug("Blitz waterfall search failed: %s", e)
                    row = {**base_row, **_empty_enriched()}
                    row["company_linkedin_url"] = company_linkedin_url
                    row["row_status"] = STATUS_ERROR
                    _stamp_unavailability(row, company_errors)
                    return [row]

    # Step 2.4 (2026-09-13): GetLeads decision-makers fallback (coverage
    # layer) — mirror of pipeline._enrich_domain. When the earlier discovery
    # tiers (contacts_db, QuickEnrich dataset-search, Blitz prepass/waterfall)
    # found no decision makers, ask GetLeads' contact DB by domain before
    # returning no-contacts. Extracted into ``_getleads_dm_fallback`` on
    # 2026-10-21 so the no-LinkedIn branch shares the exact same logic.
    # (``dm_gl_pre_resolved`` is initialized ABOVE the no-LI branch — the
    # rescue there may already have populated it.)
    if not persons and not _should_skip_provider("getleads", force_provider, selected_providers):
        persons, _gl_pre = await _getleads_dm_fallback(
            blitz_http,
            domain,
            company_linkedin_url=company_linkedin_url,
            force_provider=force_provider,
            selected_providers=selected_providers,
            max_decision_makers=max_decision_makers,
            collector=collector,
            include_titles=include_titles,
            exclude_titles=exclude_titles,
            title_filter_active=title_filter_active,
            gate_stats=gate_stats,
            record_provider_use=record_provider_use,
            record_error=_record_company_error,
        )
        dm_gl_pre_resolved.update(_gl_pre)

    # Step 2.4b (phase 2, 2026-11-07): LeadOcean domain→people discovery —
    # TERMINAL discovery tier (search quota, 25M/mo; mirrors pipeline
    # _enrich_domain Step 2.4b). Only when every other discovery tier found
    # nobody; persons enter the per-person cascade empty-handed.
    if not persons and not _should_skip_provider("leadocean", force_provider, selected_providers):
        persons = await _leadocean_domain_discovery(
            blitz_http,
            domain,
            include_titles=include_titles,
            exclude_titles=exclude_titles,
            title_filter_active=title_filter_active,
            max_results=max_decision_makers,
            collector=collector,
            company_linkedin_url=company_linkedin_url,
            record_provider_use=record_provider_use,
        )

    if not persons:
        row = {**base_row, **_empty_enriched()}
        row["company_linkedin_url"] = company_linkedin_url
        row["row_status"] = STATUS_NO_CONTACTS
        _stamp_unavailability(row, company_errors)
        return [row]

    # Step 2.7 (Phase 3, batch coverage): GetLeads batch pre-pass.
    #
    # When 2+ persons have splittable first+last names (derived the same way
    # Strategy 5 derives them from full_name) and getleads is not restricted,
    # resolve ALL of them in a single find_emails_batch() call (chunks of 100
    # internally) instead of N single find_email() calls in the per-person
    # cascade below. Free tiers (Contacts DB, Blitz) still run first per
    # person — the batch only replaces the getleads single call. On failure
    # the map stays empty and everyone falls back to singles.
    pre_resolved_gl_by_person: dict[tuple[str, str], dict[str, Any]] = dict(dm_gl_pre_resolved)
    gl_batch_candidates: list[tuple[str, str]] = []
    if not force_provider and not _should_skip_provider("getleads", force_provider, selected_providers):
        for item in persons:
            p = item.get("person", {}) if isinstance(item, dict) else {}
            if not isinstance(p, dict):
                continue
            # Skip QuickEnrich-discovered persons whose email is already in
            # hand (rides in the person dict) — same must-not-re-ask rule as
            # the decision-makers layer below; the discovery short-circuit in
            # _resolve_person_email would never consume a batch answer.
            if p.get("email"):
                continue
            _gl_full = p.get("full_name") or ""
            _gl_first = p.get("first_name") or (_gl_full.split(" ")[0] if _gl_full else "")
            _gl_last = p.get("last_name") or (
                " ".join(_gl_full.split(" ")[1:]) if " " in _gl_full else ""
            )
            if _gl_first.strip() and _gl_last.strip() and domain:
                # Skip decision-makers-layer persons whose email is already
                # in hand — the batch must not re-ask (re-pay) for them.
                if (_gl_first.strip().lower(), _gl_last.strip().lower()) in pre_resolved_gl_by_person:
                    continue
                gl_batch_candidates.append((_gl_first.strip(), _gl_last.strip()))
        if len(gl_batch_candidates) >= 2:
            if record_provider_use:
                try:
                    record_provider_use("getleads")
                except Exception:
                    pass
            try:
                gl_batch_payload = [
                    {"firstName": first, "lastName": last, "companyDomain": domain}
                    for first, last in gl_batch_candidates
                ]
                gl_batch_results = await getleads_client.find_emails_batch(
                    blitz_http, gl_batch_payload
                )
                for (first, last), result in zip(gl_batch_candidates, gl_batch_results):
                    if isinstance(result, dict) and result.get("email"):
                        # Duplicate names: last-wins (same person → same email).
                        pre_resolved_gl_by_person[(first.lower(), last.lower())] = result
                    elif isinstance(result, dict):
                        # Known miss — store the empty-email marker so
                        # _resolve_person_email Strategy 5 skips the single
                        # call (strictly 1 GetLeads call per person).
                        pre_resolved_gl_by_person[(first.lower(), last.lower())] = {"email": ""}
                logger.info(
                    "GetLeads batch pre-pass for %s: %d/%d pre-resolved",
                    domain, len(pre_resolved_gl_by_person), len(gl_batch_candidates),
                )
            except Exception as gl_exc:
                logger.warning(
                    "GetLeads batch pre-pass failed for %s: %s — per-person singles",
                    domain, gl_exc,
                )
                pre_resolved_gl_by_person = {}

    # Step 3: Resolve emails for each person
    tasks = []
    catch_all_by_person: dict[int, list[str]] = {}
    for idx, item in enumerate(persons):
        person = item.get("person", {})
        # Phase 3: per-person GetLeads batch result (None → single-call path).
        _full = person.get("full_name") or ""
        _first = person.get("first_name") or (_full.split(" ")[0] if _full else "")
        _last = person.get("last_name") or (" ".join(_full.split(" ")[1:]) if " " in _full else "")
        _pre_gl = (
            pre_resolved_gl_by_person.get((_first.strip().lower(), _last.strip().lower()))
            if pre_resolved_gl_by_person and _first.strip() and _last.strip()
            else None
        )
        # PR-1.2: per-person catch-all accumulator — `mb` candidates the
        # accept policy rejected are retained for the export column.
        _sink: list[str] = []
        catch_all_by_person[idx] = _sink
        tasks.append(
            _resolve_person_email(
                blitz_http,
                contacts_http,
                person,
                domain,
                force_provider=force_provider,
                selected_providers=selected_providers,
                validate_email=validate_email,
                record_provider_use=record_provider_use,
                pre_resolved_getleads=_pre_gl,
                catch_all_sink=_sink,
            )
        )

    email_results = await asyncio.gather(*tasks)

    # Build output rows
    for idx, (item, result) in enumerate(zip(persons, email_results)):
        person = item.get("person", {})
        icp_tier = item.get("icp", 0)
        # 7th element (getleads_dm) is defensive-indexed so older 6-tuples
        # (e.g. test mocks) keep working.
        email, phone, source, verified, mailtester_code, mailtester_message = result[:6]
        # Extras slot: GetLeads DM snapshot AND (2026-10-15) the Blitz
        # mx_provider label — both are winner attributes, never both set.
        getleads_dm = result[6] if len(result) > 6 else {}
        catch_all_candidates = catch_all_by_person.get(idx) or []

        row = {**base_row, **_empty_enriched()}
        row["company_linkedin_url"] = company_linkedin_url
        row["company_name"] = company_name or domain
        row["company_industry"] = company_industry
        row["company_employee_count"] = company_employee_count
        row["dm_first_name"] = person.get("first_name", "")
        row["dm_last_name"] = person.get("last_name", "")
        row["dm_full_name"] = person.get("full_name", "")
        row["dm_title"] = _current_title(person.get("experiences", []), person.get("title", ""))
        # Past-experiences pair (2026-09-16): NON-current companies/titles
        # from experiences[] — waterfall persons, prepass persons, and
        # company-URL waterfall persons all carry experiences; Contacts DB
        # and GetLeads decision-makers persons don't (blank columns).
        row["dm_previous_companies"], row["dm_previous_titles"] = (
            _previous_companies_titles(person.get("experiences"))
        )
        row["dm_linkedin_url"] = person.get("linkedin_url", "")
        row["dm_email"] = email
        row["dm_email_source"] = source
        row["dm_email_verified"] = verified
        row["mailtester_code"] = mailtester_code
        row["mailtester_message"] = mailtester_message
        row["dm_mx_provider"] = getleads_dm.get("mx_provider", "") if isinstance(getleads_dm, dict) else ""
        # PR-1.2: retained catch-all candidates (additive column; dm_email untouched).
        row["dm_email_catch_all"] = ";".join(catch_all_candidates)
        # Stored-phone precedence (2026-10-28): the cascade-result phone wins
        # (a contacts_db Strategy-1 winner already carries the same stored
        # number); otherwise fall back to the discovery person's stored
        # core.phone fill. GetLeads overlay below still overwrites only on
        # non-empty values.
        row["dm_phone"] = phone or str(person.get("phone") or "").strip()
        row["dm_headline"] = person.get("headline", "")
        loc = person.get("location", {})
        row["dm_location_city"] = loc.get("city", "")
        row["dm_location_country"] = loc.get("country_code", "")
        row["dm_icp_tier"] = str(icp_tier)
        row["row_status"] = STATUS_ENRICHED if email else STATUS_NO_CONTACTS

        # Phase 2 follow-up: when GetLeads won the email race, overlay its DM
        # attributes (mirrors pipeline._build_person_row — only non-empty
        # values, never blanks an existing field).
        for col, src in (
            ("dm_title", "title"),
            ("dm_headline", "headline"),
            ("dm_location_city", "city"),
            ("dm_location_country", "country"),
            ("dm_phone", "phone"),
            ("dm_job_level", "job_level"),
            ("dm_job_function", "job_function"),
        ):
            _dm_v = getleads_dm.get(src)
            if isinstance(_dm_v, str) and _dm_v.strip():
                row[col] = _dm_v.strip()
        for col, src, fill_only in (
            ("company_revenue", "revenue", True),
            ("company_employee_count", "employee_count", True),
            ("dm_email_last_verified_at", "email_last_verified_at", False),
            ("dm_linkedin_connections", "linkedin_connections", False),
        ):
            _dm_v = getleads_dm.get(src)
            if not (isinstance(_dm_v, str) and _dm_v.strip()):
                continue
            if fill_only and row.get(col):
                continue
            row[col] = _dm_v.strip()

        output_rows.append(row)

    return output_rows


async def _merge_by_company_contacts(
    contacts_http: httpx.AsyncClient,
    output_rows: list[dict[str, Any]],
    domain: str,
    base_row: dict[str, Any],
    force_provider: Optional[str],
    source: Optional[str] = None,
    source_include: Optional[str] = None,
    limit: int = 25,
    cascade_config: Optional[str] = None,
) -> list[dict[str, Any]]:
    """Phase 1B (2026-07-21): append EVERY Contacts DB person filed under the
    company to ``output_rows``, emails preserved as stored (no mailtester).
    Backs the bulk list-building flow so loaded/outscraper data is retrievable
    by domain. Gated by ENABLE_COMPANY_LOOKUP; skipped when ``force_provider``
    is set. Additive + deduped by email/name; a cascade row is replaced only
    if its email was stripped/empty (validated emails are never overwritten →
    no data loss). Tagged dm_email_source="contacts_db_by_company" so they're
    distinguishable in the CSV.

    Phase 2 (2026-07-22): optional ``source`` EXCLUDES contacts tagged with
    that source from the by-company lookup (the UI's include-outscraper
    checkbox sends exclude when unchecked — semantics preserved here).
    ``None`` → all sources.

    Website-scrape (2026-08-27): ``source_include`` is the include-side
    filter — only contacts whose core.source_row.source_name matches are
    returned. Powers website_only mode (source_include="website_scrape").
    Setting both filters is a caller bug → ValueError.
    """
    if source and source_include:
        raise ValueError("source (exclude) and source_include are mutually exclusive")
    if force_provider:
        return output_rows
    if os.getenv("ENABLE_COMPANY_LOOKUP", "").strip().lower() not in ("1", "true", "yes"):
        return output_rows
    include_titles, exclude_titles = title_filter.gate_title_filter(
        strict_titles=not title_filter.cascade_config_allows_strict_off(cascade_config),
        cascade_config=cascade_config,
        default_cascade=blitz_client.DEFAULT_CASCADE,
    )
    title_filter_active = bool(include_titles or exclude_titles)
    _bc_limit = max(limit, TITLE_SEARCH_POOL) if title_filter_active else limit
    try:
        by_company = await contacts_client.company_persons_by_domain(
            contacts_http,
            domain,
            limit=_bc_limit,
            exclude_source=source,
            source=source_include,
        )
    except Exception as e:
        logger.debug("by-company lookup failed for %s: %s", domain, e)
        return output_rows
    if not by_company:
        return output_rows
    logger.info("by-company %s: fetched=%d cascade=%d", domain, len(by_company), len(output_rows))
    seen_emails = {(r.get("dm_email") or "").strip().lower()
                   for r in output_rows if r.get("dm_email")}
    seen_names = {(r.get("dm_full_name") or "").strip().lower()
                  for r in output_rows if r.get("dm_full_name")}
    for bc in by_company:
        if title_filter_active and not _person_matches_titles(
            bc.get("title", ""), bc.get("headline", ""), include_titles, exclude_titles,
            bc.get("seniority", ""), bc.get("function", ""),
        ):
            continue
        em = (bc.get("email") or "").strip()
        nm = (bc.get("full_name") or "").strip()
        if not em and not nm:
            continue
        key_em = em.lower() if em else ""
        key_nm = nm.lower() if nm else ""
        if key_em and key_em in seen_emails:
            continue
        if key_nm and key_nm in seen_names:
            existing = next((r for r in output_rows
                             if (r.get("dm_full_name") or "").strip().lower() == key_nm), None)
            if existing and (existing.get("dm_email") or "").strip():
                continue  # keep validated cascade email; don't duplicate
            output_rows = [r for r in output_rows
                           if (r.get("dm_full_name") or "").strip().lower() != key_nm]
        if key_em:
            seen_emails.add(key_em)
        if key_nm:
            seen_names.add(key_nm)
        row = {**base_row, **_empty_enriched()}
        row["company_name"] = domain
        row["dm_full_name"] = nm
        row["dm_first_name"] = bc.get("first_name", "") or ""
        row["dm_last_name"] = bc.get("last_name", "") or ""
        row["dm_title"] = bc.get("title", "") or ""
        row["dm_email"] = em
        row["dm_email_source"] = "contacts_db_by_company"
        # Stored phone from core.phone (2026-10-28) — by-company rows carry
        # the person's best stored number.
        row["dm_phone"] = str(bc.get("phone") or "").strip()
        row["dm_email_verified"] = "unverified"
        row["dm_headline"] = bc.get("headline", "") or ""
        row["dm_location_city"] = bc.get("city", "") or ""
        row["dm_location_country"] = bc.get("country", "") or ""
        row["row_status"] = STATUS_ENRICHED if em else STATUS_NO_CONTACTS
        output_rows.append(row)
    return output_rows


def _seg_domain_from_row(row: Optional[dict[str, Any]]) -> str:
    """Best-effort domain extraction for the SEG pre-pass (Flow 3 LinkedIn
    flows). Tries the same fields ``_apply_company_fallback_to_output_rows``
    uses (``domain`` / ``company_domain``) plus the attached ``input_domain``
    (already normalized by ``attach_input_columns`` in a previous flush) and
    the raw ``company_website``/``website`` carriers. Returns '' when the row
    carries no usable domain — the row then gets blank seg columns."""
    if not isinstance(row, dict):
        return ""
    for key in ("domain", "company_domain", "input_domain", "company_website", "website"):
        val = str(row.get(key, "") or "").strip()
        if val:
            return identifier_utils.normalize_domain(val)
    return ""


async def _attach_seg_columns(
    batch_rows: list[OutputRow],
    domain_col: Optional[str] = None,
) -> None:
    """SEG pre-pass for one completed batch: ONE ``seg.classify_domains``
    call for the whole batch (it dedupes + caches internally), then stamp
    ``seg_classification`` / ``seg_provider`` onto each row in place.

    Call this BEFORE ``_flush_incremental_batch`` — classification never runs
    inside the flush (its flush -> fsync -> checkpoint -> drain ordering is
    load-bearing). Best-effort: any failure leaves the columns blank ('' via
    ``_empty_enriched`` / DictWriter ``restval=''``), never breaks enrichment.
    Flag off => ``classify_domains`` returns ``{}`` => blank columns, zero I/O.
    Rows with no usable domain get blank seg columns (no lookup).

    Domain source: ``domain_col`` when given (Flow 1 — the input column),
    else ``_seg_domain_from_row`` (Flow 3 — rows carry ``domain`` /
    ``company_domain`` / ``input_domain`` when the CSV had one).
    """
    if not batch_rows:
        return
    if domain_col:
        domains = [
            identifier_utils.normalize_domain(str(r.get(domain_col, "") or ""))
            for r in batch_rows
        ]
    else:
        domains = [_seg_domain_from_row(r) for r in batch_rows]
    seg_map: dict[str, Any] = {}
    try:
        seg_map = await seg.classify_domains(domains)
    except Exception as seg_exc:  # defensive: classify_domains never raises
        logger.warning(
            "seg classify pre-pass failed (%s) — blank seg columns",
            type(seg_exc).__name__,
        )
        seg_map = {}
    for _r, _d in zip(batch_rows, domains):
        _v = seg_map.get(seg.normalize_seg_key(_d)) if _d else None
        _r["seg_classification"] = _v["seg_classification"] if _v else ""
        _r["seg_provider"] = _v["seg_provider"] if _v else ""


async def _apply_company_fallback_to_output_rows(
    blitz_http: httpx.AsyncClient,
    output_rows: list[dict[str, Any]],
    *,
    domain: str,
    facebook_url: str,
    dedupe: company_fallback.CompanyFallbackDedupe,
    record_provider_use: Optional[Callable[[str], None]] = None,
    source_path_prefix: str = "",
    collector: Optional[Any] = None,
    selected_providers: Optional[list[str]] = None,
) -> None:
    """Run the company/page-level fallback once per domain and apply
    to all output rows that lack a person-level email.

    Mirrors `_maybe_apply_company_fallbacks` in pipeline.py for the
    list_builder flows (Flows 1, 3). No-op when both fallback flags
    are off or every row already has dm_email.

    ``selected_providers`` is the request-time allowlist: when it omits
    ``better_enrich`` the BetterEnrich fallbacks are skipped entirely
    (no paid calls) — same semantics as the person waterfall.
    """
    if not fb_cfg.ENABLE_COMPANY_EMAIL_FALLBACK and not fb_cfg.ENABLE_FACEBOOK_EMAIL_FALLBACK:
        return

    any_missing = any(not r.get("dm_email", "") for r in output_rows)
    if not any_missing:
        for row in output_rows:
            person_email = row.get("dm_email", "")
            if person_email:
                row["final_email"] = person_email
                row["final_email_level"] = "person"
                if not row.get("final_email_source_path"):
                    row["final_email_source_path"] = row.get("source_path", "")
        return

    fb_result = await company_fallback.run_company_fallbacks(
        blitz_http,
        domain=domain,
        facebook_url=facebook_url,
        source_path_prefix=source_path_prefix,
        validate_email=True,
        dedupe=dedupe,
        record_provider_use=record_provider_use,
        collector=collector,
        company_linkedin_url=(output_rows[0].get("company_linkedin_url", "") if output_rows else ""),
        selected_providers=selected_providers,
    )

    for row in output_rows:
        company_fallback.apply_company_fallbacks_to_row(
            row, fb_result,
            person_email=row.get("dm_email", ""),
            person_source_path=row.get("source_path", ""),
        )


async def run_domain_enrichment(
    rows: list[dict[str, Any]],
    domain_col: str,  # PR-2.1: '' for LinkedIn/name-only lists (callers may pass '')
    name_col: Optional[str] = None,
    first_name_col: Optional[str] = None,
    last_name_col: Optional[str] = None,
    max_decision_makers: int = 5,
    include_generic_emails: bool = True,
    on_progress: Callable[[dict[str, Any]], None] = None,
    force_provider: Optional[str] = None,
    selected_providers: Optional[list[str]] = None,
    cancelled_jobs: Optional[set[str]] = None,
    check_cancelled: Optional[Callable[[str], bool]] = None,
    job_id: Optional[str] = None,
    validate_email: bool = True,  # NEW PARAMETER
    company_linkedin_col: Optional[str] = None,  # NEW: column name for company LinkedIn URLs
    linkedin_url_col: Optional[str] = None,  # NEW: column name for person LinkedIn URLs (auto-detect /company/ URLs)
    record_provider_use: Optional[Callable[[str], None]] = None,  # NEW: callback to record provider usage
    get_store_fn: Optional[Callable[[], Any]] = None,  # Injected to avoid module-level ref
    normalize_domains: bool = True,  # Pre-processing flag: gate the per-row normalize_domain() call
    cascade_config: Optional[str] = None,  # NEW: JSON cascade config from job store
    collector: Optional[Any] = None,  # RawContactCollector; Phase 1 capture
    source: Optional[str] = None,  # Phase 2: filter by-company Contacts DB lookup by source ("outscraper")
    website_only: bool = False,  # 2026-08-27: website-scrape-only mode — by-company lookup filtered to source_name='website_scrape', ZERO paid providers/fallbacks/mailtester
    # --- Incremental persistence (partial-download + resume) ---
    output_path: Optional[Path] = None,
    write_incremental: bool = False,
    phone_col: Optional[str] = None,
    company_name_col: Optional[str] = None,
    existing_email_col: Optional[str] = None,
    prepend_rows: Optional[list[dict]] = None,  # resume: carried-over partial rows (written first, NOT checkpointed)
    return_partial_on_cancel: bool = False,  # Flow 1 runner: cancel returns partial (no raise) so the writer closes cleanly
    dedupe_on: bool = True,  # job's dedupe_by_domain flag: gates domain-keyed checkpoint WRITES
    exact_titles: bool = False,  # 2026-09: wrap cascade include-titles in [...] for server-side exact matching (prepass)
    recent_hires_only: bool = False,  # 2026-10-15: Blitz is_recent_hire on waterfall cascades + find-people prepass (job-changed <90d)
    include_phone: bool = False,  # 2026-09: attach Blitz Direct Phone to qualifying rows (phone bundle)
    phone_for_all: bool = False,  # 2026-09: phone bundle targets EVERY qualifying row, not just the first
    resolve_names: bool = False,  # 2026-11-25 (B1): per-request name-resolution opt-in (tri-state with ENABLE_NAME_RESOLVER)
) -> list[OutputRow]:
    """
    Main entry point for Flow 1: Domain → Generic Emails + Decision Makers

    Args:
        rows: List of input rows from CSV
        domain_col: Column name containing domain
        name_col: Optional column with full name
        first_name_col: Optional column with first name
        last_name_col: Optional column with last name
        max_decision_makers: Max decision makers per company (default 5)
        include_generic_emails: Whether to include generic emails
        on_progress: Callback for progress updates
        force_provider: If set, only use that specific provider.
        selected_providers: List of user-selected providers to use (or None for all enabled).
        cancelled_jobs: Set of cancelled job IDs (checked in-memory)
        check_cancelled: Function to check if job is cancelled (DB check)
        job_id: Job ID for cancellation tracking
        record_provider_use: Optional callback called with provider name when that provider is queried.
        cascade_config: Optional JSON string with custom cascade config from job store.
        collector: Optional ``RawContactCollector``. When provided, every
            company-level provider response is captured for audit/write-back.
        exact_titles: Wrap the cascade's include-titles in ``[...]`` via
            ``blitz_client.bracket_exact`` for the find-people prepass so
            the server matches titles EXACTLY (excludes stay fuzzy). Only
            meaningful when the prepass runs (>5 eligible domains, blitz
            enabled, ENABLE_BLITZ_FIND_PEOPLE_BATCH).
        include_phone: After rows are final, look up a phone via the Blitz
            Direct Phone lane for the first (or every, with phone_for_all)
            email-bearing row that has a LinkedIn URL and a US-or-unknown
            country. Fill-only; per-row failures are swallowed. Gated
            globally by ENABLE_PHONE_BUNDLE (default true).
        phone_for_all: With include_phone, target every qualifying row
            instead of only the first. Cost note: 1 Blitz phone-lane FUP
            record per row.

    Returns:
        List of enriched output rows
    """
    domain_semaphore = asyncio.Semaphore(DOMAIN_CONCURRENCY)
    email_semaphore = asyncio.Semaphore(LINKEDIN_CONCURRENCY)

    blitz_http = httpx.AsyncClient()
    contacts_http = httpx.AsyncClient()

    all_output: list[OutputRow] = []
    total = len(rows)

    # Fetch cascade_config from job store if not provided
    # This allows the cascade to be customized per job
    if job_id and not cascade_config:
        try:
            _get_store = get_store_fn or job_store.get_store
            store = _get_store()
            job = store.get_job(job_id)
            if job:
                cascade_config = job.get("cascade_config")
                if cascade_config:
                    logger.info("Using cascade_config from job %s", job_id)
        except Exception as e:
            logger.warning("Failed to fetch cascade_config from job %s: %s", job_id, e)

    # 2026-11-25 (A1): the person-location country riding inside the cascade
    # (Blitz lane filter since PR-2.5) doubles as a cross-leg OUTPUT filter.
    # Read from the persisted cascade so restart/resume keeps the filter.
    _person_location = _cascade_location_country(cascade_config)
    if _person_location:
        logger.info("Person-location OUTPUT filter active: %s", _person_location)

    # --- Blitz find-people batch prepass (2026-09) ---------------------------
    # For domain-only runs large enough to amortize it (>5 eligible domains),
    # cover every domain in bulk BEFORE the per-domain loop: 1
    # domain-to-linkedin per fresh domain + ceil(N/50) /v2/search/people
    # calls replace the per-domain waterfall (1 d2l + a records-billed
    # waterfall per domain). Domains with a stored recent miss are skipped
    # by the prepass itself (0 Blitz records). Any prepass exception leaves
    # prepass_domains empty, so every domain falls back to the legacy
    # per-domain waterfall — strictly additive, never a new failure mode.
    #
    # Miss-store arming (mirrors the pipeline wave): the store lives in the
    # shared jobs.db, so ONLY this production caller arms the wiring —
    # direct _enrich_single_domain calls keep the default (disarmed) and
    # never touch the DB.
    _miss_armed = _blitz_miss_wiring_armed()
    _miss_recent_fn = blitz_miss_store.is_recent_miss if _miss_armed else _noop_recent_miss
    _miss_record_fn = blitz_miss_store.record_miss if _miss_armed else _noop_record_miss
    blitz_prepass: Optional[dict[str, Any]] = None
    if (
        not website_only
        and _blitz_find_people_prepass_enabled()
        and not _should_skip_provider("blitz", force_provider, selected_providers)
    ):
        # The ENTIRE launch (candidate collection included) is wrapped: a
        # prepass failure of any kind must degrade to the legacy per-domain
        # waterfall, never surface as a run error (and never mask the
        # per-row exception aggregation the zero-output guard relies on).
        try:
            _prepass_candidate_domains: list[str] = []
            for _row in rows:
                _raw_dom = str(_row.get(domain_col, "") or "")
                _dom = (
                    identifier_utils.normalize_domain(_raw_dom)
                    if normalize_domains else _raw_dom.strip()
                )
                if not _dom:
                    continue
                # Rows carrying their own company LinkedIn URL take the
                # _enrich_by_company_linkedin path (no d2l, no waterfall) —
                # the prepass cannot serve them.
                if company_linkedin_col and str(_row.get(company_linkedin_col) or "").strip():
                    continue
                if linkedin_url_col and _is_company_linkedin_url(
                    str(_row.get(linkedin_url_col) or "")
                ):
                    continue
                _prepass_candidate_domains.append(_dom)
            _prepass_candidate_domains = list(dict.fromkeys(_prepass_candidate_domains))
            if len(_prepass_candidate_domains) > 5:
                _prepass_include, _prepass_exclude = title_filter.gate_title_filter(
                    strict_titles=not title_filter.cascade_config_allows_strict_off(cascade_config),
                    cascade_config=cascade_config,
                    default_cascade=blitz_client.DEFAULT_CASCADE,
                )

                def _prepass_should_cancel() -> bool:
                    """Sync cancel probe for between-chunk checks (the existing
                    cancel cadence: in-memory set first, DB check second)."""
                    if not job_id:
                        return False
                    if cancelled_jobs and job_id in cancelled_jobs:
                        return True
                    if check_cancelled and check_cancelled(job_id):
                        return True
                    return False

                _prepass_on_progress: Optional[Callable[[str], Any]] = None
                if on_progress is not None:
                    async def _on_prepass_progress(message: str) -> None:
                        """Map the prepass's per-chunk message onto this run's
                        progress callback (best-effort — never breaks the prepass)."""
                        try:
                            _event = {
                                "stage": "blitz_prepass",
                                "message": message,
                                "total": total,
                            }
                            if asyncio.iscoroutinefunction(on_progress):
                                await on_progress(_event)
                            else:
                                on_progress(_event)
                        except Exception as prog_err:
                            logger.debug("prepass progress callback failed: %s", prog_err)
                    _prepass_on_progress = _on_prepass_progress

                # Same per-company DM cap the waterfall would receive
                # (max_results) — the prepass must not change job semantics,
                # only how many calls it takes to satisfy them.
                _prepass_target = (
                    max_decision_makers
                    if isinstance(max_decision_makers, int) and max_decision_makers > 0
                    else 5
                )
                blitz_prepass = await blitz_batch.blitz_find_people_prepass(
                    blitz_http,
                    _prepass_candidate_domains,
                    is_recent_miss=_miss_recent_fn,
                    record_miss=_miss_record_fn,
                    title_include=_prepass_include or [],
                    title_exclude=_prepass_exclude or [],
                    exact_titles=exact_titles,
                    is_recent_hire=recent_hires_only,
                    target_per_company=_prepass_target,
                    should_cancel=_prepass_should_cancel,
                    on_progress=_prepass_on_progress,
                )
                logger.info(
                    "Job %s: blitz find-people prepass covered %d/%d domains (%d miss-skipped)",
                    job_id,
                    len(blitz_prepass.get("prepass_domains") or ()),
                    len(_prepass_candidate_domains),
                    len(blitz_prepass.get("skipped_miss") or ()),
                )
        except Exception as prepass_err:  # noqa: BLE001 — legacy fallback, not a failure
            logger.warning(
                "Job %s: blitz find-people prepass failed (%s) — legacy per-domain waterfall",
                job_id, prepass_err,
            )
            blitz_prepass = None

    # --- Incremental CSV writer (mirrors pipeline.run_pipeline's proven pattern) ---
    # When write_incremental is on, the output CSV is flushed batch-by-batch so a
    # running job is live-downloadable and a crash/cancel never loses completed rows.
    write_lock = asyncio.Lock()
    csv_file = None
    csv_writer = None
    if write_incremental and output_path and rows:
        try:
            output_path.parent.mkdir(parents=True, exist_ok=True)
            _first_keys = list(rows[0].keys())
            all_columns = _first_keys + [c for c in ENRICHED_COLUMNS if c not in _first_keys]
            # Always a fresh file for this job_id (resume creates a NEW job_id, so
            # the file is new). Carried-over partial rows (resume) are written right
            # after the header, before the first batch.
            csv_file = open(output_path, "w", newline="", encoding="utf-8")
            csv_writer = csv.DictWriter(csv_file, fieldnames=all_columns, extrasaction="ignore")
            csv_writer.writeheader()
            csv_file.flush()
            if prepend_rows:
                async with write_lock:
                    for _r in prepend_rows:
                        csv_writer.writerow(_r)
                    csv_file.flush()
                    await asyncio.to_thread(os.fsync, csv_file.fileno())
                logger.info("Job %s: incremental writer seeded with %d carried-over partial rows (resume)", job_id, len(prepend_rows))
        except Exception as inc_err:
            logger.error("Job %s: incremental writer init failed (%s); falling back to end-only write", job_id, inc_err)
            if csv_file:
                try:
                    csv_file.close()
                except Exception:
                    pass
            csv_file = None
            csv_writer = None

    async def process_row(idx: int, row: dict[str, Any]) -> list[OutputRow]:
        # Note: Cancellation is now checked at batch level, not per-row
        # This allows the batch to finish but stops subsequent batches

        # Normalize the raw CSV domain to bare-domain form so provider
        # APIs don't 404 on full URLs like "https://acme.com/?utm_source=x"
        # When normalize_domains=False, the raw stripped value flows
        # through (useful for franchise locations with unique URL paths).
        raw_domain = str(row.get(domain_col, "") or "")
        if normalize_domains:
            domain = identifier_utils.normalize_domain(raw_domain)
        else:
            domain = raw_domain.strip()
        logger.debug(
            "Row %d: normalize_domains=%s, raw=%r, domain=%r",
            idx, normalize_domains, raw_domain, domain,
        )

        # Extract company LinkedIn URL per-row. Three sources, in priority:
        #   1. Explicit `company_linkedin_col` value
        #   2. Auto-detect: `linkedin_url_col` value that is a /company/ URL
        #   3. Otherwise: None (fall through to domain cascade)
        company_linkedin_url_raw = ""
        if company_linkedin_col and row.get(company_linkedin_col):
            company_linkedin_url_raw = str(row.get(company_linkedin_col) or "").strip()
        elif linkedin_url_col and row.get(linkedin_url_col):
            _li_val = str(row.get(linkedin_url_col) or "").strip()
            if _is_company_linkedin_url(_li_val):
                company_linkedin_url_raw = _li_val

        # Strict-title gate drop counter for this row (flows into the
        # progress event → job's title_gate_dropped column → UI badge).
        gate_stats: dict[str, int] = {}

        if website_only:
            # Website-scrape-only mode (2026-08-27): read existing DB data
            # exclusively — by-company lookup filtered to the website_scrape
            # cohort, emails preserved as stored. NO cascade, NO paid
            # providers, NO company fallback, NO mailtester. A company
            # LinkedIn URL in the CSV is ignored in this mode (the by-company
            # lookup is domain-keyed; the company-URL path is Blitz-first).
            result = await _merge_by_company_contacts(
                contacts_http, [], domain, row, force_provider=None,
                source_include="website_scrape", limit=max_decision_makers,
                cascade_config=cascade_config,
            )
        elif company_linkedin_url_raw:
            company_linkedin_url = identifier_utils.normalize_linkedin_url(company_linkedin_url_raw)
            # Short-circuit: use the company-URL orchestrator directly.
            # cascade_config flows in so the waterfall searches the USER's
            # titles (not the DEFAULT tiers) and the local strict-title gate
            # applies (2026-10-06 — this path used to bypass both).
            result = await _enrich_by_company_linkedin(
                blitz_http=blitz_http,
                contacts_http=contacts_http,
                base_row={**row, "domain": domain, "company_linkedin_url": company_linkedin_url},
                company_linkedin_url=company_linkedin_url,
                domain=domain,
                cascade_config=cascade_config,
                max_dms=max_decision_makers,
                domain_semaphore=domain_semaphore,
                email_semaphore=email_semaphore,
                force_provider=force_provider,
                selected_providers=selected_providers,
                validate_email=validate_email,
                record_provider_use=record_provider_use,
                collector=collector,
                gate_stats=gate_stats,
                recent_hires_only=recent_hires_only,
            )
        elif not domain:
            # PR-2.1/2.2: name-only rows are explicit, not silent. When
            # resolution is armed — ENABLE_NAME_RESOLVER=true, or (2026-11-25
            # B1) the per-request resolve_names opt-in while the env is unset —
            # a HIGH/MEDIUM-confident match resolves to a domain and re-routes
            # into the domain cascade (resolver output, not a new path).
            # AMBIGUOUS names are NEVER auto-joined — the row is skipped with
            # the candidates serialized for review. Resolution off →
            # name_unresolved. An explicit ENABLE_NAME_RESOLVER=false stays a
            # hard kill-switch that ignores the request flag.
            _name = str(row.get(company_name_col) or "").strip() if company_name_col else ""
            if not _name:
                result = [{**row, **_empty_enriched(), "row_status": STATUS_SKIPPED,
                           "no_email_reason": "no_identifier"}]
            elif company_resolver.resolution_allowed(resolve_names):
                _res = await company_resolver.resolve_company_name(
                    contacts_http, _name, conn=_resolver_conn())
                if _res.status in ("high", "medium") and _res.domain:
                    # Route the RESOLVED domain through the normal cascade —
                    # no duplicated waterfall, and provenance is stamped.
                    _row2 = {**row, "domain": _res.domain,
                             "name_resolution_status": _res.status,
                             "name_resolution_source": _res.source}
                    result = await _enrich_single_domain(
                        blitz_http, contacts_http, _row2, _res.domain,
                        max_decision_makers, include_generic_emails,
                        domain_semaphore, email_semaphore,
                        force_provider=force_provider,
                        selected_providers=selected_providers,
                        validate_email=validate_email,
                        record_provider_use=record_provider_use,
                        cascade_config=cascade_config,
                        collector=collector,
                        gate_stats=gate_stats,
                        recent_hires_only=recent_hires_only,
                    )
                else:
                    result = [{**row, **_empty_enriched(), "row_status": STATUS_SKIPPED,
                               "no_email_reason": (
                                   "ambiguous_company_name" if _res.status == "ambiguous"
                                   else "name_unresolved"),
                               "name_resolution_status": _res.status,
                               "name_candidates": ";".join(
                                   f"{c.get('name', '')}|{c.get('domain', '')}"
                                   for c in _res.candidates[:5])}]
            else:
                result = [{**row, **_empty_enriched(), "row_status": STATUS_SKIPPED,
                           "no_email_reason": "name_unresolved"}]

        else:
            result = await _enrich_single_domain(
                blitz_http,
                contacts_http,
                row,
                domain,
                max_decision_makers,
                include_generic_emails,
                domain_semaphore,
                email_semaphore,
                force_provider=force_provider,
                selected_providers=selected_providers,
                validate_email=validate_email,
                record_provider_use=record_provider_use,
                cascade_config=cascade_config,
                collector=collector,
                blitz_prepass=blitz_prepass,
                blitz_miss_skip=_miss_armed,
                gate_stats=gate_stats,
                recent_hires_only=recent_hires_only,
            )
            # Phase 1B (2026-07-21): by-company Contacts DB augment (flag-gated,
            # additive, emails preserved). See _merge_by_company_contacts.
            result = await _merge_by_company_contacts(
                contacts_http, result, domain, row, force_provider, source=source, limit=max_decision_makers, cascade_config=cascade_config
            )

        # 2026-11-25 (A1): cross-leg person-location OUTPUT filter. Runs BEFORE
        # the progress callback so event counters match the exported rows
        # (contacts_found == CSV rows — the reconciliation guarantee), and
        # BEFORE company-fallback/phone-bundle so those only decorate rows the
        # user actually keeps. Write-back already happened at
        # provider-response time via the collector; this shapes exports only.
        # A domain whose contacts are ALL filtered out still gets one audit
        # row (row_status=skipped, no_email_reason=location_filtered_out) —
        # one row per input row, nothing silently vanishes.
        if _person_location and result:
            result, _loc_dropped = _filter_rows_by_person_location(result, _person_location)
            if _loc_dropped:
                gate_stats["location_filtered"] = gate_stats.get("location_filtered", 0) + _loc_dropped
                if not result:
                    result = [{**row, **_empty_enriched(), "row_status": STATUS_SKIPPED,
                               "no_email_reason": "location_filtered_out"}]

        # Call progress callback with exception handling
        # This prevents progress callback errors from crashing the entire batch
        try:
            if on_progress:
                # Collect source counts from results
                source_counts: dict[str, int] = {}
                for r in result:
                    src = r.get("dm_email_source", "")
                    if src:
                        provider = _normalize_source(src)
                        source_counts[provider] = source_counts.get(provider, 0) + 1
                emails_found = sum(1 for r in result if r.get("dm_email"))
                # PR-1.2: rows carrying at least one retained catch-all
                # candidate (denominator = this domain's output rows).
                catch_all_rows = sum(1 for r in result if r.get("dm_email_catch_all"))
                progress_event = {
                    "index": idx,
                    "total": total,
                    "domain": domain,
                    "status": result[0].get("row_status", STATUS_ERROR),
                    "contacts_found": len(result),
                    "emails_found": emails_found,
                    "source_counts": source_counts,
                    "title_gate_dropped": gate_stats.get("dropped", 0),
                    "catch_all_retained": catch_all_rows,
                    "location_filtered": gate_stats.get("location_filtered", 0),
                }
                # Handle both sync and async callbacks
                if asyncio.iscoroutinefunction(on_progress):
                    await on_progress(progress_event)
                else:
                    on_progress(progress_event)
        except Exception as prog_err:
            logger.warning("Progress callback failed for domain %s: %s", domain, prog_err)

        # Company/page-level fallback (BetterEnrich Facebook + company
        # email). Runs once per domain; applied to all output rows
        # that lack a person-level email. Mirrors run_pipeline wiring.
        # Skipped entirely in website_only mode (paid provider), and when
        # the request's provider selection omits better_enrich.
        if domain and not website_only:
            row_facebook_url = str(row.get("facebook_url", "") or row.get("facebook", "") or "").strip()
            domain_dedupe = company_fallback.CompanyFallbackDedupe()
            await _apply_company_fallback_to_output_rows(
                blitz_http,
                result,
                domain=domain,
                facebook_url=row_facebook_url,
                dedupe=domain_dedupe,
                record_provider_use=record_provider_use,
                collector=collector,
                selected_providers=selected_providers,
            )

        # Phone bundle (2026-09): rows are final after the fallbacks —
        # attach a Direct Phone for the first (or all, when phone_for_all)
        # email-bearing row with a LinkedIn URL in a US-or-unknown country.
        # Strictly additive: fill-only, exceptions swallowed inside.
        if include_phone and domain and not website_only and _phone_bundle_enabled():
            try:
                await _attach_phone_bundle(
                    blitz_http, result, phone_for_all=phone_for_all
                )
            except Exception as phone_err:  # noqa: BLE001 — additive feature, never fatal
                logger.debug("phone bundle failed for %s: %s", domain, phone_err)

        return result

    async def check_cancelled_and_raise():
        """Check if job was cancelled and raise exception if so."""
        if job_id:
            if cancelled_jobs and job_id in cancelled_jobs:
                logger.info("Job %s cancelled (in-memory set), stopping", job_id)
                raise RuntimeError(f"Job {job_id} was cancelled by user")
            if check_cancelled and check_cancelled(job_id):
                # Check why it was cancelled
                _get_store = get_store_fn or job_store.get_store
                check_store = _get_store()
                job = check_store.get_job(job_id)
                if job:
                    status = job.get("status", "unknown")
                    error = job.get("error", "")
                    if status == "abandoned":
                        logger.info("Job %s found abandoned (server restart), stopping", job_id)
                        raise RuntimeError(f"Job {job_id} was abandoned due to server restart. Please retry.")
                    elif status == "cancelled":
                        logger.info("Job %s found cancelled (by user), stopping", job_id)
                        raise RuntimeError(f"Job {job_id} was cancelled by user")
                    else:
                        logger.info("Job %s cancelled (DB status=%s), stopping", job_id, status)
                        raise RuntimeError(f"Job {job_id} was cancelled (status: {status})")

    async def _flush_incremental_batch(
        batch_rows: list[OutputRow],
        done_indices: list[int],
        done_domains: Optional[list[str]] = None,
    ) -> None:
        """Persist one completed batch durably: attach input cols -> flush CSV ->
        checkpoint succeeded indices AND domains -> drain contacts to the DB/outbox.

        Ordering is load-bearing: the CSV is flushed+fsync'd BEFORE the checkpoint
        is written, so the checkpoint set is always a subset of rows on disk
        (resume never skips a row that isn't already in the partial CSV). Contacts
        are drained last; any transient failure parks in the durable outbox.
        No-op when incremental writing is off (csv_writer is None).

        ``done_domains`` are the dedupe-keyed domains of the same succeeded rows
        (domain-keyed checkpoints — see identifier_utils.domain_checkpoint_key).
        Rows with no usable domain key contribute nothing (their index checkpoint
        still covers them within this job's own resume).
        """
        if not batch_rows or csv_writer is None or csv_file is None:
            return
        # (1) attach input_* visibility columns (previously done post-run in the runner)
        try:
            for _r in batch_rows:
                _payload = identifier_utils.build_row_identifier_payload(
                    _r,
                    domain_col=domain_col, name_col=name_col,
                    first_name_col=first_name_col, last_name_col=last_name_col,
                    linkedin_url_col=linkedin_url_col, phone_col=phone_col,
                    company_name_col=company_name_col, existing_email_col=existing_email_col,
                )
                identifier_utils.attach_input_columns(_r, _payload)
        except Exception as id_err:
            logger.warning("Job %s: attach_input_columns failed for a batch: %s", job_id, id_err)
        # (2) flush rows to the incremental CSV under the write lock, then fsync
        try:
            async with write_lock:
                for _r in batch_rows:
                    csv_writer.writerow(_r)
                csv_file.flush()
                await asyncio.to_thread(os.fsync, csv_file.fileno())
        except Exception as werr:
            logger.error("Job %s: incremental CSV flush failed: %s", job_id, werr)
            return  # do not checkpoint rows that did not land on disk
        # (3) checkpoint the succeeded input indices + domains (after the file is durable)
        if done_indices and job_id:
            try:
                _ck_store = (get_store_fn or job_store.get_store)()
                _ck_store.write_checkpoints_batch(job_id, done_indices)
                if done_domains:
                    _ck_store.write_domain_checkpoints_batch(job_id, done_domains)
            except Exception as ck_err:
                logger.warning("Job %s: checkpoint write failed: %s", job_id, ck_err)
        # (4) drain this batch's captured contacts to the Contacts DB (incremental
        # write-back). Idempotent (email-keyed upsert); transient failures park in
        # contacts_write_outbox, drained every 60s by retry_outbox_loop.
        try:
            if collector is not None:
                from . import contacts_writer
                if contacts_writer.is_v2_enabled():
                    _payloads = collector.to_payloads()
                    if _payloads:
                        await contacts_writer.write_enrichment_result_batch(_payloads, job_id=job_id)
                    collector._payloads.clear()
        except Exception as drain_err:
            logger.warning("Job %s: per-batch contacts drain failed (rows remain safe in CSV + outbox): %s", job_id, drain_err)

    # Process in batches to allow cancellation between batches
    BATCH_SIZE = 50  # Process 50 rows at a time
    all_output = []

    # Track row-level failures so we can surface them when the job produces
    # zero output. Without this, asyncio.gather(return_exceptions=True)
    # silently swallows per-row exceptions and the job finishes as "done"
    # with an empty CSV — exactly the 2026-07-12..13 outage pattern.
    first_row_exception: Optional[Exception] = None
    row_exception_count = 0

    # Phase 3 (2026-07-22): when the incremental-persistence flag is on, a
    # mid-run cancellation RETURNS the partial output instead of raising — so
    # the caller (_run_domain_enrich_job) can persist it (CSV + collector
    # drain) rather than losing every row found so far. Default off = the
    # legacy raise-and-lose behavior, so no regression until enabled.
    _persist_flag_on = return_partial_on_cancel or os.getenv("ENABLE_INCREMENTAL_PERSISTENCE", "").strip().lower() in ("1", "true", "yes")
    _stopped_mid_run = False

    try:
        for batch_start in range(0, total, BATCH_SIZE):
            # Check cancellation at start of each batch
            if _persist_flag_on:
                try:
                    await check_cancelled_and_raise()
                except RuntimeError:
                    logger.info("Job %s cancelled before batch %d — returning %d partial rows", job_id, batch_start, len(all_output))
                    _stopped_mid_run = True
                    break
            else:
                await check_cancelled_and_raise()

            batch_end = min(batch_start + BATCH_SIZE, total)
            batch_rows = rows[batch_start:batch_end]

            # Process batch concurrently
            tasks = [process_row(batch_start + i, row) for i, row in enumerate(batch_rows)]
            batch_results = await asyncio.gather(*tasks, return_exceptions=True)

            # Collect batch results + track which input indices succeeded (for checkpointing)
            batch_new: list[OutputRow] = []
            done_indices: list[int] = []
            done_domains: list[str] = []
            for i, result in enumerate(batch_results):
                if isinstance(result, Exception):
                    # Check if it's a cancellation error - if so, stop immediately
                    if "was cancelled" in str(result):
                        logger.info("Job %s cancellation raised, stopping batch processing", job_id)
                        if _persist_flag_on:
                            _stopped_mid_run = True
                            break
                        raise result
                    logger.error("Row processing failed: %s", result)
                    row_exception_count += 1
                    if first_row_exception is None:
                        first_row_exception = result
                else:
                    all_output.extend(result)
                    batch_new.extend(result)
                    done_indices.append(batch_start + i)
                    # Domain checkpoints are only meaningful when domains are
                    # UNIQUE per row (dedupe on). With dedupe off, domain twins
                    # must each be processed — checkpointing twin #1's domain
                    # would make a later resume silently drop twin #2 (C1).
                    # Index checkpoints still cover every row either way.
                    if dedupe_on:
                        _dom = identifier_utils.domain_checkpoint_key(
                            batch_rows[i].get(domain_col, ""), normalize_domains
                        )
                        if _dom:
                            done_domains.append(_dom)

            # SEG pre-pass: classify this batch's domains BEFORE the flush
            # (never inside it — the flush -> fsync -> checkpoint -> drain
            # ordering is load-bearing). One classify call per batch.
            # Unconditional on batch_new so the non-incremental final CSV
            # (pandas path in the runner) carries values too.
            if batch_new:
                await _attach_seg_columns(batch_new, domain_col=domain_col)

            # Durable snapshot for this batch (incremental persistence). Gated by
            # write_incremental so legacy callers (write_incremental=False) are unchanged.
            if write_incremental and batch_new:
                await _flush_incremental_batch(batch_new, done_indices, done_domains)

            if _stopped_mid_run:
                break
    finally:
        # Close the incremental CSV writer if open (both normal + cancel paths reach here).
        if csv_file:
            try:
                csv_file.close()
            except Exception:
                pass

    await blitz_http.aclose()
    await contacts_http.aclose()

    # Phase 3: cancelled mid-run -> return partial output so the caller persists it.
    if _stopped_mid_run:
        logger.info("Job %s stopped mid-run — returning %d partial output rows", job_id, len(all_output))
        return all_output

    # If every single row failed, surface the exception so the caller marks
    # the job as failed rather than "done with 0 rows". This is the safety
    # net that would have caught the 2026-07-11 linkedin_url_col regression
    # at the first failing job instead of letting 22 jobs silently fail.
    if total > 0 and len(all_output) == 0 and first_row_exception is not None:
        raise RuntimeError(
            f"All {row_exception_count}/{total} rows failed. "
            f"First error: {type(first_row_exception).__name__}: {first_row_exception}"
        )

    return all_output


# =============================================================================
# Flow 2: Search Criteria → Companies → Enrich
# =============================================================================

async def search_companies(
    blitz_http: httpx.AsyncClient,
    *,
    name: Optional[str] = None,
    industry: Optional[list[str]] = None,
    employee_range: Optional[list[str]] = None,
    company_type: Optional[list[str]] = None,
    country_code: Optional[str] = None,
    limit: int = 100,
    offset: int = 0,
) -> dict[str, Any]:
    """
    Search for companies using Blitz Company Search.

    Returns: {count, total, results: [...]}
    """
    return await blitz_client.company_search(
        blitz_http,
        name=name,
        industry=industry,
        employee_range=employee_range,
        company_type=company_type,
        country_code=country_code,
        limit=limit,
        offset=offset,
    )


async def search_employees(
    blitz_http: httpx.AsyncClient,
    *,
    company_linkedin_url: Optional[str] = None,
    company_name: Optional[str] = None,
    domain: Optional[str] = None,
    job_levels: Optional[list[str]] = None,
    job_functions: Optional[list[str]] = None,
    keywords: Optional[str] = None,
    country_code: Optional[str] = None,
    limit: int = 100,
) -> dict[str, Any]:
    """
    Search for employees using Blitz Employee Finder.

    Returns: {count, results: [...]}
    """
    return await blitz_client.employee_finder(
        blitz_http,
        company_linkedin_url=company_linkedin_url,
        company_name=company_name,
        domain=domain,
        job_levels=job_levels,
        job_functions=job_functions,
        keywords=keywords,
        country_code=country_code,
        limit=limit,
    )


# =============================================================================
# Flow 3: LinkedIn URLs → Full Enrichment
# =============================================================================

def _apply_getleads_dm_overlay(row: OutputRow, getleads_result: dict[str, Any]) -> None:
    """
    Overlay the GetLeads DM attributes onto an output row (mirrors the
    ``_build_person_row`` overlay contract — only non-empty values, never
    blanks an existing field; company_* columns are fill-only).
    """
    getleads_dm = _getleads_dm_snapshot(getleads_result)
    for col, src in (
        ("dm_title", "title"),
        ("dm_headline", "headline"),
        ("dm_location_city", "city"),
        ("dm_location_country", "country"),
        ("dm_phone", "phone"),
        ("dm_job_level", "job_level"),
        ("dm_job_function", "job_function"),
    ):
        _dm_v = getleads_dm.get(src)
        if isinstance(_dm_v, str) and _dm_v.strip():
            row[col] = _dm_v.strip()
    for col, src, fill_only in (
        ("company_revenue", "revenue", True),
        ("company_employee_count", "employee_count", True),
        ("dm_email_last_verified_at", "email_last_verified_at", False),
        ("dm_linkedin_connections", "linkedin_connections", False),
    ):
        _dm_v = getleads_dm.get(src)
        if not (isinstance(_dm_v, str) and _dm_v.strip()):
            continue
        if fill_only and row.get(col):
            continue
        row[col] = _dm_v.strip()


async def _enrich_single_linkedin(
    blitz_http: httpx.AsyncClient,
    contacts_http: httpx.AsyncClient,
    base_row: dict[str, Any],
    linkedin_url: str,
    include_company: bool = True,
    semaphore: asyncio.Semaphore = None,
    record_provider_use: Optional[Callable[[str], None]] = None,
    pre_resolved_getleads_linkedin: Optional[dict[str, Any]] = None,
    allow_getleads_single: bool = False,
    force_provider: Optional[str] = None,
    selected_providers: Optional[list[str]] = None,
) -> OutputRow:
    """
    Enrich a single LinkedIn URL with person + company details.

    Cascade (2026-10-14): Contacts DB (free) -> QuickEnrich
    (employee-search by linkedin_url) -> GetLeads from-linkedin (paid, only
    needs the URL) -> Blitz (demoted for FUP relief) -> MoltSets
    (linkedin_to_best_email, terminal tier). An EMAILLESS Contacts
    DB hit keeps its free identity fields on the row and falls through to
    the paid tiers (G17) — only a hit with an email returns there; if every
    tier then misses, the row keeps its contacts identity + no_contacts
    status instead of not_found.

    Args:
        record_provider_use: Optional callback invoked with each provider that is
            actually queried (``"contacts_db"``, ``"quickenrich"``,
            ``"getleads"``, ``"blitz"``) so the job's ``used_providers``
            tally stays accurate.
        pre_resolved_getleads_linkedin: Optional batch pre-pass result for
            THIS URL (from ``find_emails_by_linkedin_batch``). When present
            the single GetLeads call is never made (a batch already answered).
        allow_getleads_single: When True (batch pre-pass did NOT run for this
            URL), a GetLeads miss in the pre-resolved data — or no pre-resolved
            data — falls back to a single ``find_email_by_linkedin`` call.
        force_provider: Optional request-time restrictor — when set, only the
            paid tiers matching it run (same contract as /enrich). contacts_db
            below is deliberately exempt: the free tier feeds the G17
            emailless fall-through row semantics.
        selected_providers: Optional allowlist — only listed paid tiers run;
            contacts_db is always allowed (module-wide convention).

    Returns single output row.
    """
    if not semaphore:
        semaphore = asyncio.Semaphore(LINKEDIN_CONCURRENCY)

    row = {**base_row, **_empty_enriched()}

    async with semaphore:
        # Step 1: Try Contacts DB first (FREE). contacts_db is the mandatory
        # free tier: exempt from force_provider (the free identity hit feeds
        # the G17 emailless fall-through row semantics) and always allowed
        # under a selected_providers allowlist — this gate only honors the
        # allowlist + global kill switch, never the force pin.
        contacts_data = None
        if not _should_skip_provider("contacts_db", None, selected_providers):
            if record_provider_use:
                record_provider_use("contacts_db")
            try:
                contacts_data = await contacts_client.person_by_linkedin(contacts_http, linkedin_url)
            except Exception as e:
                logger.debug("Contacts DB lookup failed: %s", e)

        if contacts_data:
            # Use Contacts DB data
            row["dm_full_name"] = contacts_data.get("full_name", "")
            row["dm_first_name"] = contacts_data.get("first_name", "")
            row["dm_last_name"] = contacts_data.get("last_name", "")
            row["dm_title"] = contacts_data.get("title", "")
            row["dm_headline"] = contacts_data.get("headline", "")
            row["dm_linkedin_url"] = linkedin_url
            row["dm_email"] = contacts_client.extract_email_from_contacts_response(contacts_data) or ""
            row["dm_phone"] = contacts_data.get("phone", "")
            row["dm_email_source"] = SOURCE_CONTACTS_DB_LINKEDIN
            row["dm_email_verified"] = "no"  # Contacts DB emails are not verified

            if include_company:
                row["company_name"] = contacts_data.get("company_name", "")
                row["company_linkedin_url"] = contacts_data.get("company_linkedin_url", "")

            # G17 (2026-10-10): an EMAILLESS contacts_db hit used to return
            # here, truncating the whole cascade — quickenrich/getleads/blitz
            # never fired for a contact record without an email. Only a hit
            # WITH an email returns; an identity-only hit keeps its free
            # fields on the row and falls through (the tail preserves the
            # no_contacts status when every later tier misses).
            if row["dm_email"]:
                row["row_status"] = STATUS_ENRICHED
                return row
            row["row_status"] = STATUS_NO_CONTACTS

        # Step 2: QuickEnrich person email by LinkedIn URL (employee-search;
        # 2026-10-10 provider add — sits between the free contacts_db tier
        # and the other paid tiers). Hit emails carry
        # email_verification_date: a dated email counts as verified.
        if linkedin_url and not _should_skip_provider(
            "quickenrich", force_provider, selected_providers
        ):
            if record_provider_use:
                record_provider_use("quickenrich")
            try:
                qe_result = await quickenrich_client.find_person_email(
                    blitz_http, linkedin_url=linkedin_url,
                )
                if _is_provider_error(qe_result):
                    logger.warning(
                        "QuickEnrich find_person_email provider error: %s",
                        getattr(qe_result, "message", ""),
                    )
                elif qe_result and qe_result.get("found") and qe_result.get("email"):
                    row["dm_linkedin_url"] = linkedin_url
                    row["dm_email"] = qe_result["email"]
                    row["dm_email_verified"] = (
                        "yes" if qe_result.get("email_verification_date") else "unknown"
                    )
                    row["dm_email_source"] = SOURCE_QUICKENRICH
                    # Employee-search returns the full EmployeeRecord — fill
                    # identity/company only where the free tier didn't.
                    row["dm_first_name"] = qe_result.get("first_name", "") or row["dm_first_name"]
                    row["dm_last_name"] = qe_result.get("last_name", "") or row["dm_last_name"]
                    row["dm_full_name"] = qe_result.get("full_name", "") or row["dm_full_name"]
                    row["dm_title"] = qe_result.get("title", "") or row["dm_title"]
                    if include_company:
                        row["company_name"] = qe_result.get("company_name", "") or row["company_name"]
                    row["row_status"] = STATUS_ENRICHED
                    return row
            except Exception as e:
                logger.debug("QuickEnrich lookup failed: %s", e)

        # Step 2.5: LeadOcean work email + personal fallback (tier 4,
        # 2026-11-06 — after QuickEnrich, before GetLeads; 82% measured
        # yield on QE misses). Client-side guards make a spent daily window
        # and known misses zero-latency skips.
        if linkedin_url and not _should_skip_provider(
            "leadocean", force_provider, selected_providers
        ):
            if record_provider_use:
                record_provider_use("leadocean")
            try:
                lo_result = await leadocean_client.find_person_email(
                    blitz_http, linkedin_url=linkedin_url,
                )
                if _is_provider_error(lo_result):
                    logger.warning(
                        "LeadOcean provider error: %s", getattr(lo_result, "message", "")
                    )
                elif lo_result and lo_result.get("email"):
                    row["dm_linkedin_url"] = linkedin_url
                    row["dm_email"] = lo_result["email"]
                    row["dm_email_verified"] = lo_result.get("verified_hint") or "unknown"
                    row["dm_email_source"] = SOURCE_LEADOCEAN
                    row["row_status"] = STATUS_ENRICHED
                    return row
            except Exception as e:
                logger.debug("LeadOcean lookup failed: %s", e)

        # Step 3: GetLeads from-linkedin fallback (PAID). Reached when
        # Contacts DB and QuickEnrich both missed (G17: also on an emailless
        # contacts_db hit). Prefers the batch pre-pass result for this URL;
        # the single call only runs when the pre-pass did not cover this URL
        # (allow_getleads_single=True). Gated on the request restrictors —
        # a restricted getleads skips BOTH the pre-resolved consumption and
        # the single call (the runner-side pre-pass is gated identically).
        gl_result: Optional[dict[str, Any]] = None
        if not _should_skip_provider("getleads", force_provider, selected_providers):
            if pre_resolved_getleads_linkedin is not None:
                if pre_resolved_getleads_linkedin.get("email"):
                    gl_result = pre_resolved_getleads_linkedin
            elif allow_getleads_single:
                if record_provider_use:
                    record_provider_use("getleads")
                try:
                    gl_result = await getleads_client.find_email_by_linkedin(
                        blitz_http, linkedin_url
                    )
                except Exception as e:
                    logger.debug("GetLeads find_email_by_linkedin failed: %s", e)

        if gl_result and gl_result.get("email"):
            row["dm_linkedin_url"] = (
                gl_result.get("linkedin_url") or linkedin_url
            )
            row["dm_first_name"] = gl_result.get("first_name", "") or row["dm_first_name"]
            row["dm_last_name"] = gl_result.get("last_name", "") or row["dm_last_name"]
            row["dm_full_name"] = gl_result.get("person_full_name", "") or row["dm_full_name"]
            row["dm_email"] = gl_result["email"]
            row["dm_email_source"] = SOURCE_GETLEADS
            vs = gl_result.get("verification_status")
            row["dm_email_verified"] = "yes" if vs == "Valid" else "unknown"
            if include_company:
                row["company_name"] = gl_result.get("company_name", "") or row["company_name"]
                row["company_industry"] = gl_result.get("company_industry", "") or row["company_industry"]
            _apply_getleads_dm_overlay(row, gl_result)
            row["row_status"] = STATUS_ENRICHED
            return row

        # Step 4: Fallback to Blitz API (PAID) — demoted to last (2026-10-10
        # reorder, FUP relief).
        # /v2/enrichment/email returns a FLAT shape {found, email, all_emails}
        # (no "person" object) — same endpoint as blitz_client.find_work_email.
        # The old code read result["person"], which never exists, so every Blitz
        # email was silently dropped (2026-07-15 zero-email bug).
        if not _should_skip_provider("blitz", force_provider, selected_providers):
            if record_provider_use:
                record_provider_use("blitz")
            try:
                result = await blitz_client.person_enrich_by_linkedin(blitz_http, linkedin_url, include_phone=True)
                if result.get("found") and result.get("email"):
                    all_emails = result.get("all_emails") or []
                    verified = "yes" if (all_emails and all_emails[0].get("verified")) else "unknown"
                    row["dm_linkedin_url"] = linkedin_url
                    row["dm_email"] = result.get("email", "")
                    row["dm_email_verified"] = verified
                    row["dm_email_source"] = SOURCE_BLITZ_LINKEDIN
                    # Summer-followup (2026-10-15): SEG-vocabulary MX provider
                    # label from the raw records Blitz now returns.
                    row["dm_mx_provider"] = result.get("mx_provider", "")
                    # email-only endpoint: name/title/company are not returned here
                    row["row_status"] = STATUS_ENRICHED
                    return row
            except Exception as e:
                logger.debug("Blitz person enrich failed: %s", e)

        # Step 5: MoltSets best email by LinkedIn URL (2026-10-14 add —
        # terminal tier of the LinkedIn arm). linkedin_to_best_email is
        # MoltSets' highest-coverage endpoint (personal-email fallback
        # included in the plan). Client-side guards make an exhausted
        # fair-use window a zero-latency skip.
        if not _should_skip_provider("moltsets", force_provider, selected_providers):
            if record_provider_use:
                record_provider_use("moltsets")
            try:
                mo_result = await moltsets_client.find_person_email(
                    blitz_http, linkedin_url=linkedin_url,
                )
                if _is_provider_error(mo_result):
                    logger.warning(
                        "MoltSets provider error: %s", getattr(mo_result, "message", "")
                    )
                elif mo_result and mo_result.get("email"):
                    row["dm_linkedin_url"] = linkedin_url
                    row["dm_email"] = mo_result["email"]
                    row["dm_email_verified"] = mo_result.get("verified_hint") or "unknown"
                    row["dm_email_source"] = SOURCE_MOLTSETS
                    row["dm_first_name"] = mo_result.get("first_name", "") or row["dm_first_name"]
                    row["dm_last_name"] = mo_result.get("last_name", "") or row["dm_last_name"]
                    row["dm_full_name"] = mo_result.get("full_name", "") or row["dm_full_name"]
                    row["row_status"] = STATUS_ENRICHED
                    return row
            except Exception as e:
                logger.debug("MoltSets lookup failed: %s", e)

    # Not found anywhere. An emailless contacts_db identity hit (G17) keeps
    # its no_contacts status + free identity fields instead of not_found.
    row["dm_linkedin_url"] = linkedin_url
    if row.get("row_status") != STATUS_NO_CONTACTS:
        row["row_status"] = STATUS_NOT_FOUND
    return row


async def _getleads_linkedin_prepass(
    blitz_http: httpx.AsyncClient,
    linkedin_urls: list[str],
    record_provider_use: Optional[Callable[[str], None]] = None,
) -> dict[str, dict[str, Any]]:
    """
    GetLeads from-linkedin batch pre-pass for the LinkedIn CSV flows.

    Resolves every URL in chunks of 100 (internal to the client) with a
    single batch call per chunk and returns a map keyed by BOTH the exact
    input URL string and its lowercase form. Only email-truthy entries are
    kept — a URL absent from the map was a batch MISS and callers must NOT
    refire a single call for it (the batch already asked GetLeads).

    Gating (caller's job): provider enabled + not force_provider-restricted
    + >=2 URLs. On ANY failure (exception, all-chunks fail, 402) this
    returns {} — and callers treat the pre-pass as HAVING RUN, so the
    GetLeads fallback is silently skipped for the whole job. That is the
    deliberate conservative behaviour: firing N per-URL singles through the
    shared ~95 RPM limiter would serialize an entire CSV flow behind the
    account limit. The next provider in the cascade still runs normally.
    """
    pre_resolved: dict[str, dict[str, Any]] = {}
    if len(linkedin_urls) < 2:
        return pre_resolved

    if record_provider_use:
        try:
            record_provider_use("getleads")
        except Exception:
            pass

    try:
        batch_results = await getleads_client.find_emails_by_linkedin_batch(
            blitz_http, linkedin_urls
        )
    except Exception as gl_exc:
        logger.warning(
            "GetLeads LinkedIn batch pre-pass failed: %s — GetLeads fallback "
            "skipped for this job (conservative; no per-URL singles)",
            gl_exc,
        )
        return {}

    for url, result in zip(linkedin_urls, batch_results):
        if isinstance(result, dict) and result.get("email"):
            pre_resolved[url] = result
            pre_resolved[url.lower()] = result
    logger.info(
        "GetLeads LinkedIn batch pre-pass: %d/%d pre-resolved",
        len(pre_resolved) // 2 if pre_resolved else 0,
        len(linkedin_urls),
    )
    return pre_resolved


async def run_linkedin_enrichment(
    rows: list[dict[str, Any]],
    linkedin_col: str,
    on_progress: Callable[[dict[str, Any]], None] = None,
    validate_email: bool = True,
    record_provider_use: Optional[Callable[[str], None]] = None,
    # --- Cancellation (mirrors run_domain_enrichment) ---
    cancelled_jobs: Optional[set[str]] = None,
    check_cancelled: Optional[Callable[[str], bool]] = None,
    job_id: Optional[str] = None,
    # --- Incremental persistence (mirrors run_domain_enrichment; Flow 3) ---
    output_path: Optional[Path] = None,
    write_incremental: bool = False,
    phone_col: Optional[str] = None,
    company_name_col: Optional[str] = None,
    existing_email_col: Optional[str] = None,
    prepend_rows: Optional[list[dict]] = None,  # resume: carried-over partial rows (written first, NOT checkpointed)
    return_partial_on_cancel: bool = False,  # Flow 3 runner: cancel returns partial (no raise) so the writer closes cleanly
    force_provider: Optional[str] = None,
    selected_providers: Optional[list[str]] = None,
) -> list[OutputRow]:
    """
    Main entry point for Flow 3: LinkedIn URLs → Full Enrichment

    Args:
        rows: List of input rows from CSV
        linkedin_col: Column name containing LinkedIn URL
        on_progress: Callback for progress updates
        validate_email: If True, verify emails with mailtester (currently
            unused by ``_enrich_single_linkedin`` but kept for parity with
            other entry points).
        record_provider_use: Optional callback invoked with a provider name
            when that provider is queried. Used for usage telemetry.
        cancelled_jobs: Optional set of cancelled job IDs (in-memory fast check).
        check_cancelled: Optional DB-backed cancellation probe.
        job_id: Job ID for cancellation tracking + checkpointing.
        output_path: When ``write_incremental`` is set, destination Path for the
            live-flushed CSV.
        write_incremental: Flush each completed batch to ``output_path`` so a
            running job is live-downloadable and crash/cancel-safe.
        phone_col/company_name_col/existing_email_col: Optional identifier
            columns forwarded to ``attach_input_columns`` for visibility.
        prepend_rows: Resume seed — written after the header, not checkpointed.
        return_partial_on_cancel: When True, a mid-run cancel returns whatever
            completed (no raise) so the caller can mark the job 'partial'.
        force_provider: Optional request-time restrictor threaded into
            ``_enrich_single_linkedin`` paid-tier gates and the GetLeads
            pre-pass gate (None = unrestricted, today's Flow-3 default).
        selected_providers: Optional allowlist, same threading.

    Returns:
        List of enriched output rows
    """
    semaphore = asyncio.Semaphore(LINKEDIN_CONCURRENCY)

    blitz_http = httpx.AsyncClient()
    contacts_http = httpx.AsyncClient()

    all_output: list[OutputRow] = []
    total = len(rows)

    # GetLeads from-linkedin batch pre-pass (Flow 3): resolve every valid
    # personal URL in ONE batch call per 100 so the per-URL cascade (Step 3
    # in _enrich_single_linkedin) never fires N singles. Gated on provider
    # enabled + >=2 URLs; on failure the map stays empty and each URL gets
    # a single call instead (allow_getleads_single below). The contacts_db ->
    # quickenrich -> GetLeads -> Blitz cascade order (2026-10-10) is untouched
    # — the pre-pass only replaces the GetLeads SINGLE call, never the
    # earlier or later steps.
    pre_resolved_gl_by_url: dict[str, dict[str, Any]] = {}
    _gl_urls: list[str] = []
    for row in rows:
        _u = str(row.get(linkedin_col, "") or "").strip()
        if _u and "linkedin.com" in _u:
            _gl_urls.append(_u)
    if (
        len(_gl_urls) >= 2
        and not _should_skip_provider("getleads", force_provider, selected_providers)
    ):
        pre_resolved_gl_by_url = await _getleads_linkedin_prepass(
            blitz_http, list(dict.fromkeys(_gl_urls)), record_provider_use
        )
        _gl_prepass_ran = True
    else:
        _gl_prepass_ran = False

    # --- Incremental CSV writer (mirrors run_domain_enrichment's proven pattern) ---
    # When write_incremental is on, the output CSV is flushed batch-by-batch so a
    # running job is live-downloadable and a crash/cancel never loses completed rows.
    write_lock = asyncio.Lock()
    csv_file = None
    csv_writer = None
    if write_incremental and output_path and rows:
        try:
            output_path.parent.mkdir(parents=True, exist_ok=True)
            _first_keys = list(rows[0].keys())
            all_columns = _first_keys + [c for c in ENRICHED_COLUMNS if c not in _first_keys]
            # Always a fresh file for this job_id (resume creates a NEW job_id, so
            # the file is new). Carried-over partial rows (resume) are written right
            # after the header, before the first batch.
            csv_file = open(output_path, "w", newline="", encoding="utf-8")
            csv_writer = csv.DictWriter(csv_file, fieldnames=all_columns, extrasaction="ignore")
            csv_writer.writeheader()
            csv_file.flush()
            if prepend_rows:
                async with write_lock:
                    for _r in prepend_rows:
                        csv_writer.writerow(_r)
                    csv_file.flush()
                    await asyncio.to_thread(os.fsync, csv_file.fileno())
                logger.info("Job %s: incremental writer seeded with %d carried-over partial rows (resume)", job_id, len(prepend_rows))
        except Exception as inc_err:
            logger.error("Job %s: incremental writer init failed (%s); falling back to end-only write", job_id, inc_err)
            if csv_file:
                try:
                    csv_file.close()
                except Exception:
                    pass
            csv_file = None
            csv_writer = None

    async def process_row(idx: int, row: dict[str, Any]) -> OutputRow:
        linkedin_url = str(row.get(linkedin_col, "")).strip()

        if not linkedin_url or "linkedin.com" not in linkedin_url:
            result = {**row, **_empty_enriched(), "row_status": STATUS_SKIPPED}
        else:
            # GetLeads pre-pass result for this URL (None when the pre-pass
            # did not run at all — then a single call is allowed). When the
            # pre-pass ran, the map always has an entry (hit or empty-miss
            # shape), so a miss is NEVER re-fired as a single.
            _pre_gl: Optional[dict[str, Any]] = None
            if pre_resolved_gl_by_url:
                _pre_gl = pre_resolved_gl_by_url.get(linkedin_url)
                if _pre_gl is None and linkedin_url.lower() != linkedin_url:
                    _pre_gl = pre_resolved_gl_by_url.get(linkedin_url.lower())
            elif not _gl_prepass_ran:
                _pre_gl = None
            result = await _enrich_single_linkedin(
                blitz_http,
                contacts_http,
                row,
                linkedin_url,
                True,
                semaphore,
                record_provider_use=record_provider_use,
                pre_resolved_getleads_linkedin=_pre_gl,
                allow_getleads_single=not _gl_prepass_ran,
                force_provider=force_provider,
                selected_providers=selected_providers,
            )

        if on_progress:
            # Collect source counts from result
            source_counts: dict[str, int] = {}
            source = result.get("dm_email_source", "")
            if source:
                provider = _normalize_source(source)
                source_counts[provider] = 1
            on_progress({
                "index": idx,
                "total": total,
                "linkedin_url": linkedin_url,
                "status": result.get("row_status", STATUS_ERROR),
                "email_found": bool(result.get("dm_email")),
                "source_counts": source_counts,
            })

        # Company/page-level fallback for LinkedIn-only flows. The
        # person's domain is the input; if no person email was found
        # and the row carries a facebook_url, attempt the page-level
        # fallback.
        row_facebook_url = str(row.get("facebook_url", "") or row.get("facebook", "") or "").strip()
        if not result.get("dm_email"):
            row_domain = identifier_utils.normalize_domain(
                str(row.get("domain", "") or row.get("company_domain", "") or "")
            )
            if row_domain or row_facebook_url:
                li_dedupe = company_fallback.CompanyFallbackDedupe()
                await _apply_company_fallback_to_output_rows(
                    blitz_http,
                    [result],
                    domain=row_domain,
                    facebook_url=row_facebook_url,
                    dedupe=li_dedupe,
                    record_provider_use=record_provider_use,
                    source_path_prefix=result.get("source_path", ""),
                    collector=None,  # run_linkedin_enrichment has no collector param yet
                )

        return result

    async def check_cancelled_and_raise():
        """Check if job was cancelled and raise exception if so (mirrors run_domain_enrichment)."""
        if job_id:
            if cancelled_jobs and job_id in cancelled_jobs:
                logger.info("Job %s cancelled (in-memory set), stopping", job_id)
                raise RuntimeError(f"Job {job_id} was cancelled by user")
            if check_cancelled and check_cancelled(job_id):
                check_store = job_store.get_store()
                job = check_store.get_job(job_id)
                if job:
                    status = job.get("status", "unknown")
                    if status == "abandoned":
                        logger.info("Job %s found abandoned (server restart), stopping", job_id)
                        raise RuntimeError(f"Job {job_id} was abandoned due to server restart. Please retry.")
                    elif status == "cancelled":
                        logger.info("Job %s found cancelled (by user), stopping", job_id)
                        raise RuntimeError(f"Job {job_id} was cancelled by user")
                    else:
                        logger.info("Job %s cancelled (DB status=%s), stopping", job_id, status)
                        raise RuntimeError(f"Job {job_id} was cancelled (status: {status})")

    async def _flush_incremental_batch(batch_rows: list[OutputRow], done_indices: list[int]) -> None:
        """Persist one completed batch durably: attach input cols -> flush CSV ->
        checkpoint succeeded indices.

        No-op when incremental writing is off (csv_writer is None). Mirrors
        run_domain_enrichment._flush_incremental_batch, minus the collector
        drain (this entry point has no ``collector`` param — contacts write-back
        for the legacy LinkedIn flow happens end-of-run via _run_background_sync
        in the caller, unchanged).
        """
        if not batch_rows or csv_writer is None or csv_file is None:
            return
        # (1) attach input_* visibility columns
        try:
            for _r in batch_rows:
                _payload = identifier_utils.build_row_identifier_payload(
                    _r,
                    linkedin_url_col=linkedin_col,
                    phone_col=phone_col,
                    company_name_col=company_name_col,
                    existing_email_col=existing_email_col,
                )
                identifier_utils.attach_input_columns(_r, _payload)
        except Exception as id_err:
            logger.warning("Job %s: attach_input_columns failed for a batch: %s", job_id, id_err)
        # (2) flush rows to the incremental CSV under the write lock, then fsync
        try:
            async with write_lock:
                for _r in batch_rows:
                    csv_writer.writerow(_r)
                csv_file.flush()
                await asyncio.to_thread(os.fsync, csv_file.fileno())
        except Exception as werr:
            logger.error("Job %s: incremental CSV flush failed: %s", job_id, werr)
            return  # do not checkpoint rows that did not land on disk
        # (3) checkpoint the succeeded input indices (after the file is durable)
        if done_indices and job_id:
            try:
                _ck_store = job_store.get_store()
                _ck_store.write_checkpoints_batch(job_id, done_indices)
            except Exception as ck_err:
                logger.warning("Job %s: checkpoint write failed: %s", job_id, ck_err)

    # Process in batches (mirrors run_domain_enrichment) so cancellation +
    # incremental persistence can happen between batches. Legacy callers
    # (no write_incremental / job_id) get the same all-at-once semantics; the
    # gather is simply split into BATCH_SIZE chunks whose results are
    # concatenated identically.
    BATCH_SIZE = 50
    # Phase 3 (2026-07-24): when the incremental-persistence flag is on, a
    # mid-run cancellation RETURNS the partial output instead of raising — so
    # the caller (_run_linkedin_job) can persist it (CSV already flushed)
    # rather than losing every row found so far. Default off = the legacy
    # raise-and-lose behavior, so no regression until enabled.
    _persist_flag_on = return_partial_on_cancel or os.getenv("ENABLE_INCREMENTAL_PERSISTENCE", "").strip().lower() in ("1", "true", "yes")
    _stopped_mid_run = False

    try:
        for batch_start in range(0, total, BATCH_SIZE):
            # Check cancellation at start of each batch
            if _persist_flag_on:
                try:
                    await check_cancelled_and_raise()
                except RuntimeError:
                    logger.info("Job %s cancelled before batch %d — returning %d partial rows", job_id, batch_start, len(all_output))
                    _stopped_mid_run = True
                    break
            else:
                await check_cancelled_and_raise()

            batch_end = min(batch_start + BATCH_SIZE, total)
            batch_rows = rows[batch_start:batch_end]

            tasks = [process_row(batch_start + i, row) for i, row in enumerate(batch_rows)]
            batch_results = await asyncio.gather(*tasks, return_exceptions=True)

            batch_new: list[OutputRow] = []
            done_indices: list[int] = []
            for i, result in enumerate(batch_results):
                if isinstance(result, Exception):
                    if "was cancelled" in str(result):
                        logger.info("Job %s cancellation raised, stopping batch processing", job_id)
                        if _persist_flag_on:
                            _stopped_mid_run = True
                            break
                        raise result
                    logger.error("Row processing failed: %s", result)
                else:
                    all_output.append(result)
                    batch_new.append(result)
                    done_indices.append(batch_start + i)

            # SEG pre-pass: classify this batch's domains BEFORE the flush
            # (never inside it — the flush ordering is load-bearing). Rows
            # without a domain column get blank seg columns. Unconditional on
            # batch_new so the non-incremental final CSV carries values too.
            if batch_new:
                await _attach_seg_columns(batch_new)

            # Durable snapshot for this batch (incremental persistence). Gated by
            # write_incremental so legacy callers (write_incremental=False) are unchanged.
            if write_incremental and batch_new:
                await _flush_incremental_batch(batch_new, done_indices)

            if _stopped_mid_run:
                break
    finally:
        # Close the incremental CSV writer if open (both normal + cancel paths reach here).
        if csv_file:
            try:
                csv_file.close()
            except Exception:
                pass

    await blitz_http.aclose()
    await contacts_http.aclose()

    # Cancelled mid-run -> return partial output so the caller persists it.
    if _stopped_mid_run:
        logger.info("Job %s stopped mid-run — returning %d partial output rows", job_id, len(all_output))
        return all_output

    return all_output


# =============================================================================
# UNIFIED LINKEDIN ENRICHMENT (Personal + Company URLs)
# =============================================================================

# Local cascade constants (same as blitz_client.DEFAULT_CASCADE but defined
# locally so this module can use them directly without importing from blitz_client)
CASCADE_TIER_1 = {
    "include_title": ["Owner", "CEO", "Founder", "Co-Founder", "President"],
    "exclude_title": ["assistant", "intern", "junior", "associate"],
    "location": ["WORLD"],
    "include_headline_search": False,
}
CASCADE_TIER_2 = {
    "include_title": ["CMO", "VP Marketing", "VP Sales", "Chief Revenue Officer",
                      "Chief Marketing Officer", "VP of Marketing", "VP of Sales"],
    "exclude_title": ["assistant", "intern", "junior"],
    "location": ["WORLD"],
    "include_headline_search": False,
}
CASCADE_TIER_3 = {
    "include_title": ["Director of Marketing", "Director of Sales", "Head of Marketing",
                      "Head of Sales", "Head of Growth", "Marketing Director", "Sales Director"],
    "exclude_title": ["assistant", "intern", "junior"],
    "location": ["WORLD"],
    "include_headline_search": False,
}
DEFAULT_CASCADE = [CASCADE_TIER_1, CASCADE_TIER_2, CASCADE_TIER_3]


async def _enrich_by_company_waterfall(
    blitz_http: httpx.AsyncClient,
    company_url: str,
    cascade: list[dict[str, Any]],
    max_dms: int = 5,
    semaphore: asyncio.Semaphore = None,
    collector: Optional[Any] = None,  # RawContactCollector; Phase 1 capture
) -> list[dict[str, Any]]:
    """
    Use Blitz waterfall_icp_search to find decision makers from company LinkedIn URL.

    Returns list of person dictionaries with: first_name, last_name, full_name,
    title, job_level, linkedin_url, email, verified_email.

    Args:
        collector: Optional ``RawContactCollector``. When provided, every
            Blitz response person is captured before normalization to the
            function's flat dict shape.
    """
    if not semaphore:
        semaphore = asyncio.Semaphore(LINKEDIN_CONCURRENCY)

    results = []
    async with semaphore:
        try:
            response = await blitz_client.waterfall_icp_search(
                blitz_http,
                company_linkedin_url=company_url,
                cascade=cascade,
                max_results=max_dms,
            )

            if response.get("results"):
                # Phase 1: capture every Blitz result before any filtering.
                if collector is not None:
                    for _br in response["results"]:
                        try:
                            collector.capture_company_contact(
                                source="blitz",
                                domain="",
                                company_linkedin_url=company_url,
                                contact=_br,
                            )
                        except Exception:
                            pass
                for result in response["results"]:
                    person = result.get("person", {})
                    first_name = person.get("first_name", "")
                    last_name = person.get("last_name", "")
                    full_name = person.get("full_name", "") or f"{first_name} {last_name}".strip()

                    # Try verified_email first, fallback to emails list
                    verified_email = person.get("verified_email", "")
                    if not verified_email and person.get("emails"):
                        emails_list = person["emails"]
                        verified_email = emails_list[0].get("email", "") if isinstance(emails_list, list) and emails_list else ""

                    # Past-experiences pair (2026-09-16): same derivation as
                    # the find_people_batch flat rows keep — dm_previous_*
                    # consumers downstream can treat both shapes alike.
                    _prev_companies, _prev_titles = _previous_companies_titles(
                        person.get("experiences")
                    )
                    results.append({
                        "first_name": first_name,
                        "last_name": last_name,
                        "full_name": full_name,
                        "title": person.get("title", ""),
                        "job_level": _get_job_level(person.get("title", "")),
                        "linkedin_url": person.get("linkedin_url", ""),
                        "email": verified_email,
                        "verified_email": verified_email,
                        "headline": person.get("headline", ""),
                        "location_city": person.get("location", {}).get("city", "") if isinstance(person.get("location"), dict) else "",
                        "location_country": person.get("location", {}).get("country_code", "") if isinstance(person.get("location"), dict) else "",
                        "icp_tier": result.get("icp", ""),
                        "ranking": result.get("ranking", 0),
                        "previous_companies": _prev_companies,
                        "previous_titles": _prev_titles,
                    })
        except Exception as e:
            logger.debug("Company waterfall search failed for %s: %s", company_url, e)

    return results


async def _enrich_by_company_linkedin(
    blitz_http: httpx.AsyncClient,
    contacts_http: httpx.AsyncClient,
    base_row: dict[str, Any],
    company_linkedin_url: str,
    domain: str = "",
    cascade: Optional[list[dict[str, Any]]] = None,
    cascade_config: Optional[str] = None,  # JSON cascade from the job (2026-10-06)
    max_dms: int = 5,
    domain_semaphore: Optional[asyncio.Semaphore] = None,
    email_semaphore: Optional[asyncio.Semaphore] = None,
    force_provider: Optional[str] = None,
    selected_providers: Optional[list[str]] = None,
    validate_email: bool = True,
    record_provider_use: Optional[Callable[[str], None]] = None,
    collector: Optional[Any] = None,
    gate_stats: Optional[dict[str, int]] = None,  # strict-title drop counter bag (2026-10-06)
    recent_hires_only: bool = False,  # Blitz is_recent_hire on waterfall cascades (2026-10-15)
) -> list[OutputRow]:
    """Enrich a single company LinkedIn URL → decision makers + emails.

    Entry point for company-URL-only inputs (Unified API `company_linkedin_url`
    field, Flow 1 CSV `company_linkedin_col`, auto-detected `/company/` URLs).

    Composition (reuses existing helpers — no new cascade logic):
      1. Validate URL via ``_is_company_linkedin_url``.
      2. Call ``_enrich_by_company_waterfall`` (Blitz title-waterfall) → persons.
      3. For each person, call ``_resolve_person_email`` (multi-provider cascade).
      4. Build ``OutputRow`` inline following the same pattern as
         ``_enrich_single_domain`` (list_builder.py:772-799).

    Title filtering (2026-10-06): this path historically ran the DEFAULT
    Blitz tiers and applied NO local title gate, so any Flow-1 CSV with a
    populated Company LinkedIn column silently bypassed strict titles
    (RCA jobs 144ee780/939136b6 — 97.4%/38.6% off-ICP delivered). The
    waterfall now searches the caller's cascade (explicit ``cascade`` list
    or parsed ``cascade_config``) and the local gate drops non-matches
    BEFORE email resolution, mirroring ``_enrich_single_domain``.

    Args:
        company_linkedin_url: LinkedIn URL matching ``/company/``, ``/school/``,
            or ``/organization/``. Invalid URLs return a single
            ``STATUS_NO_LINKEDIN`` row.
        domain: Optional domain for email resolution (passed to
            ``_resolve_person_email``). May be empty.
        cascade: Optional title tiers (wins over ``cascade_config``).
        cascade_config: Optional JSON cascade from the job row; used for the
            waterfall tiers AND the local title gate when ``cascade`` is None.
        max_dms: Cap on decision-makers returned.
        collector: Optional ``RawContactCollector`` propagated to the waterfall.
        gate_stats: Optional bag that accumulates strict-title drops for the
            job's ``title_gate_dropped`` counter.

    Returns:
        List of ``OutputRow`` dicts. Empty waterfall → single
        ``STATUS_NO_CONTACTS`` row. Invalid URL → single ``STATUS_NO_LINKEDIN``
        row.
    """
    # Validate URL
    if not _is_company_linkedin_url(company_linkedin_url):
        row = {**base_row, **_empty_enriched()}
        row["row_status"] = STATUS_NO_LINKEDIN
        return [row]

    if cascade is None:
        if cascade_config:
            try:
                cascade = json.loads(cascade_config)
            except Exception:
                logger.warning(
                    "company-URL enrich: unparseable cascade_config, using DEFAULT_CASCADE"
                )
                cascade = blitz_client.DEFAULT_CASCADE
        else:
            cascade = blitz_client.DEFAULT_CASCADE
    if recent_hires_only and cascade:
        # Same injection as _enrich_single_domain: is_recent_hire rides
        # INSIDE each cascade entry (verified 2026-10-15); new dicts — never
        # mutate the shared DEFAULT_CASCADE.
        cascade = [
            {**entry, "is_recent_hire": True}
            for entry in cascade
            if isinstance(entry, dict)
        ]

    # Run title-waterfall
    persons_raw = await _enrich_by_company_waterfall(
        blitz_http=blitz_http,
        company_url=company_linkedin_url,
        cascade=cascade,
        max_dms=max_dms,
        semaphore=domain_semaphore,
        collector=collector,
    )

    # LOCAL TITLE GATE: same gate as the domain path. ``cascade`` here is
    # the effective tier list (explicit list, parsed job cascade, or
    # DEFAULT), so the default-cascade exemption keeps title-less traffic
    # unfiltered while user-title cascades are enforced.
    include_titles, exclude_titles = title_filter.gate_title_filter(
        strict_titles=not title_filter.cascade_config_allows_strict_off(cascade),
        cascade_config=cascade,
        default_cascade=blitz_client.DEFAULT_CASCADE,
    )
    if (include_titles or exclude_titles) and persons_raw:
        _persons_before = len(persons_raw)
        persons_raw, _dropped = title_filter.filter_blitz_persons(
            persons_raw, include_titles, exclude_titles,
            _current_title_fn=_current_title,
        )
        if _dropped:
            logger.info(
                "Title gate (company-url waterfall) %s: dropped %d/%d off-ICP",
                company_linkedin_url, _dropped, _persons_before,
            )
            _record_gate_drops(gate_stats, _dropped)

    if not persons_raw:
        # 2026-10-21 (RCA job e0581b86): waterfall-empty used to return a
        # bare no_contacts row. With Blitz unavailable (breaker open after
        # 402 FUP exhaustion) that hid WHY — 2997 rows died in 13 seconds
        # with an empty provider_errors column. Now: stamp the breaker
        # state, and when the row carries a domain try the domain-keyed
        # GetLeads DM rescue before giving up.
        _co_errors: list[dict[str, Any]] = []
        if blitz_client.breaker_state() == "open":
            _co_errors.append({
                "provider": "blitz",
                "method": "company_waterfall",
                "error_type": "breaker_open",
                "message": "circuit breaker OPEN — waterfall skipped (service unavailable / FUP exhausted)",
            })
        if domain and not _should_skip_provider("getleads", force_provider, selected_providers):
            _tf_active = bool(include_titles or exclude_titles)
            _gl_persons, _gl_unused_pre = await _getleads_dm_fallback(
                blitz_http,
                domain,
                company_linkedin_url=company_linkedin_url,
                force_provider=force_provider,
                selected_providers=selected_providers,
                max_decision_makers=max_dms,
                collector=collector,
                include_titles=include_titles,
                exclude_titles=exclude_titles,
                title_filter_active=_tf_active,
                gate_stats=gate_stats,
                record_provider_use=record_provider_use,
            )
            if _gl_persons:
                # This path consumes FLAT person dicts; the helper returns
                # the {"person": ...} shape — unwrap.
                persons_raw = [
                    p.get("person", {}) for p in _gl_persons if isinstance(p, dict)
                ]
                logger.info(
                    "GetLeads DM company-URL rescue: %d persons for %s (%s)",
                    len(persons_raw), company_linkedin_url, domain,
                )
        if not persons_raw:
            row = {**base_row, **_empty_enriched()}
            row["company_linkedin_url"] = company_linkedin_url
            row["row_status"] = STATUS_NO_CONTACTS
            _stamp_unavailability(row, _co_errors)
            return [row]

    # Resolve emails in parallel. persons_raw items are flat dicts (from
    # _enrich_by_company_waterfall); wrap in {"person": ...} shape expected
    # by _resolve_person_email consumers downstream.
    semaphore = email_semaphore or asyncio.Semaphore(LINKEDIN_CONCURRENCY)
    tasks = []
    catch_all_by_person: dict[int, list[str]] = {}
    for p_idx, person in enumerate(persons_raw):
        # PR-1.2: per-person catch-all accumulator (see Step-3 comment).
        _sink: list[str] = []
        catch_all_by_person[p_idx] = _sink
        tasks.append(
            _resolve_person_email(
                blitz_http,
                contacts_http,
                person,
                domain,
                force_provider=force_provider,
                selected_providers=selected_providers,
                validate_email=validate_email,
                record_provider_use=record_provider_use,
                catch_all_sink=_sink,
            )
        )
    email_results = await asyncio.gather(*tasks)

    output_rows: list[OutputRow] = []
    for p_idx, (person, result) in enumerate(zip(persons_raw, email_results)):
        # 7th element (getleads_dm) is defensive-indexed so older 6-tuples
        # (e.g. test mocks) keep working.
        email, phone, source, verified, mailtester_code, mailtester_message = result[:6]
        # Extras slot: GetLeads DM snapshot AND (2026-10-15) the Blitz
        # mx_provider label — both are winner attributes, never both set.
        getleads_dm = result[6] if len(result) > 6 else {}
        catch_all_candidates = catch_all_by_person.get(p_idx) or []

        row = {**base_row, **_empty_enriched()}
        row["company_linkedin_url"] = company_linkedin_url
        row["dm_first_name"] = person.get("first_name", "")
        row["dm_last_name"] = person.get("last_name", "")
        row["dm_full_name"] = person.get("full_name", "")
        row["dm_title"] = _current_title([], person.get("title", ""))
        row["dm_linkedin_url"] = person.get("linkedin_url", "")
        row["dm_email"] = email
        row["dm_email_source"] = source
        row["dm_email_verified"] = verified
        row["mailtester_code"] = mailtester_code
        row["mailtester_message"] = mailtester_message
        row["dm_mx_provider"] = getleads_dm.get("mx_provider", "") if isinstance(getleads_dm, dict) else ""
        # PR-1.2: retained catch-all candidates (additive column; dm_email untouched).
        row["dm_email_catch_all"] = ";".join(catch_all_candidates)
        # Stored-phone precedence (2026-10-28): cascade-result phone wins,
        # else the flat person dict's stored core.phone fill.
        row["dm_phone"] = phone or str(person.get("phone") or "").strip()
        row["dm_headline"] = person.get("headline", "")
        row["dm_location_city"] = person.get("location_city", "")
        row["dm_location_country"] = person.get("location_country", "")
        row["dm_icp_tier"] = str(person.get("icp_tier", ""))
        # Past-experiences pair (2026-09-16): derived inside
        # _enrich_by_company_waterfall from the person's experiences[].
        row["dm_previous_companies"] = person.get("previous_companies", "")
        row["dm_previous_titles"] = person.get("previous_titles", "")
        row["row_status"] = STATUS_ENRICHED if email else STATUS_NO_CONTACTS

        # Phase 2 follow-up: GetLeads DM overlay (mirrors
        # pipeline._build_person_row — only non-empty values).
        for col, src in (
            ("dm_title", "title"),
            ("dm_headline", "headline"),
            ("dm_location_city", "city"),
            ("dm_location_country", "country"),
            ("dm_phone", "phone"),
            ("dm_job_level", "job_level"),
            ("dm_job_function", "job_function"),
        ):
            _dm_v = getleads_dm.get(src)
            if isinstance(_dm_v, str) and _dm_v.strip():
                row[col] = _dm_v.strip()
        for col, src, fill_only in (
            ("company_revenue", "revenue", True),
            ("company_employee_count", "employee_count", True),
            ("dm_email_last_verified_at", "email_last_verified_at", False),
            ("dm_linkedin_connections", "linkedin_connections", False),
        ):
            _dm_v = getleads_dm.get(src)
            if not (isinstance(_dm_v, str) and _dm_v.strip()):
                continue
            if fill_only and row.get(col):
                continue
            row[col] = _dm_v.strip()

        output_rows.append(row)

    return output_rows


def _get_job_level(title: str) -> str:
    """Map title to job level for output column."""
    title_lower = title.lower()
    if any(t in title_lower for t in ["owner", "ceo", "founder", "co-founder", "president"]):
        return "owner"
    elif any(t in title_lower for t in ["chief", "vp ", "vice president"]):
        return "vp"
    elif "director" in title_lower or "head of" in title_lower:
        return "director"
    elif any(t in title_lower for t in ["manager", "lead", "head"]):
        return "manager"
    return "other"


async def run_unified_linkedin_enrichment(
    rows: list[dict[str, Any]],
    personal_col: Optional[str] = None,
    company_col: Optional[str] = None,
    max_dms: int = 5,
    include_company: bool = True,
    on_progress: Optional[Callable[[dict[str, Any]], None]] = None,
    collector: Optional[Any] = None,  # RawContactCollector; Phase 1 capture
    record_provider_use: Optional[Callable[[str], None]] = None,
    # --- Cancellation (mirrors run_domain_enrichment) ---
    cancelled_jobs: Optional[set[str]] = None,
    check_cancelled: Optional[Callable[[str], bool]] = None,
    job_id: Optional[str] = None,
    # --- Incremental persistence (mirrors run_domain_enrichment; Flow 3) ---
    output_path: Optional[Path] = None,
    write_incremental: bool = False,
    phone_col: Optional[str] = None,
    company_name_col: Optional[str] = None,
    existing_email_col: Optional[str] = None,
    prepend_rows: Optional[list[dict]] = None,  # resume: carried-over partial rows (written first, NOT checkpointed)
    return_partial_on_cancel: bool = False,  # Flow 3 v2 runner: cancel returns partial (no raise) so the writer closes cleanly
    force_provider: Optional[str] = None,
    selected_providers: Optional[list[str]] = None,
) -> list[OutputRow]:
    """
    Unified enrichment for CSV with personal and/or company LinkedIn URLs.

    Args:
        rows: List of input rows from CSV
        personal_col: Column name containing personal LinkedIn URLs (optional)
        company_col: Column name containing company LinkedIn URLs (optional)
        max_dms: Max decision makers to return from company waterfall (default 5)
        include_company: Include company details in output
        on_progress: Callback for progress updates
        collector: Optional ``RawContactCollector``. When provided, every
            Blitz response from the company waterfall is captured.
        record_provider_use: Optional callback invoked with a provider name
            when that provider is queried. Used for usage telemetry.
        cancelled_jobs: Optional set of cancelled job IDs (in-memory fast check).
        check_cancelled: Optional DB-backed cancellation probe.
        job_id: Job ID for cancellation tracking + checkpointing.
        output_path: When ``write_incremental`` is set, destination Path for the
            live-flushed CSV.
        write_incremental: Flush each completed batch to ``output_path`` so a
            running job is live-downloadable and crash/cancel-safe.
        phone_col/company_name_col/existing_email_col: Optional identifier
            columns forwarded to ``attach_input_columns`` for visibility.
        prepend_rows: Resume seed — written after the header, not checkpointed.
        return_partial_on_cancel: When True, a mid-run cancel returns whatever
            completed (no raise) so the caller can mark the job 'partial'.
        force_provider: Optional request-time restrictor threaded into
            ``_enrich_single_linkedin`` paid-tier gates and the GetLeads
            pre-pass gate (None = unrestricted, today's Flow-3 default).
        selected_providers: Optional allowlist, same threading.

    Returns:
        List of enriched output rows (can be > len(rows) due to waterfall expansion)
    """
    semaphore = asyncio.Semaphore(LINKEDIN_CONCURRENCY)
    blitz_http = httpx.AsyncClient()
    contacts_http = httpx.AsyncClient()

    total = len(rows)

    # GetLeads from-linkedin batch pre-pass (unified LinkedIn flow): same
    # contract as run_linkedin_enrichment — one batch per 100 URLs, hits
    # keyed by exact + lowercase URL, misses never re-fired as singles.
    pre_resolved_gl_by_url: dict[str, dict[str, Any]] = {}
    _gl_urls: list[str] = []
    if personal_col:
        for row in rows:
            _u = str(row.get(personal_col, "") or "").strip()
            if _u and "linkedin.com" in _u:
                _gl_urls.append(_u)
    if (
        len(_gl_urls) >= 2
        and not _should_skip_provider("getleads", force_provider, selected_providers)
    ):
        pre_resolved_gl_by_url = await _getleads_linkedin_prepass(
            blitz_http, list(dict.fromkeys(_gl_urls)), record_provider_use
        )
        _gl_prepass_ran = True
    else:
        _gl_prepass_ran = False

    # --- Incremental CSV writer (mirrors run_domain_enrichment's proven pattern) ---
    write_lock = asyncio.Lock()
    csv_file = None
    csv_writer = None
    if write_incremental and output_path and rows:
        try:
            output_path.parent.mkdir(parents=True, exist_ok=True)
            _first_keys = list(rows[0].keys())
            all_columns = _first_keys + [c for c in ENRICHED_COLUMNS if c not in _first_keys]
            csv_file = open(output_path, "w", newline="", encoding="utf-8")
            csv_writer = csv.DictWriter(csv_file, fieldnames=all_columns, extrasaction="ignore")
            csv_writer.writeheader()
            csv_file.flush()
            if prepend_rows:
                async with write_lock:
                    for _r in prepend_rows:
                        csv_writer.writerow(_r)
                    csv_file.flush()
                    await asyncio.to_thread(os.fsync, csv_file.fileno())
                logger.info("Job %s: incremental writer seeded with %d carried-over partial rows (resume)", job_id, len(prepend_rows))
        except Exception as inc_err:
            logger.error("Job %s: incremental writer init failed (%s); falling back to end-only write", job_id, inc_err)
            if csv_file:
                try:
                    csv_file.close()
                except Exception:
                    pass
            csv_file = None
            csv_writer = None

    async def _emit(idx: int, status: str, emails_count: int, source_counts: dict[str, int]) -> None:
        """Fire on_progress with the keys append_event expects (emails_found count)."""
        if not on_progress:
            return
        event = {
            "index": idx,
            "total": total,
            "status": status,
            "emails_found": emails_count,
            "source_counts": source_counts,
        }
        try:
            if asyncio.iscoroutinefunction(on_progress):
                await on_progress(event)
            else:
                on_progress(event)
        except Exception as prog_err:
            logger.warning("LinkedIn progress callback failed for row %s: %s", idx, prog_err)

    async def process_row(idx: int, row: dict[str, Any]) -> list[OutputRow]:
        personal_url = str(row.get(personal_col, "")).strip() if personal_col else ""
        company_url = str(row.get(company_col, "")).strip() if company_col else ""

        # No usable URL at all → genuinely skipped
        if not personal_url and not company_url:
            await _emit(idx, STATUS_SKIPPED, 0, {})
            return [{**row, **_empty_enriched(), "row_status": STATUS_SKIPPED}]

        results: list[OutputRow] = []
        found = False
        person_result: Optional[OutputRow] = None

        # Step 1: personal LinkedIn URL
        if personal_url and "linkedin.com" in personal_url:
            _pre_gl: Optional[dict[str, Any]] = None
            if pre_resolved_gl_by_url:
                _pre_gl = pre_resolved_gl_by_url.get(personal_url)
                if _pre_gl is None and personal_url.lower() != personal_url:
                    _pre_gl = pre_resolved_gl_by_url.get(personal_url.lower())
            person_result = await _enrich_single_linkedin(
                blitz_http, contacts_http, row, personal_url,
                include_company=include_company, semaphore=semaphore,
                record_provider_use=record_provider_use,
                pre_resolved_getleads_linkedin=_pre_gl,
                allow_getleads_single=not _gl_prepass_ran,
                force_provider=force_provider,
                selected_providers=selected_providers,
            )
            if person_result.get("dm_email") or person_result.get("row_status") == STATUS_ENRICHED:
                results.append(person_result)
                found = True
                has_email = bool(person_result.get("dm_email"))
                source = person_result.get("dm_email_source", "")
                provider = _normalize_source(source) if source else "unknown"
                await _emit(
                    idx, STATUS_ENRICHED, 1 if has_email else 0,
                    {provider: 1} if has_email else {},
                )
            # else: NO_CONTACTS or NOT_FOUND — keep person_result for Step 3

        # Step 2: company LinkedIn waterfall fallback
        if not found and company_url and "linkedin.com" in company_url:
            # Blitz title-waterfall
            if record_provider_use:
                record_provider_use("blitz")
            company_dms = await _enrich_by_company_waterfall(
                blitz_http, company_url, DEFAULT_CASCADE, max_dms, semaphore,
                collector=collector,
            )
            if company_dms:
                for dm in company_dms:
                    output_row = {
                        **row,
                        "dm_first_name": dm.get("first_name", ""),
                        "dm_last_name": dm.get("last_name", ""),
                        "dm_full_name": dm.get("full_name", ""),
                        "dm_title": dm.get("title", ""),
                        "dm_job_level": dm.get("job_level", ""),
                        "dm_linkedin_url": dm.get("linkedin_url", ""),
                        "dm_email": dm.get("email", ""),
                        "dm_email_verified": "yes" if dm.get("verified_email") else "no",
                        "dm_headline": dm.get("headline", ""),
                        "dm_location_city": dm.get("location_city", ""),
                        "dm_location_country": dm.get("location_country", ""),
                        "dm_icp_tier": dm.get("icp_tier", ""),
                        "dm_previous_companies": dm.get("previous_companies", ""),
                        "dm_previous_titles": dm.get("previous_titles", ""),
                        "company_linkedin_url": company_url,
                        "row_status": STATUS_ENRICHED if dm.get("email") else STATUS_NO_CONTACTS,
                        "dm_email_source": SOURCE_BLITZ_COMPANY,
                    }
                    if include_company:
                        output_row["company_name"] = _extract_company_name_from_url(company_url)
                    results.append(output_row)
                found = True
                emails_count = sum(1 for dm in company_dms if dm.get("email"))
                await _emit(
                    idx, STATUS_ENRICHED, emails_count,
                    {"blitz": emails_count} if emails_count else {},
                )
            else:
                nr = {**row, **_empty_enriched(), "row_status": STATUS_NOT_FOUND}
                nr["company_linkedin_url"] = company_url
                results.append(nr)
                found = True
                await _emit(idx, STATUS_NOT_FOUND, 0, {})

        # Step 3: URL present but no data found
        if not found:
            if person_result is not None:
                # Preserve provider detail; status is already NOT_FOUND/NO_CONTACTS.
                results.append(person_result)
                await _emit(idx, person_result.get("row_status", STATUS_NOT_FOUND), 0, {})
            else:
                # Personal URL wasn't a linkedin.com URL and no company URL
                results.append({**row, **_empty_enriched(), "row_status": STATUS_SKIPPED})
                await _emit(idx, STATUS_SKIPPED, 0, {})

        return results

    async def check_cancelled_and_raise():
        """Check if job was cancelled and raise exception if so (mirrors run_domain_enrichment)."""
        if job_id:
            if cancelled_jobs and job_id in cancelled_jobs:
                logger.info("Job %s cancelled (in-memory set), stopping", job_id)
                raise RuntimeError(f"Job {job_id} was cancelled by user")
            if check_cancelled and check_cancelled(job_id):
                check_store = job_store.get_store()
                job = check_store.get_job(job_id)
                if job:
                    status = job.get("status", "unknown")
                    if status == "abandoned":
                        logger.info("Job %s found abandoned (server restart), stopping", job_id)
                        raise RuntimeError(f"Job {job_id} was abandoned due to server restart. Please retry.")
                    elif status == "cancelled":
                        logger.info("Job %s found cancelled (by user), stopping", job_id)
                        raise RuntimeError(f"Job {job_id} was cancelled by user")
                    else:
                        logger.info("Job %s cancelled (DB status=%s), stopping", job_id, status)
                        raise RuntimeError(f"Job {job_id} was cancelled (status: {status})")

    async def _flush_incremental_batch(batch_rows: list[OutputRow], done_indices: list[int]) -> None:
        """Persist one completed batch durably: attach input cols -> flush CSV ->
        checkpoint succeeded indices -> drain contacts to the DB/outbox.

        Mirrors run_domain_enrichment._flush_incremental_batch. No-op when
        incremental writing is off (csv_writer is None).
        """
        if not batch_rows or csv_writer is None or csv_file is None:
            return
        # (1) attach input_* visibility columns
        try:
            for _r in batch_rows:
                _payload = identifier_utils.build_row_identifier_payload(
                    _r,
                    linkedin_url_col=personal_col,
                    phone_col=phone_col,
                    company_name_col=company_name_col,
                    existing_email_col=existing_email_col,
                )
                identifier_utils.attach_input_columns(_r, _payload)
        except Exception as id_err:
            logger.warning("Job %s: attach_input_columns failed for a batch: %s", job_id, id_err)
        # (2) flush rows to the incremental CSV under the write lock, then fsync
        try:
            async with write_lock:
                for _r in batch_rows:
                    csv_writer.writerow(_r)
                csv_file.flush()
                await asyncio.to_thread(os.fsync, csv_file.fileno())
        except Exception as werr:
            logger.error("Job %s: incremental CSV flush failed: %s", job_id, werr)
            return  # do not checkpoint rows that did not land on disk
        # (3) checkpoint the succeeded input indices (after the file is durable)
        if done_indices and job_id:
            try:
                _ck_store = job_store.get_store()
                _ck_store.write_checkpoints_batch(job_id, done_indices)
            except Exception as ck_err:
                logger.warning("Job %s: checkpoint write failed: %s", job_id, ck_err)
        # (4) drain this batch's captured contacts to the Contacts DB (incremental
        # write-back). Idempotent (email-keyed upsert); transient failures park in
        # contacts_write_outbox, drained every 60s by retry_outbox_loop.
        try:
            if collector is not None:
                from . import contacts_writer
                if contacts_writer.is_v2_enabled():
                    _payloads = collector.to_payloads()
                    if _payloads:
                        await contacts_writer.write_enrichment_result_batch(_payloads, job_id=job_id)
                    collector._payloads.clear()
        except Exception as drain_err:
            logger.warning("Job %s: per-batch contacts drain failed (rows remain safe in CSV + outbox): %s", job_id, drain_err)

    # Process in batches for real concurrency (mirrors run_domain_enrichment).
    # Previously this was a sequential for…await loop (effective concurrency 1),
    # making LinkedIn enrichment ~15–25x slower than domain enrichment.
    BATCH_SIZE = 50
    # Phase 3 (2026-07-24): when the incremental-persistence flag is on, a
    # mid-run cancellation RETURNS the partial output instead of raising — so
    # the caller (_run_linkedin_v2_job) can persist it (CSV already flushed)
    # rather than losing every row found so far. Default off = the legacy
    # raise-and-lose behavior, so no regression until enabled.
    _persist_flag_on = return_partial_on_cancel or os.getenv("ENABLE_INCREMENTAL_PERSISTENCE", "").strip().lower() in ("1", "true", "yes")
    _stopped_mid_run = False

    all_output: list[OutputRow] = []
    try:
        for batch_start in range(0, total, BATCH_SIZE):
            # Check cancellation at start of each batch
            if _persist_flag_on:
                try:
                    await check_cancelled_and_raise()
                except RuntimeError:
                    logger.info("Job %s cancelled before batch %d — returning %d partial rows", job_id, batch_start, len(all_output))
                    _stopped_mid_run = True
                    break
            else:
                await check_cancelled_and_raise()

            batch_rows = rows[batch_start:batch_start + BATCH_SIZE]
            tasks = [process_row(batch_start + i, row) for i, row in enumerate(batch_rows)]
            batch_results = await asyncio.gather(*tasks, return_exceptions=True)

            batch_new: list[OutputRow] = []
            done_indices: list[int] = []
            for i, result in enumerate(batch_results):
                if isinstance(result, Exception):
                    if "was cancelled" in str(result):
                        logger.info("Job %s cancellation raised, stopping batch processing", job_id)
                        if _persist_flag_on:
                            _stopped_mid_run = True
                            break
                        raise result
                    logger.error("LinkedIn row processing failed: %s", result)
                else:
                    all_output.extend(result)
                    batch_new.extend(result)
                    done_indices.append(batch_start + i)

            # SEG pre-pass: classify this batch's domains BEFORE the flush
            # (never inside it — the flush ordering is load-bearing). Rows
            # without a domain column get blank seg columns. Unconditional on
            # batch_new so the non-incremental final CSV carries values too.
            if batch_new:
                await _attach_seg_columns(batch_new)

            # Durable snapshot for this batch (incremental persistence). Gated by
            # write_incremental so legacy callers (write_incremental=False) are unchanged.
            if write_incremental and batch_new:
                await _flush_incremental_batch(batch_new, done_indices)

            if _stopped_mid_run:
                break
    finally:
        # Close the incremental CSV writer if open (both normal + cancel paths reach here).
        if csv_file:
            try:
                csv_file.close()
            except Exception:
                pass

    await blitz_http.aclose()
    await contacts_http.aclose()

    # Cancelled mid-run -> return partial output so the caller persists it.
    if _stopped_mid_run:
        logger.info("Job %s stopped mid-run — returning %d partial output rows", job_id, len(all_output))
        return all_output

    return all_output


def _extract_company_name_from_url(url: str) -> str:
    """Extract company name from LinkedIn company URL."""
    if not url:
        return ""
    # URL format: https://www.linkedin.com/company/acme-corp
    parts = url.split("/company/")
    if len(parts) > 1:
        name = parts[-1].rstrip("/")
        # Decode URL encoding
        return urllib.parse.unquote(name.replace("-", " ").replace("_", " ").title())
    return ""
