"""TAM (Total Addressable Market) by-People flow — job runner (new Flow 2).

Pages through Blitz ``POST /v2/company/tam-by-people`` with persona +
firmographic filters, flattens every returned company into one CSV row,
persists a live cursor for crash-resume diagnostics, and (optionally) chains
a Flow-1 domain-enrichment job over the discovered domains by reusing the
exact ``/flows/domain-enrich`` creation + execution code path.

Lookalike 2.0 (2026-09-18): when the request carries ``rank_seeds`` (seed
profiles) + ``query_plan`` (from ``lookalike.build_query_plan``), retrieval
FANS OUT — one Blitz query per seed industry plus one keywords-only query —
and every candidate row is scored deterministically against the seeds
(``tam_ranker.rank_rows``: trigram text similarity + industry + size +
niche keywords), sorted best-match first, and exported with trailing
``match_score`` / ``why_matched`` columns.

Cost note: Blitz bills 1 FUP record per RESULT returned by tam-by-people
(an empty page costs 0), so ``max_companies`` is a hard budget ceiling —
the loop stops the moment the cap is reached, mid-page included, and never
asks for the next cursor afterwards.

Job plumbing: TAM jobs are plain ``job_type='enrichment'`` rows (never a new
job_type literal), so the generic enrichment SSE stream / jobs list /
download endpoints serve them unchanged. ``status`` transitions use the
existing literals only ('running' -> 'done' | 'partial' | 'failed').
"""

from __future__ import annotations

import asyncio
import csv
import json
import logging
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Optional

import httpx

from enrichment import blitz_client
from enrichment import tam_legs
from enrichment.tam_legs import _kw_values, _kw_excludes, _kw_includes
from shared.circuit_breaker import CircuitBreakerError
from enrichment import tam_ranker
from enrichment import job_store
from enrichment.tam_chain import create_chained_enrichment_job  # noqa: F401  (re-export)
from enrichment.tam_legs import (  # noqa: F401  (re-exported legs)
    _backup_companies_to_contacts_db,
    _getleads_company_pull,
    _industry_to_keywords_on_422,
    _tam_validation_error,
)

logger = logging.getLogger(__name__)

# Output dir mirrors enrichment/routes.py's convention (backend/data/outputs).
# Duplicated here to avoid importing enrichment.routes at module top (it is
# imported lazily for the Flow-1 chain hand-off instead).
DATA_DIR = Path(__file__).parent.parent / "data"
OUTPUT_DIR = DATA_DIR / "outputs"

# CSV column contract for the TAM export (order is load-bearing: the
# incremental DictWriter is created from this once, per job). The two
# trailing columns are Lookalike 2.0 additions — ranked runs fill them,
# plain runs export them empty (flatten defaults None).
TAM_CSV_COLUMNS: tuple[str, ...] = (
    "name",
    "domain",
    "website",
    "linkedin_url",
    "industry",
    "type",
    "size",
    "employees_on_linkedin",
    "followers",
    "founded_year",
    "hq_city",
    "hq_state",
    "hq_country_code",
    "hq_region",
    "revenue",
    "slogan",
    "employee_growth_1y",
    "matched_people",
    "source",
    "match_score",
    "why_matched",
    # TAM V2 (2026-11-26): include/exclude keyword enforcement provenance.
    # "confirmed"  = provider applied the keyword filter natively (or a local
    #                match was found in the company's returned text)
    # "unverified" = provider has no company-keyword filter and the returned
    #                metadata carries no matching text — kept, NOT claimed as
    #                a match (unknown-data policy)
    "keyword_match",
    # All-source release (2026-11-26, audit stage 2):
    # icp_status: "qualified" = every requested filter dimension was enforced
    #             exactly (native provider filter or verified locally)
    #             "candidate" = at least one requested dimension could not be
    #             verified for this row (kept, NOT qualified; excluded from
    #             chaining by default)
    "icp_status",
    # unverified_dims: which dimensions couldn't be verified for this row
    # (semicolon list: size, keywords, type, min_matches, industry)
    "unverified_dims",
    # sources: every provider that contributed to this company (semicolon
    # list; primary source first). Field-level merge is fill-not-overwrite.
    "sources",
    # matched_people_basis: "observed" (provider counted matching employees),
    # "lower_bound" (>=N matches provably found, exact count unknown),
    # "placeholder" (no persona evidence — synthetic 1)
    "matched_people_basis",
)


# Sources whose company-keyword filter is applied NATIVELY per request mode.
# QE counts as native only in company-finder mode (contact-finder's bio_li
# is an EMPLOYEE-bio field — company keywords must never ride it).
def _native_keyword_sources(sources: list[str], people_filters: dict[str, Any]) -> set:
    native = set()
    if "blitz" in sources:
        native.add("blitz")       # keywords{include,exclude} on the company profile
    if "leadocean" in sources:
        native.add("leadocean")   # keywords[] over description/specialties/tags/name + excludeKeywords[]
    if "quickenrich" in sources and not (people_filters.get("job_title_include") or _kw_values(people_filters.get("job_title"))):
        native.add("quickenrich")  # home_page_text Filter (company-finder mode only)
    return native


def _apply_keyword_provenance(
    rows: list[dict[str, Any]],
    kw_include: list[str],
    kw_exclude: list[str],
    native_sources: set,
) -> dict[str, Any]:
    """Unknown-data keyword policy (TAM V2).

    Rows from native-keyword sources: "confirmed" (the provider enforced
    include+exclude). Rows from sources without a company-keyword filter
    (getleads, quickenrich contact-finder mode): local text check over the
    returned metadata (name/industry/slogan). A found include -> "confirmed";
    a found exclude -> row dropped (excluded_local); neither found ->
    "unverified" — kept and counted, never claimed as a match, because the
    missing description cannot prove either presence or absence.
    """
    inc = [k.lower() for k in kw_include]
    exc = [k.lower() for k in kw_exclude]
    stats = {"confirmed": 0, "unverified": 0, "excluded_local": 0,
             "include": kw_include, "exclude": kw_exclude}
    kept: list[dict[str, Any]] = []
    for row in rows:
        src = row.get("source") or ""
        if src in native_sources:
            row["keyword_match"] = "confirmed"
            stats["confirmed"] += 1
            kept.append(row)
            continue
        text = " ".join(
            str(row.get(k) or "") for k in ("name", "industry", "slogan")
        ).lower()
        if any(k in text for k in exc):
            stats["excluded_local"] += 1
            continue
        if inc and any(k in text for k in inc):
            row["keyword_match"] = "confirmed"
            stats["confirmed"] += 1
        else:
            row["keyword_match"] = "unverified"
            stats["unverified"] += 1
        kept.append(row)
    rows[:] = kept
    return stats

# ---------------------------------------------------------------------------
# All-source release (audit stage 2): canonical identity, capability matrix,
# survivorship merge, row qualification.
# ---------------------------------------------------------------------------

def _norm_domain_key(domain: str) -> str:
    """Bare, lowercased domain ('' when unusable): strips scheme, userinfo,
    port, path, query; drops a leading www. (fixture-driven 2026-11-26 —
    https://www.Nike.com/x?y and nike.com must key identically)."""
    d = str(domain or "").strip().lower()
    if not d:
        return ""
    if "://" in d:
        d = d.split("://", 1)[1]
    if "@" in d:
        d = d.rsplit("@", 1)[1]
    d = d.split("/", 1)[0].split("?", 1)[0].split("#", 1)[0]
    if ":" in d:
        d = d.split(":", 1)[0]
    if d.startswith("www."):
        d = d[4:]
    return d if "." in d else ""


def _norm_linkedin_key(url: str) -> str:
    """Canonical LinkedIn company-page key ('' when not one)."""
    u = str(url or "").strip().lower()
    if not u or "linkedin.com" not in u:
        return ""
    if "://" in u:
        u = u.split("://", 1)[1]
    u = u.split("?", 1)[0]
    u = u.rstrip("/")
    if u.startswith("www."):
        u = u[4:]
    return u


def tam_identity_key(row: dict[str, Any]) -> Optional[str]:
    """Canonical cross-provider identity: normalized domain, else normalized
    LinkedIn company URL, else exact lowercased name. Name-keying only fires
    when BOTH domain and LinkedIn are absent (no fuzzy name merging —
    identical names at different companies must NOT collide)."""
    d = _norm_domain_key(row.get("domain") or row.get("website") or "")
    if d:
        return "d:" + d
    li = _norm_linkedin_key(row.get("linkedin_url") or "")
    if li:
        return "l:" + li
    n = (row.get("name") or "").strip().lower()
    return ("n:" + n) if n else None


def _merge_company_row(survivor: dict[str, Any], newcomer: dict[str, Any]) -> bool:
    """Fill-not-overwrite survivorship merge. Returns True when the newcomer
    contributed at least one field. Preserves every populated survivor field
    (never lets a later provider overwrite a more accurate earlier value);
    fills blanks; records all contributing sources; reconciles matched_people
    to the max observed value with the strongest basis."""
    merged_any = False
    for key in ("domain", "website", "linkedin_url", "industry", "type", "size",
                "employees_on_linkedin", "followers", "founded_year",
                "hq_city", "hq_state", "hq_country_code", "hq_region",
                "revenue", "slogan", "employee_growth_1y"):
        if not str(survivor.get(key) or "").strip() and str(newcomer.get(key) or "").strip():
            survivor[key] = newcomer[key]
            merged_any = True
    # matched_people: keep the largest OBSERVED count; never let a
    # placeholder 1 overwrite a real count.
    def _basis_rank(v: str) -> int:
        return {"observed": 2, "lower_bound": 1, "placeholder": 0}.get(v, 0)
    if (int(newcomer.get("matched_people") or 0) > int(survivor.get("matched_people") or 0)
            and _basis_rank(newcomer.get("matched_people_basis") or "") >= _basis_rank(survivor.get("matched_people_basis") or "")):
        survivor["matched_people"] = newcomer.get("matched_people")
        survivor["matched_people_basis"] = newcomer.get("matched_people_basis")
        merged_any = True
    # sources list: primary first, contributors appended once
    srcs = [x for x in str(survivor.get("sources") or survivor.get("source") or "").split(";") if x]
    for src in str(newcomer.get("source") or "").split(";"):
        if src and src not in srcs:
            srcs.append(src)
            merged_any = True
    survivor["sources"] = ";".join(srcs)
    # keyword_match: a local/native confirmation from any contributor
    # confirms the merged record; unverified stays unverified.
    if newcomer.get("keyword_match") == "confirmed" and survivor.get("keyword_match") != "confirmed":
        survivor["keyword_match"] = "confirmed"
        merged_any = True
    return merged_any


# Per-provider enforcement capability for EACH requested dimension, derived
# from the live 2026-11-26 probes + SDK contracts:
#   exact     = native provider filter (or exact-equivalent taxonomy)
#   none      = provider cannot enforce it at all
# Company keywords: blitz native; leadocean native; quickenrich native in
# company-finder mode only; getleads none. Size: blitz/leadocean/getleads
# exact (LinkedIn-style bands); quickenrich TAXONOMY-INCOMPATIBLE -> none.
# Type: blitz native; getleads has no column (skips leg); qe/lo none.
# Persona min-matches: blitz native only.
_PROVIDER_CAPS: dict[str, dict[str, str]] = {
    "blitz":       {"keywords": "exact", "size": "exact", "type": "exact", "industry": "exact",
                    "country": "exact", "min_matches": "exact"},
    "leadocean":   {"keywords": "exact", "size": "exact", "type": "none", "industry": "exact",
                    "country": "exact", "min_matches": "none"},
    "quickenrich": {"keywords": "exact*", "size": "none", "type": "none", "industry": "exact*",
                    "country": "exact", "min_matches": "none"},
    "getleads":    {"keywords": "none", "size": "exact", "type": "none", "industry": "exact",
                    "country": "exact", "min_matches": "none"},
    # * exact only in company-finder mode (no job titles requested)
}


def provider_unverified_dims(source: str, company_filters: dict[str, Any],
                             people_filters: dict[str, Any]) -> list[str]:
    """Dimensions this provider cannot enforce for THIS search. Drives both
    the pre-job eligibility report and per-row icp_status."""
    caps = _PROVIDER_CAPS.get(source, {})
    kw = company_filters.get("keywords") or {}
    has_kw = bool(_kw_values(kw) or _kw_excludes(kw))
    titles = bool(_kw_values(people_filters.get("job_title"))
                  or people_filters.get("job_title_include"))
    dims: list[str] = []
    if has_kw:
        cap = caps.get("keywords", "none")
        if cap == "none" or (cap == "exact*" and titles):
            dims.append("keywords")
    if company_filters.get("employee_range") and caps.get("size") != "exact":
        dims.append("size")
    if company_filters.get("type") and caps.get("type") != "exact":
        dims.append("type")
    if (people_filters.get("min_per_company") or 0) > 1 and caps.get("min_matches") != "exact":
        dims.append("min_matches")
    return dims


# ---------------------------------------------------------------------------
# Adaptive per-provider budgeting (audit stage 3, budget_mode="adaptive")
# ---------------------------------------------------------------------------

def _adaptive_allocations(sources: list[str], overall_budget: int) -> dict[str, int]:
    """Round-1 guaranteed initial allocation per eligible source: an even
    split of the budget, each share bounded to at least 1 (a provider is
    never starved by whichever source runs first) and at most the whole
    budget. Underlying per-provider retrieval caps still apply at pull time."""
    eligible = [src for src in sources if src in ("blitz", "getleads", "quickenrich", "leadocean")]
    if not eligible:
        return {}
    share = max(1, overall_budget // len(eligible))
    return {src: share for src in eligible}


def _redistribution(needs: dict[str, int], round1_yield: dict[str, int],
                    qualified_count: int, overall_budget: int) -> dict[str, int]:
    """Round-2 top-up: give the remaining budget to providers that (a) still
    declare capacity (needs>0) and (b) produced incremental unique qualified
    rows in round 1 — proportional to that yield, zero to sources that
    produced nothing qualified. Bounded: total round-2 allocation never
    exceeds overall_budget - qualified_count, and providers that returned
    fewer rows than they were allocated (likely exhausted) get nothing."""
    deficit = max(0, overall_budget - qualified_count)
    if deficit <= 0:
        return {}
    candidates = {
        src: y for src, y in round1_yield.items()
        if y > 0 and needs.get(src, 0) > 0
    }
    if not candidates:
        return {}
    total_yield = sum(candidates.values())
    return {
        src: min(needs[src], max(1, deficit * y // total_yield))
        for src, y in candidates.items()
    }


# tam-by-people page size. One request per page, 1 FUP record per result.
TAM_PAGE_SIZE = 50

# Hard ceiling on max_companies — guards both Blitz FUP budget and job
# runtime. Requests above this are clamped here (the route model also caps).
TAM_MAX_COMPANIES = 10_000


def _env_int(name: str, default: int) -> int:
    """Read an int env var, falling back to ``default`` on absent/junk."""
    raw = os.getenv(name)
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        logger.warning("Invalid %s=%r — using default %d", name, raw, default)
        return default


# Hard page cap for the pagination loop. A cursor-cycling server bug (cursor
# never null, pages repeat forever) would otherwise loop endlessly while the
# 30 s heartbeat keeps the job 'running' and job_events grows unbounded.
# 400 pages x 50 rows = 2x the TAM_MAX_COMPANIES headroom, so it never fires
# on a legitimate run. Env-overridable (TAM_MAX_PAGES) for ops emergencies.
TAM_MAX_PAGES = _env_int("TAM_MAX_PAGES", 400)

# Break after this many CONSECUTIVE empty pages (server signalling exhaustion
# without a null cursor, or a soft failure loop). Blitz bills 0 for empty
# pages, but an unbounded request loop is still unacceptable.
TAM_EMPTY_PAGE_LIMIT = 5

# Marker stamped inside the job_state progress payload (see save_tam_progress).
TAM_PROGRESS_KIND = "tam_progress"

# GetLeads lookalike leg: hard credit cap per run (1 credit per contact
# returned). Env-overridable; the pull stops the moment it is hit.
GETLEADS_LOOKALIKE_MAX_CREDITS = _env_int("GETLEADS_LOOKALIKE_MAX_CREDITS", 500)

# Lookalike 2.0 fan-out ceilings: total candidates a ranked run may collect
# (scoring happens in memory, so this also bounds job memory) and the
# per-query-variant row cap.
LOOKALIKE_MAX_CANDIDATES = _env_int("LOOKALIKE_MAX_CANDIDATES", 2000)
FANOUT_PER_QUERY_CAP = 300


# ---------------------------------------------------------------------------
# Row flattening
# ---------------------------------------------------------------------------

def flatten_tam_company(entry: dict[str, Any]) -> dict[str, Any]:
    """Flatten one tam-by-people result entry into a TAM_CSV_COLUMNS row.

    ``entry`` is ``{"company": {...}, "matched_people": N}`` where company
    carries the Blitz company projection (see ``blitz_client.tam_by_people``).
    ``domain`` is NULLABLE in the API — never assume it. ``employee_growth``
    is a list of ``{percentage, timespan}``; the export keeps the first
    entry's percentage (or ``None``), per the column contract.
    """
    company = entry.get("company") or {}
    hq = company.get("hq") or {}
    growth = company.get("employee_growth") or []
    first_growth = growth[0] if isinstance(growth, list) and growth else {}
    return {
        "name": company.get("name"),
        "domain": company.get("domain"),
        "website": company.get("website"),
        "linkedin_url": company.get("linkedin_url"),
        "industry": company.get("industry"),
        "type": company.get("type"),
        "size": company.get("size"),
        "employees_on_linkedin": company.get("employees_on_linkedin"),
        "followers": company.get("followers"),
        "founded_year": company.get("founded_year"),
        "hq_city": hq.get("city"),
        "hq_state": hq.get("state"),
        "hq_country_code": hq.get("country_code"),
        "hq_region": hq.get("region"),
        "revenue": company.get("revenue"),
        "slogan": company.get("slogan"),
        "employee_growth_1y": first_growth.get("percentage") if first_growth else None,
        "matched_people": entry.get("matched_people"),
        "source": entry.get("source") or "blitz",
        # Lookalike 2.0 ranking columns — filled by tam_ranker.rank_rows in
        # ranked runs; None (empty CSV cell) everywhere else.
        "match_score": None,
        "why_matched": None,
        "keyword_match": None,
        "icp_status": None,
        "unverified_dims": None,
        "sources": None,
        "matched_people_basis": None,
    }


# ---------------------------------------------------------------------------
# Cursor persistence (job_state)
# ---------------------------------------------------------------------------

def save_tam_progress(
    job_id: str,
    *,
    cursor: Optional[str],
    rows_written: int,
    pages: int,
) -> None:
    """Persist the live TAM cursor + row count into the shared ``job_state``
    table, one write per page.

    There is no clean precedent for free-form resumable state in this
    codebase: ``job_state.state`` is only ever read back for the exact
    literals ``'cancelled'`` / ``'active'`` (``restore_job_state``), so a
    JSON payload written there is inert to the boot restore and to the
    cancel endpoint (which removes the row outright). A future restart /
    resume path can read this row back via ``read_tam_progress``; every
    normal completion wipes it via ``remove_job_state`` in the runner's
    ``finally`` block.
    """
    store = job_store.get_store()
    payload = json.dumps(
        {
            "kind": TAM_PROGRESS_KIND,
            "cursor": cursor,
            "rows_written": rows_written,
            "pages": pages,
        }
    )
    store.save_job_state(job_id, payload)


def read_tam_progress(job_id: str) -> Optional[dict[str, Any]]:
    """Read back the TAM progress payload for ``job_id`` (or None).

    Returns the parsed dict only when the row exists AND carries the
    ``tam_progress`` kind marker — anything else (cancelled/active markers,
    corrupt JSON) reads as absent.
    """
    store = job_store.get_store()
    try:
        row = store.conn.execute(
            "SELECT state FROM job_state WHERE job_id=?", (job_id,)
        ).fetchone()
    except Exception as read_err:
        logger.warning("TAM progress read failed for %s: %s", job_id, read_err)
        return None
    if not row:
        return None
    try:
        data = json.loads(row["state"])
    except (json.JSONDecodeError, TypeError):
        return None
    if isinstance(data, dict) and data.get("kind") == TAM_PROGRESS_KIND:
        return data
    return None


# ---------------------------------------------------------------------------
# Flow-1 chain hand-off: see enrichment/tam_chain.py (create_chained_enrichment_job
# is re-exported above for callers/tests that still reference tam_flow.*).
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Auxiliary legs (GetLeads pull, contacts-DB backup, 422 fallback) live in
# enrichment/tam_legs.py; re-exported under their original private names so
# callers/tests that reference tam_flow.* are unchanged.

# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------

@dataclass
class _PullShared:
    """State shared across every pull of one run (fan-out = several pulls).

    ``rows``/``pages``/``cursor`` are the run-wide counters the original
    single-loop owned; ``dedupe`` is only populated for fan-out runs — the
    same company legitimately appears in several industry queries and would
    otherwise be billed and exported twice per variant.
    """
    rows: list[dict[str, Any]] = field(default_factory=list)
    dedupe: Optional[set[str]] = None
    pages: int = 0
    cursor: Optional[str] = None
    cancelled: bool = False


def _row_dedupe_key(row: dict[str, Any]) -> Optional[str]:
    """Stable cross-variant identity: domain, else LinkedIn URL, else name."""
    domain = (row.get("domain") or "").strip().lower()
    if domain:
        return domain
    linkedin = (row.get("linkedin_url") or "").strip().lower()
    if linkedin:
        return linkedin
    name = (row.get("name") or "").strip().lower()
    return f"name:{name}" if name else None


def _merge_newcomers(shared: Any, newcomer_rows: list[dict[str, Any]],
                     writer: Any = None) -> None:
    """Survivorship append: genuinely-new rows are added (and written when
    incremental); rows whose canonical identity already exists are MERGED
    into the survivor (fill-not-overwrite + source list) instead of being
    discarded with their complementary metadata."""
    from enrichment.tam_flow import _row_merge_map  # noqa: F401 (self-ref guard)
    existing = _row_merge_map(shared.rows)
    for row in newcomer_rows:
        key = tam_identity_key(row)
        if key and key in existing:
            _merge_company_row(existing[key], row)
        else:
            shared.rows.append(row)
            if key:
                existing[key] = row
            if writer is not None:
                writer.writerow(row)
        if writer is not None and key and key in existing and existing[key] is not row:
            pass  # merged rows are rewritten wholesale at keyword/candidate pass


def _gl_seen_keys(rows: list[dict[str, Any]]) -> set[str]:
    """Canonical identity keys of already-collected rows (cross-source
    dedupe base). Legacy alias kept for call sites/tests."""
    return {k for k in (tam_identity_key(r) for r in rows) if k}


def _row_merge_map(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """identity key -> surviving row (for survivorship merges when a later
    provider rediscovers the same company)."""
    out: dict[str, dict[str, Any]] = {}
    for row in rows:
        k = tam_identity_key(row)
        if k and k not in out:
            out[k] = row
    return out


async def _blitz_pull(
    http: httpx.AsyncClient,
    *,
    job_id: str,
    company_filters: dict[str, Any],
    people_filters: dict[str, Any],
    budget: int,
    shared: _PullShared,
    exclude_domains: set[str],
    should_cancel: Optional[Callable[[], bool]],
    on_progress: Optional[Callable[[dict[str, Any]], Any]],
    write: bool,
    writer: csv.DictWriter,
    csv_file: Any,
) -> None:
    """One tam-by-people pagination loop — a single query variant.

    Appends up to ``budget`` new rows to ``shared.rows`` (deduped across
    variants when ``shared.dedupe`` is set), persists the cursor per page,
    and writes rows incrementally unless ``write`` is False (ranked runs
    buffer rows and write the scored, sorted export at the end). Every loop
    guard of the original inline loop is preserved: cancel check, the
    TAM_MAX_PAGES hard cap, the strict-enum 422 -> keywords fallback, and
    the consecutive-empty-page break.
    """
    filters = dict(company_filters)
    industry_fallback_used = False
    cursor: Optional[str] = None
    consecutive_empty_pages = 0
    added = 0

    while True:
        if should_cancel and should_cancel():
            shared.cancelled = True
            logger.info(
                "TAM job %s cancelled after %d pages (%d companies)",
                job_id, shared.pages, len(shared.rows),
            )
            break

        if shared.pages >= TAM_MAX_PAGES:
            # Cursor-cycling server bug guard: without this the loop
            # would fetch forever (heartbeat keeps the job alive,
            # job_events grows unbounded). Keep everything written.
            logger.warning(
                "TAM job %s hit the %d-page hard cap (%d companies, "
                "cursor still outstanding) — stopping the pull",
                job_id, TAM_MAX_PAGES, len(shared.rows),
            )
            break

        try:
            page = await blitz_client.tam_by_people(
                http,
                company_filters=filters,
                people_filters=people_filters,
                max_results=TAM_PAGE_SIZE,
                cursor=cursor,
            )
        except httpx.HTTPStatusError as http_err:
            status = getattr(http_err.response, "status_code", None)
            body = ""
            try:
                body = http_err.response.text or ""
            except Exception:
                pass
            if status == 422:
                rebuilt = _industry_to_keywords_on_422(
                    filters, body,
                    already_used=industry_fallback_used,
                )
                if rebuilt is not None:
                    industry_fallback_used = True
                    filters = rebuilt
                    logger.warning(
                        "TAM job %s: industry filter rejected by "
                        "Blitz's strict taxonomy — retrying as "
                        "keyword filter", job_id,
                    )
                    if on_progress:
                        try:
                            await _emit_progress(on_progress, {
                                "stage": "tam_filter_adjust",
                                "message": (
                                    "Industry filter converted to a "
                                    "keyword search (no exact match "
                                    "in the data provider's industry "
                                    "list) — continuing"
                                ),
                            })
                        except Exception:
                            pass
                    # Retry the same cursor; the rejected request
                    # did not count as a page (422 never bills).
                    continue
                raise _tam_validation_error(http_err) from http_err
            raise
        shared.pages += 1

        entries = page.get("results") or []
        remaining = budget - added
        for entry in entries[:max(remaining, 0)]:
            row = flatten_tam_company(entry)
            row_domain = (row.get("domain") or "").strip().lower()
            if row_domain and row_domain in exclude_domains:
                continue  # a seed company — never a lookalike result
            if shared.dedupe is not None:
                key = _row_dedupe_key(row)
                if key is None or key in shared.dedupe:
                    continue  # already collected by an earlier variant
                shared.dedupe.add(key)
            shared.rows.append(row)
            added += 1
            if write:
                writer.writerow(row)
        # Per-page flush + fsync so a running job is live-downloadable
        # and a crash/cancel never loses completed pages (mirrors the
        # Flow-1 incremental writer). Skipped for buffered (ranked) writes.
        if write:
            csv_file.flush()
            await asyncio.to_thread(os.fsync, csv_file.fileno())

        consecutive_empty_pages = consecutive_empty_pages + 1 if not entries else 0

        cursor = page.get("cursor") or None
        shared.cursor = cursor
        save_tam_progress(
            job_id,
            cursor=cursor,
            rows_written=len(shared.rows),
            pages=shared.pages,
        )
        # Live result-count on the job row so the Jobs page card
        # counts up while the pull runs (best-effort: a transient
        # SQLite hiccup must not kill a long pull).
        try:
            job_store.get_store().update_result_count(job_id, len(shared.rows))
        except Exception as count_err:
            logger.debug(
                "TAM per-page result-count update failed for %s: %s",
                job_id, count_err,
            )
        if on_progress:
            try:
                await _emit_progress(on_progress, {
                    "stage": "tam_page",
                    "page": shared.pages,
                    "companies_found": len(shared.rows),
                    "has_next_page": bool(cursor),
                    "message": (
                        f"TAM page {shared.pages}: {len(shared.rows)} companies so far"
                    ),
                })
            except Exception as prog_err:
                logger.error(
                    "TAM progress callback failed for %s: %s",
                    job_id, prog_err,
                )

        if cursor is None:
            break
        if consecutive_empty_pages >= TAM_EMPTY_PAGE_LIMIT:
            # Server keeps returning a cursor with zero results —
            # treat as exhaustion instead of an unbounded request
            # loop. Everything written so far is kept.
            logger.warning(
                "TAM job %s saw %d consecutive empty pages "
                "(%d companies kept) — stopping the pull",
                job_id, TAM_EMPTY_PAGE_LIMIT, len(shared.rows),
            )
            break
        if added >= budget:
            break


async def run_tam_flow(
    job_id: str,
    params: dict[str, Any],
    on_progress: Optional[Callable[[dict[str, Any]], Any]] = None,
) -> dict[str, Any]:
    """Run the TAM-by-People retrieval for ``job_id``.

    Args:
        job_id: enrichment job row this run belongs to (already created and
            set 'running' by the route-level skeleton).
        params: validated request params:
            - company_filters / people_filters: whitelisted Blitz filter
              payloads (built by the route models — never raw client dicts).
            - max_companies: budget ceiling (clamped to TAM_MAX_COMPANIES;
              fanned-out runs are additionally capped at
              LOOKALIKE_MAX_CANDIDATES).
            - rank_seeds / query_plan (Lookalike 2.0): seed profile dicts +
              the fan-out plan from ``lookalike.build_query_plan``. When
              present, retrieval runs one query per plan industry plus a
              keywords-only query, and the export is scored + sorted by
              ``tam_ranker.rank_rows`` (rows buffer in memory; the CSV is
              written once, best-match first).
            - create_enrichment_job: chain a Flow-1 job on completion.
            - user_id: job owner (used by the chain).
            - titles / max_decision_makers / providers / exact_titles: chain
              parameters for the Flow-1 job.
            - output_dir: optional output directory override (tests).
            - should_cancel: sync ``() -> bool`` checked between pages.
        on_progress: callback invoked once per page (SSE event payload).

    Returns:
        ``{"status": "done"|"cancelled", "companies_found": N, "pages": N,
        "csv_path": str, "capped": bool, "chained_job_id"? , "chain_skipped"?}``

    Cancel semantics: checked between pages; a cancelled run keeps whatever
        rows already flushed (partial CSV; ranked runs score + sort whatever
        was collected before the cancel) and reports status 'cancelled'.

    Loop guards (safety): the pull hard-stops at ``TAM_MAX_PAGES`` pages
        (default 400, env ``TAM_MAX_PAGES``) and after ``TAM_EMPTY_PAGE_LIMIT``
        consecutive empty pages — both keep every row already written and
        leave ``capped`` true when a cursor was still outstanding.
    """
    company_filters: dict[str, Any] = dict(params.get("company_filters") or {})
    people_filters: dict[str, Any] = dict(params.get("people_filters") or {})
    max_companies = min(
        int(params.get("max_companies") or 1000), TAM_MAX_COMPANIES
    )
    output_dir = Path(params.get("output_dir") or OUTPUT_DIR)
    should_cancel: Optional[Callable[[], bool]] = params.get("should_cancel")
    sources = [s for s in (params.get("sources") or ["blitz"])
               if s in ("blitz", "getleads", "quickenrich", "leadocean")] or ["blitz"]
    exclude_domains = set(params.get("exclude_domains") or [])

    rank_seeds = [s for s in (params.get("rank_seeds") or []) if isinstance(s, dict)]
    query_plan: dict[str, Any] = params.get("query_plan") or {}
    ranked = bool(rank_seeds)
    fanout = ranked or bool(query_plan)
    overall_budget = min(max_companies, LOOKALIKE_MAX_CANDIDATES) if fanout else max_companies

    output_path = output_dir / f"{job_id}.csv"
    rows: list[dict[str, Any]] = []
    cursor: Optional[str] = None
    pages = 0
    cancelled = False

    output_dir.mkdir(parents=True, exist_ok=True)
    csv_file = open(output_path, "w", newline="", encoding="utf-8")
    try:
        writer = csv.DictWriter(
            csv_file, fieldnames=list(TAM_CSV_COLUMNS), extrasaction="ignore"
        )
        writer.writeheader()
        csv_file.flush()

        getleads_credits_used = 0
        backup_stats: dict[str, int] = {}
        async with httpx.AsyncClient() as http:
            shared = _PullShared(rows=rows, dedupe=set() if fanout else None)
            blitz_unavailable = False
            budget_mode = str(params.get("budget_mode") or "sequential")
            adaptive = budget_mode == "adaptive"
            allocations = _adaptive_allocations(sources, overall_budget) if adaptive else {}
            qualified_count = lambda: sum(1 for r in shared.rows if r.get("icp_status") != "candidate") if False else len(shared.rows)  # pre-qualification count = unique rows
            round1_yield: dict[str, int] = {}
            # Runtime filter notes must exist BEFORE the cascade: the
            # getleads leg records its failure note mid-cascade (below);
            # a leg error used to raise UnboundLocalError and fail the
            # whole TAM job instead of recording the note.
            filter_notes_runtime: list[str] = []
            provider_stats: dict[str, dict[str, Any]] = {
                src: {"selected": True, "executed": False, "raw": 0, "error": None,
                      "pages": 0, "notes": []}
                for src in ("blitz", "getleads", "quickenrich", "leadocean") if src in sources}
            if "blitz" in sources:
                variants = (
                    tam_ranker.build_blitz_variants(company_filters, query_plan)
                    if fanout else []
                )
                if variants:
                    total_variants = len(variants)
                    for index, (label, variant_filters) in enumerate(variants, 1):
                        if shared.cancelled:
                            break
                        remaining_budget = overall_budget - len(shared.rows)
                        if remaining_budget <= 0:
                            break
                        budget = min(
                            FANOUT_PER_QUERY_CAP,
                            tam_ranker.split_fanout_budget(
                                remaining_budget, total_variants - index + 1
                            ),
                            # Adaptive round 1: blitz is bounded to its fair
                            # share like every other provider (first-runner
                            # starvation fix, live-canary-verified need).
                            allocations.get("blitz", overall_budget) if adaptive else overall_budget,
                        )
                        if on_progress:
                            try:
                                await _emit_progress(on_progress, {
                                    "stage": "tam_fanout",
                                    "variant": index,
                                    "variants": total_variants,
                                    "message": (
                                        f"fan-out query {index}/{total_variants}: "
                                        f"{label}"
                                    ),
                                })
                            except Exception:
                                pass
                        try:
                            await _blitz_pull(
                                http,
                                job_id=job_id,
                                company_filters=variant_filters,
                                people_filters=people_filters,
                                budget=budget,
                                shared=shared,
                                exclude_domains=exclude_domains,
                                should_cancel=should_cancel,
                                on_progress=on_progress,
                                write=not ranked,
                                writer=writer,
                                csv_file=csv_file,
                            )
                        except CircuitBreakerError:
                            blitz_unavailable = True
                            logger.warning(
                                "TAM job %s: blitz circuit open mid-fanout "
                                "(variant %d/%d) — continuing with %d companies",
                                job_id, index, total_variants, len(shared.rows),
                            )
                            break
                else:
                    try:
                        await _blitz_pull(
                            http,
                            job_id=job_id,
                            company_filters=company_filters,
                            people_filters=people_filters,
                            budget=(allocations.get("blitz", overall_budget)
                                     if adaptive else overall_budget),
                            shared=shared,
                            exclude_domains=exclude_domains,
                            should_cancel=should_cancel,
                            on_progress=on_progress,
                            write=not ranked,
                            writer=writer,
                            csv_file=csv_file,
                        )
                    except CircuitBreakerError:
                        blitz_unavailable = True
                        logger.warning(
                            "TAM job %s: blitz circuit open before first page — "
                            "blitz leg unavailable", job_id,
                        )
            if "blitz" in sources:
                round1_yield.setdefault("blitz", len(shared.rows))
                if provider_stats.get("blitz"):
                    provider_stats["blitz"].update(executed=True, raw=len(shared.rows), pages=shared.pages)

            cancelled = shared.cancelled
            pages = shared.pages
            cursor = shared.cursor

            getleads_credits_used = 0
            # Company-type filters (Privately Held / Self-Employed …) are
            # Blitz-source-only: GetLeads' search dataset has no
            # ownership-type column (live-verified 2026-10-07). Skip the leg
            # rather than silently diluting a typed TAM with companies the
            # user filtered out. (getleads-only + type is refused at request
            # time — tam_routes — so 'both' runs land here with Blitz rows.)
            getleads_skipped_reason = ""
            if "getleads" in sources and company_filters.get("type"):
                getleads_skipped_reason = "company_type_filter"
                logger.info(
                    "TAM %s: company-type filter set — GetLeads leg skipped "
                    "(no ownership-type column on GetLeads; Blitz rows only)",
                    job_id,
                )
                if blitz_unavailable and not shared.rows:
                    raise RuntimeError(
                        "Blitz is temporarily unavailable (rate-limit circuit "
                        "breaker open) and these filters have no GetLeads "
                        "equivalent (company-type is Blitz-only). Retry in "
                        "~1 minute, or remove the Type filter / switch Source "
                        "to GetLeads."
                    )
            elif "getleads" in sources and len(shared.rows) < max_companies:
                _pre_gl = len(shared.rows)
                gl_variants = (
                    tam_ranker.build_getleads_variants(
                        params.get("getleads_filters") or {}, query_plan
                    )
                    if fanout
                    else [("getleads", params.get("getleads_filters") or {})]
                )
                # An empty-filters variant is dropped: an untargeted GL pull
                # is 1 credit per random contact — the exact "random mix"
                # the lookalike guard exists to prevent.
                gl_variants = [(lbl, f) for lbl, f in gl_variants if f]
                remaining_credits = GETLEADS_LOOKALIKE_MAX_CREDITS
                total_gl = len(gl_variants)
                for index, (_label, gl_filters) in enumerate(gl_variants, 1):
                    if len(shared.rows) >= max_companies or remaining_credits <= 0:
                        break
                    remaining_needed = overall_budget - len(shared.rows)
                    needed = (
                        tam_ranker.split_fanout_budget(
                            remaining_needed, total_gl - index + 1
                        )
                        if fanout else remaining_needed
                    )
                    if adaptive:
                        # Round-1 fair share (2026-11-28): GL previously pulled
                        # a full unclamped page (~50-100 contacts > its share),
                        # starving LeadOcean of budget in 4-source runs.
                        needed = min(needed, allocations.get("getleads", needed))
                    gl_rows, credits, gl_error = await _getleads_company_pull(
                        http,
                        getleads_filters=gl_filters,
                        needed=needed,
                        existing_domains=_gl_seen_keys(shared.rows),
                        exclude_domains=exclude_domains,
                        credits_cap=remaining_credits,
                    )
                    _merge_newcomers(shared, gl_rows, writer if not ranked else None)
                    round1_yield["getleads"] = len(shared.rows) - _pre_gl
                    provider_stats["getleads"].update(
                        executed=True, raw=provider_stats["getleads"]["raw"] + len(gl_rows),
                        pages=provider_stats["getleads"]["pages"] + 1)
                    remaining_credits -= credits
                    getleads_credits_used += credits
                    if gl_error:
                        filter_notes_runtime.append(
                            f"getleads: request FAILED ({gl_error.get('error')}) — "
                            "zero contribution is a failure, not an empty result")
                    if on_progress and gl_rows:
                        try:
                            await _emit_progress(on_progress, {
                                "stage": "tam_getleads",
                                "message": (
                                    f"GetLeads leg: +{len(gl_rows)} companies "
                                    f"({getleads_credits_used} credits)"
                                ),
                                "getleads_companies": len(gl_rows),
                                "getleads_credits_used": getleads_credits_used,
                            })
                        except Exception:
                            pass
                if not ranked:
                    csv_file.flush()

            # QuickEnrich + LeadOcean discovery legs (2026-11-11): the
            # unlimited-plan company finders. QE contact-finder gives true
            # "companies employing matching people" when titles are set; LO
            # companies/search adds firmographic breadth on the 25M/mo
            # search window (both row/page-capped in tam_legs).
            if "quickenrich" in sources and len(shared.rows) < max_companies:
                _pre_qe = len(shared.rows)
                _qe_need = (overall_budget - len(shared.rows))
                if adaptive:
                    _qe_need = min(_qe_need, allocations.get("quickenrich", _qe_need))
                qe_rows, qe_pages = await tam_legs.quickenrich_company_pull(
                    http, company_filters, people_filters,
                    needed=max(0, _qe_need),
                    existing_keys=_gl_seen_keys(shared.rows),
                    exclude_domains=exclude_domains,
                )
                _merge_newcomers(shared, qe_rows, writer if not ranked else None)
                round1_yield["quickenrich"] = len(shared.rows) - _pre_qe
                provider_stats["quickenrich"].update(
                    executed=True, raw=provider_stats["quickenrich"]["raw"] + len(qe_rows),
                    pages=qe_pages)
                if qe_rows:
                    logger.info("TAM %s: QuickEnrich leg +%d companies (%d pages)",
                                job_id, len(qe_rows), qe_pages)
            if "leadocean" in sources and len(shared.rows) < max_companies:
                _pre_lo = len(shared.rows)
                _lo_need = (overall_budget - len(shared.rows))
                if adaptive:
                    _lo_need = min(_lo_need, allocations.get("leadocean", _lo_need))
                lo_rows, lo_pages = await tam_legs.leadocean_company_pull(
                    http, company_filters,
                    needed=max(0, _lo_need),
                    existing_keys=_gl_seen_keys(shared.rows),
                    exclude_domains=exclude_domains,
                )
                _merge_newcomers(shared, lo_rows, writer if not ranked else None)
                round1_yield["leadocean"] = len(shared.rows) - _pre_lo
                provider_stats["leadocean"].update(
                    executed=True, raw=provider_stats["leadocean"]["raw"] + len(lo_rows),
                    pages=lo_pages)
                if lo_rows:
                    logger.info("TAM %s: LeadOcean leg +%d companies (%d pages)",
                                job_id, len(lo_rows), lo_pages)

            # TAM V2 keyword provenance + unknown-data policy: mark each row
            # confirmed/unverified, locally drop exclusion hits from sources
            # without a native company-keyword filter, then rewrite the CSV so
            # every row carries keyword_match (mid-run partials show blanks —
            # restval='' — until this pass completes).
            # Round 2 (adaptive only): bounded redistribution of the deficit
            # to providers that produced incremental unique rows in round 1
            # and still have retrieval capacity (pull caps enforce bounds).
            if adaptive and len(shared.rows) < max_companies:
                _needs = {
                    "quickenrich": allocations.get("quickenrich", 0),
                    "leadocean": allocations.get("leadocean", 0),
                    # 2026-12-01 TAM coverage fix: GetLeads produced rows in
                    # round 1 but is excluded from round-2 redistribution —
                    # add it so unused budget flows back when it has capacity
                    # (bounded by the remaining GETLEADS credit budget).
                    "getleads": allocations.get("getleads", 0),
                }
                if shared.cursor:
                    # Blitz stopped mid-cursor under its round-1 clamp —
                    # eligible for a round-2 top-up like the others.
                    _needs["blitz"] = overall_budget
                top_ups = _redistribution(_needs, round1_yield,
                                          len(shared.rows), overall_budget)
                for src, extra in top_ups.items():
                    if extra <= 0 or len(shared.rows) >= max_companies:
                        continue
                    _pre2 = len(shared.rows)
                    if src == "quickenrich":
                        r2, p2 = await tam_legs.quickenrich_company_pull(
                            http, company_filters, people_filters,
                            needed=extra, existing_keys=_gl_seen_keys(shared.rows),
                            exclude_domains=exclude_domains)
                    elif src == "blitz":
                        # _blitz_pull returns None (it writes into shared) —
                        # measure the diff instead of unpacking its result.
                        _pre_blitz2 = len(shared.rows)
                        try:
                            await _blitz_pull(
                                http, job_id=job_id, company_filters=company_filters,
                                people_filters=people_filters, budget=extra, shared=shared,
                                exclude_domains=exclude_domains, should_cancel=should_cancel,
                                on_progress=on_progress, write=False,
                                writer=None, csv_file=csv_file,
                            )
                        except CircuitBreakerError:
                            pass
                        r2 = shared.rows[_pre_blitz2:]
                        # The round-2 pull re-walks the cursor and can re-emit
                        # rows round 1 already collected — drop exact identity
                        # duplicates (first occurrence wins).
                        _seen2 = _gl_seen_keys(shared.rows[:_pre_blitz2])
                        r2 = [r for r in r2 if (k := tam_identity_key(r)) is None or k not in _seen2]
                        del shared.rows[_pre_blitz2:]
                        _merge_newcomers(shared, r2, writer if not ranked else None)
                        p2 = 0
                    elif src == "getleads":
                        # 2026-12-01: round-2 GetLeads top-up. The search API
                        # returns max ~100 contacts per query regardless of
                        # inventory; splitting by individual size band gets
                        # independent result sets (live-verified). Bounded by
                        # the remaining credit budget.
                        from enrichment.lookalike import to_getleads_band
                        _gl_bands = [b for b in (
                            to_getleads_band(r) for r in (company_filters.get("employee_range") or [])
                        ) if b]
                        if not _gl_bands:
                            _gl_bands = ["11 to 50", "51 to 200", "201 to 500"]
                        r2 = []
                        p2 = 0
                        for _band in _gl_bands:
                            if len(r2) >= extra or getleads_credits_used >= GETLEADS_LOOKALIKE_MAX_CREDITS:
                                break
                            _band_filters = dict(params.get("getleads_filters") or {})
                            _band_filters["company_size"] = [_band]
                            _br, _bc, _berr = await tam_legs._getleads_company_pull(
                                http,
                                getleads_filters=_band_filters,
                                needed=extra - len(r2),
                                existing_domains=_gl_seen_keys(shared.rows),
                                exclude_domains=exclude_domains,
                                credits_cap=GETLEADS_LOOKALIKE_MAX_CREDITS - getleads_credits_used,
                            )
                            getleads_credits_used += _bc
                            r2.extend(_br)
                            p2 += 1
                    else:
                        r2, p2 = await tam_legs.leadocean_company_pull(
                            http, company_filters, needed=extra,
                            existing_keys=_gl_seen_keys(shared.rows),
                            exclude_domains=exclude_domains)
                    _merge_newcomers(shared, r2, writer if not ranked else None)
                    provider_stats[src].update(
                        raw=provider_stats[src]["raw"] + len(r2),
                        pages=provider_stats[src]["pages"] + p2,
                        notes=provider_stats[src]["notes"] + [f"round-2 top-up +{len(shared.rows) - _pre2}"])

            keyword_stats = None
            filter_notes: list[str] = []

            # Row qualification (stage 2): every row gets icp_status based on
            # which requested dimensions ITS source could enforce (or that a
            # local check confirmed). qualified = chainable; candidate = kept
            # in the CSV, excluded from chaining, reported separately.
            icp_counts = {"qualified": 0, "candidate": 0}
            for row in shared.rows:
                primary = (row.get("sources") or row.get("source") or "").split(";")[0]
                unv = set(provider_unverified_dims(primary, company_filters, people_filters))
                # keyword dimension: a native/locally confirmed match clears it
                if "keywords" in unv and row.get("keyword_match") == "confirmed":
                    unv.discard("keywords")
                # size dimension: QE rows tagged size_unverified never clear it
                if row.get("size_unverified"):
                    unv.add("size")
                # keyword dimension: QE's industry-enum fallback merged the
                # industry terms INTO the keyword filter — a "confirmed" match
                # there may match only the industry terms, not the keywords.
                if row.get("kw_approximate"):
                    unv.add("keywords")
                row["unverified_dims"] = ";".join(sorted(unv))
                row["icp_status"] = "candidate" if unv else "qualified"
                icp_counts[row["icp_status"]] += 1
                # matched_people basis (default placeholder for synthetic 1s)
                if not row.get("matched_people_basis"):
                    titles = bool(_kw_values(people_filters.get("job_title"))
                                  or people_filters.get("job_title_include"))
                    row["matched_people_basis"] = "lower_bound" if (titles and int(row.get("matched_people") or 0) >= 1) else "placeholder"
            for src in sources:
                _dims = provider_unverified_dims(src, company_filters, people_filters)
                if _dims:
                    filter_notes.append(
                        f"{src}: cannot enforce {_dims} — its rows are kept as "
                        "'candidate' (unverified), never counted as qualified")
            _kw_inc = _kw_values(company_filters.get("keywords"))
            _kw_exc = list(_kw_includes({}) ) and [] or _kw_excludes(company_filters.get("keywords"))
            if _kw_inc or _kw_exc:
                _native = _native_keyword_sources(sources, people_filters)
                keyword_stats = _apply_keyword_provenance(
                    shared.rows, _kw_inc, _kw_exc, _native)
            if not ranked and (keyword_stats is not None or icp_counts["candidate"] or sources):
                # Final rewrite once with qualification + keyword marks +
                # merged survivorship fields (mid-run partials carry blanks).
                csv_file.seek(0)
                csv_file.truncate()
                writer.writeheader()
                for row in shared.rows:
                    writer.writerow(row)
                csv_file.flush()
                await asyncio.to_thread(os.fsync, csv_file.fileno())
                logger.info("TAM %s keyword policy: %s | icp: %s", job_id, keyword_stats, icp_counts)

            if blitz_unavailable and not shared.rows:
                # AFTER the fallback: no leg produced anything — this is NOT
                # a legitimate zero result; fail retryably with options.
                raise RuntimeError(
                    "Blitz is temporarily unavailable (rate-limit circuit "
                    "breaker open) and the GetLeads fallback produced no "
                    "companies for these filters. Retry in ~1 minute; or "
                    "switch Source to GetLeads with company filters it "
                    "supports (industry/size/country/titles)."
                )

            rows = shared.rows

            # Ranked export: score every buffered candidate against the
            # seeds, sort best-match first, write once. Runs for cancelled
            # pulls too — the buffered rows are real data and partial
            # downloads stay interpretable (scored, sorted).
            if ranked and rows:
                rows = tam_ranker.rank_rows(rows, rank_seeds, query_plan)
                for row in rows:
                    writer.writerow(row)
                csv_file.flush()
                await asyncio.to_thread(os.fsync, csv_file.fileno())
                try:
                    job_store.get_store().update_result_count(job_id, len(rows))
                except Exception as count_err:
                    logger.debug(
                        "TAM ranked result-count update failed for %s: %s",
                        job_id, count_err,
                    )
                if on_progress:
                    try:
                        await _emit_progress(on_progress, {
                            "stage": "tam_ranked",
                            "message": (
                                f"Ranked {len(rows)} companies by similarity "
                                f"to your examples"
                            ),
                            "companies_found": len(rows),
                        })
                    except Exception:
                        pass

            # Backup every discovered company into the Contacts DB — same
            # system of record the enrichment waterfall writes to. Runs for
            # cancelled pulls too: the rows already flushed are real data.
            backup_stats = await _backup_companies_to_contacts_db(http, rows)
            if on_progress:
                try:
                    await _emit_progress(on_progress, {
                        "stage": "tam_backup",
                        "message": (
                            f"Saved {backup_stats['companies_backed_up']} "
                            f"companies to the contacts database"
                        ),
                        **backup_stats,
                    })
                except Exception as prog_err:
                    logger.error(
                        "TAM backup progress callback failed for %s: %s",
                        job_id, prog_err,
                    )
    finally:
        csv_file.close()

    store = job_store.get_store()
    store.update_result_count(job_id, len(rows))

    summary: dict[str, Any] = {
        "status": "cancelled" if cancelled else "done",
        "companies_found": len(rows),
        "pages": pages,
        "csv_path": str(output_path),
        "capped": not cancelled and cursor is not None,
        "sources": sources,
        # TAM V2 (2026-11-26): keyword-enforcement stats + per-source filter
        # limitations (surfaced, never silently ignored).
        "icp_stats": icp_counts,
        "budget_mode": budget_mode,
        "provider_stats": {
            src: {**st, "contributed_unique": round1_yield.get(src, 0)}
            for src, st in provider_stats.items()
        },
        **({"keyword_stats": keyword_stats,
            "filter_notes": filter_notes + filter_notes_runtime}
           if (keyword_stats or filter_notes or filter_notes_runtime) else {}),
        # Honest coverage: a breaker-open run completed on GetLeads only —
        # labeled, never presented as full-coverage Blitz results.
        **({"coverage": "degraded: blitz unavailable (rate-limit circuit "
                        "breaker open) — GetLeads leg only",
            "blitz_unavailable": True}
           if blitz_unavailable else {}),
        "getleads_credits_used": getleads_credits_used if "getleads" in sources else 0,
        **({"getleads_skipped": getleads_skipped_reason} if getleads_skipped_reason else {}),
        **backup_stats,
    }

    if cancelled:
        return summary

    if params.get("create_enrichment_job"):
        try:
            chain_result = create_chained_enrichment_job(
                job_id,
                params.get("user_id") or "",
                rows,
                titles=params.get("titles"),
                max_decision_makers=int(params.get("max_decision_makers") or 5),
                providers=params.get("providers"),
                exact_titles=bool(params.get("exact_titles")),
                tam_display_name=params.get("display_name") or "",
            )
            return {**summary, **chain_result}
        except Exception as chain_err:
            # The TAM export itself is complete and safe; a chain failure must
            # not lose it. Surface the reason and keep status 'done'.
            logger.exception("TAM job %s chain creation failed: %s", job_id, chain_err)
            return {**summary, "chain_skipped": f"chain_error: {chain_err}"}

    return summary


async def _emit_progress(
    on_progress: Callable[[dict[str, Any]], Any],
    event: dict[str, Any],
) -> None:
    """Invoke a sync-or-async on_progress callback with one event."""
    result = on_progress(event)
    if asyncio.iscoroutine(result):
        await result
