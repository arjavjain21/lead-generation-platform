"""TAM-by-People flow API — POST /api/enrichment/flows/tam (new Flow 2).

Kicks off a background TAM job that pages through Blitz
``/v2/company/tam-by-people`` with whitelisted company + people filters and
writes an incremental company CSV. Job status / SSE / download reuse the
generic enrichment endpoints (``/api/enrichment/jobs``,
``/api/enrichment/stream/{job_id}``, ``/api/enrichment/jobs/{job_id}``,
``.../download``) — the TAM job is a plain ``job_type='enrichment'`` row.

Filter whitelisting: the request models below enumerate every filter this
surface forwards; both filter models are ``extra="forbid"`` so an unknown
key is a 422 with a clear error instead of a silently-dropped or
forwarded-raw field. The Blitz payload is built ONLY from these known
fields (``to_payload``), never from a raw client dict.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field, field_validator

from enrichment import job_store
from enrichment import lookalike
from enrichment import list_builder
from enrichment import tam_flow
from enrichment.routes import _active_jobs, _cancelled_jobs, _job_signals
from shared import auth

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/enrichment", tags=["enrichment"])

# Blitz job_level taxonomy (verified against the blitz-api-py SDK enums).
# Exact-match only: a typo returns a clear 422, not a silent empty search.
_VALID_JOB_LEVELS = frozenset({"C-Team", "Director", "Manager", "Other", "Staff", "VP"})


# ---------------------------------------------------------------------------
# Filter payload helpers (pure, no mutation)
# ---------------------------------------------------------------------------

def _keyword_payload(
    include: Optional[list[str]], exclude: Optional[list[str]]
) -> Optional[dict[str, Any]]:
    """Build a Blitz KeywordFilter {include, exclude} from optional lists."""
    payload: dict[str, Any] = {}
    if include:
        payload["include"] = list(include)
    if exclude:
        payload["exclude"] = list(exclude)
    return payload or None


def _range_payload(
    min_value: Optional[int], max_value: Optional[int]
) -> Optional[dict[str, Any]]:
    """Build a Blitz RangeFilter {min, max} from optional bounds."""
    payload: dict[str, Any] = {}
    if min_value is not None:
        payload["min"] = min_value
    if max_value is not None:
        payload["max"] = max_value
    return payload or None


# ---------------------------------------------------------------------------
# Request models
# ---------------------------------------------------------------------------

class TamCompanyFilters(BaseModel):
    """Company-side TAM filters — maps 1:1 onto the Blitz CompanyFilter
    surface accepted by ``/v2/company/tam-by-people``.

    Every field is optional; ``to_payload()`` emits only the set ones.
    ``extra="forbid"`` so unknown keys 422 instead of being forwarded.
    """
    model_config = ConfigDict(extra="forbid")

    # Restrict the TAM to specific company LinkedIn pages (max 50).
    linkedin_url: Optional[list[str]] = Field(None, max_length=50)
    # Company-name keyword include/exclude.
    name_include: Optional[list[str]] = None
    name_exclude: Optional[list[str]] = None
    # Fixed industry taxonomy include/exclude.
    industry_include: Optional[list[str]] = None
    industry_exclude: Optional[list[str]] = None
    # Company type include/exclude (e.g. "Privately Held", "Public Company").
    type_include: Optional[list[str]] = None
    type_exclude: Optional[list[str]] = None
    # LinkedIn size-band labels (e.g. "11-50", "51-200").
    employee_range: Optional[list[str]] = None
    # Exact headcount bounds (numeric; use employee_range for bands).
    employee_count_min: Optional[int] = Field(None, ge=0)
    employee_count_max: Optional[int] = Field(None, ge=0)
    # Minimum LinkedIn follower count.
    min_linkedin_followers: Optional[int] = Field(None, ge=0)
    # Estimated revenue bounds (USD).
    revenue_min: Optional[int] = Field(None, ge=0)
    revenue_max: Optional[int] = Field(None, ge=0)
    # Free-text keyword include/exclude over the company profile.
    keywords_include: Optional[list[str]] = None
    keywords_exclude: Optional[list[str]] = None
    # Founding year bounds.
    founded_year_min: Optional[int] = Field(None, ge=0)
    founded_year_max: Optional[int] = Field(None, ge=0)
    # Headquarters location filters (nested under hq in the Blitz payload).
    hq_country_code: Optional[list[str]] = None
    hq_continent: Optional[list[str]] = None
    hq_sales_region: Optional[list[str]] = None
    # Email-infrastructure (MX provider) include/exclude — Blitz
    # summer-followup release (live-verified 2026-10-15):
    # ``company.mx = {"provider": {"include": [...], "exclude": [...]}}``.
    # Known values (422-probed): google, microsoft, zoho, proofpoint,
    # mimecast, barracuda, yahoo, godaddy. Deliberately NOT enum-validated —
    # Blitz's list evolves and its own 422 names the allowed values.
    mx_providers_include: Optional[list[str]] = None
    mx_providers_exclude: Optional[list[str]] = None

    def to_payload(self) -> dict[str, Any]:
        """Build the Blitz CompanyFilter dict from the whitelisted fields."""
        payload: dict[str, Any] = {}
        if self.linkedin_url:
            payload["linkedin_url"] = list(self.linkedin_url)
        for include, exclude, key in (
            (self.name_include, self.name_exclude, "name"),
            (self.industry_include, self.industry_exclude, "industry"),
            (self.type_include, self.type_exclude, "type"),
            (self.keywords_include, self.keywords_exclude, "keywords"),
        ):
            keyword = _keyword_payload(include, exclude)
            if keyword:
                payload[key] = keyword
        if self.employee_range:
            payload["employee_range"] = list(self.employee_range)
        for min_value, max_value, key in (
            (self.employee_count_min, self.employee_count_max, "employee_count"),
            (self.revenue_min, self.revenue_max, "revenue"),
            (self.founded_year_min, self.founded_year_max, "founded_year"),
        ):
            rng = _range_payload(min_value, max_value)
            if rng:
                payload[key] = rng
        if self.min_linkedin_followers is not None:
            payload["min_linkedin_followers"] = self.min_linkedin_followers
        mx = _keyword_payload(self.mx_providers_include, self.mx_providers_exclude)
        if mx:
            payload["mx"] = {"provider": mx}
        hq: dict[str, Any] = {}
        if self.hq_country_code:
            hq["country_code"] = list(self.hq_country_code)
        if self.hq_continent:
            hq["continent"] = list(self.hq_continent)
        if self.hq_sales_region:
            hq["sales_region"] = list(self.hq_sales_region)
        if hq:
            payload["hq"] = hq
        return payload


class TamPeopleFilters(BaseModel):
    """People-side TAM filters — maps 1:1 onto the Blitz PeopleFilter surface
    accepted by ``/v2/company/tam-by-people``.

    Every field is optional; ``to_payload()`` emits only the set ones.
    ``extra="forbid"`` so unknown keys 422 instead of being forwarded.
    """
    model_config = ConfigDict(extra="forbid")

    # Job-title include/exclude. Wrap-free plain tokens are fuzzy; the
    # request-level exact_titles flag bracket-wraps them server-side.
    job_title_include: Optional[list[str]] = None
    job_title_exclude: Optional[list[str]] = None
    # Seniority levels — must be one of the Blitz job_level taxonomy.
    job_levels: Optional[list[str]] = None
    # Drop companies with fewer matched people than this (0-25).
    min_per_company: Optional[int] = Field(None, ge=0, le=25)
    # Person-location country codes (nested under location).
    location_country_code: Optional[list[str]] = None
    # Only people who changed jobs in the last 90 days — Blitz
    # summer-followup release (live-verified 2026-10-15, STRICT boolean:
    # 1/0 integers are rejected). None = filter not sent.
    is_recent_hire: Optional[bool] = None

    @field_validator("job_levels")
    @classmethod
    def _validate_job_levels(cls, value: Optional[list[str]]) -> Optional[list[str]]:
        """Reject unknown seniority values with a clear 422."""
        if value is None:
            return None
        invalid = [level for level in value if level not in _VALID_JOB_LEVELS]
        if invalid:
            raise ValueError(
                f"job_levels must be from {sorted(_VALID_JOB_LEVELS)}; got {invalid}"
            )
        return value

    def to_payload(self) -> dict[str, Any]:
        """Build the Blitz PeopleFilter dict from the whitelisted fields."""
        payload: dict[str, Any] = {}
        keyword = _keyword_payload(self.job_title_include, self.job_title_exclude)
        if keyword:
            payload["job_title"] = keyword
        if self.job_levels:
            payload["job_level"] = list(self.job_levels)
        if self.min_per_company is not None:
            payload["min_per_company"] = self.min_per_company
        if self.location_country_code:
            payload["location"] = {"country_code": list(self.location_country_code)}
        if self.is_recent_hire is not None:
            payload["is_recent_hire"] = self.is_recent_hire
        return payload


class TamRequest(BaseModel):
    """Request model for POST /flows/tam (TAM-by-People, new Flow 2).

    Fields:
        company: company-side filters (TamCompanyFilters).
        people: people-side filters (TamPeopleFilters).
        max_companies: budget ceiling on companies pulled (default 1000,
            hard cap 10000). Blitz bills 1 FUP record per returned result,
            so this is a cost ceiling, not just a page limit.
        create_enrichment_job: when True and the run found companies with
            domains, a Flow-1 domain-enrichment job is chained over them
            (same creation/execution path as /flows/domain-enrich).
        titles: titles for the chained Flow-1 job (max 50). Bracket-wrapped
            for exact matching when exact_titles is True.
        max_decision_makers: max contacts per domain in the chained job.
        providers: provider allowlist for the chained job (validated against
            list_builder.VALID_PROVIDERS; None = all enabled).
        exact_titles: send titles as exact ([CEO]) matches instead of fuzzy.
    """
    company: TamCompanyFilters = Field(default_factory=TamCompanyFilters)
    people: TamPeopleFilters = Field(default_factory=TamPeopleFilters)
    max_companies: int = Field(1000, ge=1, le=100_000)
    # Lookalike mode (2026-09-18): profile example companies and shape the
    # search around their shared traits. analyze_seeds=true returns the
    # profile WITHOUT creating a job (the UI chip panel); a run merges the
    # synthesized filters under the explicitly-requested ones (explicit wins).
    seed_companies: Optional[list[str]] = Field(None, min_length=1, max_length=lookalike.MAX_SEEDS)
    analyze_seeds: bool = False
    # Search source(s): blitz (default), getleads, or both.
    sources: Optional[list[str]] = None
    # Explicit acceptance of degraded (partial-source) TAM runs: when some
    # requested sources lack credentials, the submission is refused unless the
    # caller passes accept_degraded=true (incident requirement: never silently
    # run fewer providers than requested).
    accept_degraded: bool = False
    # All-source release (2026-11-26): "sequential" (default, legacy) fills
    # providers in order under one shared budget; "adaptive" gives every
    # eligible provider a guaranteed initial allocation, then redistributes
    # leftover budget in a second round to sources that produced incremental
    # unique QUALIFIED companies and still have retrieval capacity.
    budget_mode: str = "sequential"
    create_enrichment_job: bool = False
    titles: Optional[list[str]] = Field(None, max_length=50)
    max_decision_makers: int = Field(5, ge=1, le=25)
    providers: Optional[list[str]] = None
    exact_titles: bool = False


# ---------------------------------------------------------------------------
# Endpoint
# ---------------------------------------------------------------------------

def _tam_display_summary(req: "TamRequest") -> str:
    """One-line plain-language summary of what was submitted, for the job's
    display_name (Jobs page title). Kept short — first filter of each kind,
    ' · ' separated."""
    parts: list[str] = []
    titles = (req.people.job_title_include or [])[:2]
    parts.append("/".join(titles) if titles else "any role")
    industry = (req.company.industry_include or [])[:1]
    parts.append(industry[0] if industry else "any industry")
    size = (req.company.employee_range or [])[:1]
    parts.append(size[0] + " emp" if size else "any size")
    country = (req.company.hq_country_code or [])[:1]
    parts.append(country[0] if country else "all countries")
    kw = (req.company.keywords_include or [])
    if kw:
        parts.append("+" + "/".join(kw[:2]) + ("…" if len(kw) > 2 else ""))
    kw_x = (req.company.keywords_exclude or [])
    if kw_x:
        parts.append("−" + kw_x[0] + ("…" if len(kw_x) > 1 else ""))
    summary = " · ".join(parts)
    return summary[:120]


def _getleads_filters(req: "TamRequest", profile: dict[str, Any]) -> dict[str, Any]:
    """Build the GetLeads leg filters from the (already seed-merged) request.

    Bands convert back to GetLeads's '11 to 50' form; industries ride the
    LinkedIn taxonomy both sides share. Empty dict = unfiltered leg (the
    runner still caps it at GETLEADS_LOOKALIKE_MAX_CREDITS).

    Company OWNERSHIP TYPE (``type_include``) is deliberately absent:
    GetLeads' search dataset has no entity-type column (live-verified
    2026-10-07 — the filter 400s), so the runner SKIPS the GetLeads leg
    entirely when a type filter is set rather than silently diluting the
    TAM with public/nonprofit companies (see tam_flow)."""
    from enrichment.lookalike import to_getleads_band

    bands = [
        converted for converted in (
            to_getleads_band(b) for b in (req.company.employee_range or [])
        ) if converted
    ]
    if not bands and profile.get("size_band"):
        gl_band = to_getleads_band(profile["size_band"])
        bands = [gl_band] if gl_band else []
    filters: dict[str, Any] = {}
    if bands:
        filters["company_size"] = bands
    industries = req.company.industry_include or profile.get("industries") or []
    if industries:
        from enrichment.tam_legs import translate_industries
        filters["industries"] = translate_industries("getleads", list(industries))[:3]
    countries = req.company.hq_country_code or profile.get("countries") or []
    if countries:
        from enrichment.tam_legs import _gl_country_names
        converted, unmapped = _gl_country_names(list(countries))
        if converted:
            filters["countries"] = converted
        if unmapped:
            logger.warning(
                "TAM GetLeads leg: country code(s) %s have no GetLeads name "
                "mapping — dropped from that leg's filter", unmapped,
            )
    if req.people.job_title_include:
        filters["job_titles"] = list(req.people.job_title_include)
    return filters


@router.post("/flows/tam")
async def start_tam_flow(
    req: TamRequest,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(auth.get_current_user_with_api_key),
):
    """
    Flow 2 (new): TAM-by-People — persona + firmographic company discovery.

    Pages through Blitz tam-by-people with the given filters and writes an
    incremental company CSV. Optionally chains a Flow-1 enrichment job over
    the discovered domains when ``create_enrichment_job`` is true.

    Auth: same dependency as the other flow endpoints (JWT or API key).

    Cost: 1 Blitz FUP record per returned company; an empty page costs 0.
    ``max_companies`` caps the total (default 1000, hard cap 10000).
    """
    company_filters = req.company.to_payload()
    people_filters = req.people.to_payload()

    # --- Lookalike: resolve seeds, synthesize trait filters ---------------
    seed_domains: set[str] = set()
    seed_results: list[dict[str, Any]] = []
    seed_texts: list[str] = []
    profile: dict[str, Any] = {}
    query_plan: dict[str, Any] = {}
    rank_seeds: list[dict[str, Any]] = []
    if req.seed_companies:
        parsed = [lookalike.parse_seed(raw) for raw in req.seed_companies]
        parsed = [p for p in parsed if p["kind"] != "invalid"]
        if not parsed:
            raise HTTPException(
                status_code=400,
                detail="No usable example companies — paste domains "
                       "(acme.com) or LinkedIn company URLs.",
            )
        import httpx as _httpx
        async with _httpx.AsyncClient() as http:
            seed_results = [
                await lookalike.resolve_seed(http, p) for p in parsed
            ]
            # Lookalike 2.0: homepage text per resolved seed (parallel, never
            # raises) — the source of niche keywords + ranked scoring text.
            seed_texts = await lookalike.fetch_seed_homepage_texts(http, seed_results)
        seed_results = lookalike.attach_seed_texts(seed_results, seed_texts)
        profile = lookalike.synthesize_profile(seed_results)
        for seed in seed_results:
            if seed.get("resolved") and seed.get("domain"):
                seed_domains.add(seed["domain"].strip().lower())
        if not any(s.get("resolved") for s in seed_results):
            raise HTTPException(
                status_code=400,
                detail="We couldn't profile any of your example companies. "
                       "Try B2B companies with a working website or LinkedIn page.",
            )
        if req.analyze_seeds:
            profile = lookalike.merge_profile_keywords(profile, seed_texts)
            return {"ok": True, "seeds": seed_results, "profile": profile}
        # Merge synthesized filters UNDER explicit ones (explicit wins).
        if not company_filters.get("industry"):
            if profile.get("industries"):
                req.company.industry_include = list(profile["industries"])
                company_filters = req.company.to_payload()
        if profile.get("keywords"):
            merged_kw = set(req.company.keywords_include or []) | set(profile["keywords"])
            req.company.keywords_include = sorted(merged_kw)
            company_filters = req.company.to_payload()
        if not company_filters.get("employee_range") and profile.get("size_band"):
            req.company.employee_range = [profile["size_band"]]
            company_filters = req.company.to_payload()
        if not company_filters.get("hq") and profile.get("countries"):
            req.company.hq_country_code = list(profile["countries"])
            company_filters = req.company.to_payload()
        # Lookalike 2.0 query plan: fan out over ALL distinct seed industries
        # (fixes the majority-industry collapse for mixed-industry seeds) +
        # niche keywords from the homepage texts / niche box. The ranked
        # runner scores and sorts every candidate against the seeds.
        query_plan = lookalike.build_query_plan(
            seed_results,
            seed_texts,
            extra_keywords=list(req.company.keywords_include or []),
        )
        # Guard (2026-09-19, now a backstop): a lookalike run with NO industry
        # and NO keyword targeting — neither explicit, nor from the plan —
        # degrades to a size/geo-only search that returns a random industry
        # mix (live-seen: prediction-app seeds -> construction + hospitals +
        # law firms). Resolvable seeds normally guarantee the plan carries
        # industries or keywords; when truly nothing survives, refuse.
        if (
            not company_filters.get("industry")
            and not company_filters.get("keywords")
            and not query_plan.get("industries")
            and not query_plan.get("keywords")
        ):
            raise HTTPException(
                status_code=400,
                detail=(
                    "Your examples didn't share a clear industry or keywords, "
                    "so a lookalike search would return a random mix. Fix: "
                    "describe the niche in the 'What connects them' box (e.g. "
                    "'fantasy sports apps'), or switch to 'Search by filters' "
                    "and set the industry yourself."
                ),
            )
        rank_seeds = lookalike.rank_seed_payloads(seed_results)

    _KNOWN_SOURCES = ("blitz", "getleads", "quickenrich", "leadocean")
    sources = [s for s in (req.sources or ["blitz"]) if s in _KNOWN_SOURCES] or ["blitz"]
    # Submit-time readiness (2026-11-30 P0): TAM sources without credentials are
    # guaranteed zero-contribution -> reject with an actionable payload instead
    # of accepting a doomed job (incident: 4-source adaptive TAM failed loudly
    # at call time on the missing Blitz key).
    import os
    from enrichment import providers as _providers_mod
    _missing_src = _providers_mod.missing_credentials_for(sources)
    # Reject only when EVERY requested source lacks a credential (guaranteed
    # zero results). Partial coverage proceeds as degraded-but-functional; the
    # flow already labels zero-contribution legs per source.
    _available = [s for s in sources if s not in _missing_src]
    if _missing_src and os.environ.get("LISTBUILDING_SKIP_READINESS_GUARDS") != "1":
        if not _available:
            # Every requested source lacks a credential: guaranteed zero results.
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "providers_not_configured",
                    "message": "TAM job rejected: no requested discovery source has credentials.",
                    "missing": _missing_src,
                    "sources_requested": sources,
                    "action": "Configure these keys, or submit with sources that are configured.",
                },
            )
        if not req.accept_degraded:
            # Partial coverage is possible but degraded: require explicit consent.
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "degraded_sources_requires_acceptance",
                    "message": "Some requested discovery sources lack credentials. Re-submit with accept_degraded=true to run a partial-source TAM, or configure the missing keys.",
                    "missing": _missing_src,
                    "available_sources": _available,
                    "sources_requested": sources,
                },
            )
        raise HTTPException(
            status_code=409,
            detail={
                "error": "providers_not_configured",
                "message": "TAM job rejected before submission: discovery sources lack credentials.",
                "missing": _missing_src,
                "sources_requested": sources,
                "action": "Configure these keys, or submit with sources that are configured.",
            },
        )
    # Company-type filters (Privately Held / Self-Employed …) are
    # Blitz-source-only: GetLeads' search dataset has no ownership-type
    # column (live-verified 2026-10-07). With 'both', the runner SKIPS the
    # GetLeads leg (Blitz rows stand alone); with getleads-only there is no
    # leg left to run — refuse up front instead of billing a guaranteed zero.
    if req.company.type_include and sources == ["getleads"]:
        raise HTTPException(
            status_code=422,
            detail=(
                "Company type filter applies to the Blitz source only — "
                "GetLeads' data has no ownership-type field. Pick sources "
                "'Blitz' (or 'Both', where the GetLeads leg is skipped for "
                "typed searches), or drop the company type filter."
            ),
        )
    if not req.seed_companies and not company_filters and not people_filters:
        raise HTTPException(
            status_code=400,
            detail=(
                "At least one company or people filter is required — an "
                "unbounded TAM pull would bill up to max_companies Blitz "
                "records with no targeting."
            ),
        )

    if req.providers:
        invalid = [p for p in req.providers if p not in list_builder.VALID_PROVIDERS]
        if invalid:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"Invalid providers: {invalid}. "
                    f"Valid: {sorted(list_builder.VALID_PROVIDERS)}"
                ),
            )

    job_id = str(uuid.uuid4())
    store = job_store.get_store()
    # Human-readable identity: the Jobs page title comes from display_name
    # (what was submitted), the downloaded file from the timestamped filename.
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M")
    store.create_enrichment_job(
        job_id=job_id,
        user_id=current_user["user_id"],
        # total is the budget ceiling — the real count is unknown until the
        # cursor runs dry; processed tracks pages fetched.
        total=req.max_companies,
        tam_sources=",".join(sources),
        tam_budget_mode=req.budget_mode,
        filename=(f"lookalikes_{stamp}.csv" if req.seed_companies
                  else f"find_companies_{stamp}.csv"),
        domain_col="domain",
        original_filename=(f"lookalikes_{stamp}.csv" if req.seed_companies
                           else f"find_companies_{stamp}.csv"),
        max_results=req.max_decision_makers,
        selected_providers=req.providers,
        source_type="tam_flow",
        display_name=(
            (f"Lookalikes{' · ranked' if rank_seeds else ''} — "
             f"{lookalike.seeds_display_list(req.seed_companies)}"
             + (f" · {_tam_display_summary(req)}" if req.people.job_title_include else ""))
            if req.seed_companies
            else f"Find Companies — {_tam_display_summary(req)}"
        ),
    )

    _job_signals[job_id] = asyncio.Event()
    _active_jobs.add(job_id)

    def check_cancelled() -> bool:
        if job_id in _cancelled_jobs:
            return True
        return job_store.get_store().is_job_cancelled_or_abandoned(job_id)

    params: dict[str, Any] = {
        "company_filters": company_filters,
        "people_filters": people_filters,
        "max_companies": req.max_companies,
        "create_enrichment_job": req.create_enrichment_job,
        "user_id": current_user["user_id"],
        "titles": req.titles,
        "max_decision_makers": req.max_decision_makers,
        "providers": req.providers,
        "exact_titles": req.exact_titles,
        "display_name": _tam_display_summary(req),
        "sources": sources,
        "budget_mode": req.budget_mode,
        "exclude_domains": sorted(seed_domains),
        "getleads_filters": _getleads_filters(req, profile),
        # Lookalike 2.0 ranked mode: fan-out retrieval plan + seed profiles
        # the runner scores every candidate against (empty for plain runs).
        "query_plan": query_plan,
        "rank_seeds": rank_seeds,
        "should_cancel": check_cancelled,
    }

    background_tasks.add_task(_run_tam_job, job_id=job_id, params=params)

    logger.info(
        "TAM job %s queued for user %s (max_companies=%d, chain=%s)",
        job_id, current_user["user_id"], req.max_companies, req.create_enrichment_job,
    )
    return {
        "job_id": job_id,
        "flow": "tam",
        "total": req.max_companies,
    }


# ---------------------------------------------------------------------------
# Background runner (skeleton mirrors routes._run_domain_enrich_job)
# ---------------------------------------------------------------------------

async def _run_tam_job(job_id: str, params: dict[str, Any]) -> None:
    """Background task to run a TAM flow job.

    Skeleton copied from ``routes._run_domain_enrich_job``: set_running ->
    30s heartbeat loop -> on_progress with append_event + commit +
    ``_job_signals`` wake -> cancel/partial handling -> ``_mark_done_and_cleanup``.

    No contacts write-back: TAM output is companies, not contacts (the
    chained Flow-1 job does its own contacts_writer sync), so there is no
    ``_run_background_sync`` drain here.
    """
    store = job_store.get_store()
    store.set_running(job_id)
    # Initial heartbeat so the stale-job reaper doesn't mark us abandoned early.
    store.heartbeat(job_id)
    seq = [0]

    async def heartbeat_loop():
        try:
            while True:
                await asyncio.sleep(30)
                try:
                    job_store.get_store().heartbeat(job_id)
                except Exception as hb_err:
                    logger.warning("Heartbeat failed for %s: %s", job_id, hb_err)
        except asyncio.CancelledError:
            pass

    heartbeat_task = asyncio.create_task(heartbeat_loop())

    async def on_progress(event: dict[str, Any]):
        try:
            progress_store = job_store.get_store()
            progress_store.append_event(job_id, seq[0], event)
            progress_store.conn.commit()
            seq[0] += 1
            sig = _job_signals.get(job_id)
            if sig:
                sig.set()
                sig.clear()
        except Exception as prog_err:
            logger.error("Progress callback failed for job %s: %s", job_id, prog_err)

    try:
        summary = await tam_flow.run_tam_flow(job_id, params, on_progress=on_progress)

        if summary.get("status") == "cancelled":
            _cancelled_jobs.discard(job_id)
            output_path = Path(summary.get("csv_path") or "")
            has_partial = summary.get("companies_found", 0) > 0
            if has_partial and output_path.exists():
                store.set_status(job_id, "partial")
                try:
                    store.set_partial_output_path(job_id, str(output_path))
                except Exception as partial_err:
                    logger.warning(
                        "Job %s: set_partial_output_path failed: %s",
                        job_id, partial_err,
                    )
                logger.info(
                    "TAM job %s stopped mid-run: partial CSV at %s (%d companies)",
                    job_id, output_path, summary.get("companies_found", 0),
                )
            else:
                store.set_failed(job_id, "Job was cancelled by user.")
                logger.info(
                    "TAM job %s cancelled before any companies completed", job_id
                )
            return

        output_path = Path(summary["csv_path"])
        store._mark_done_and_cleanup(job_id, output_path)
        logger.info(
            "TAM job %s completed: %d companies over %d pages (csv=%s)",
            job_id, summary.get("companies_found", 0),
            summary.get("pages", 0), output_path,
        )
        if summary.get("chained_job_id"):
            logger.info(
                "TAM job %s chained Flow-1 job %s",
                job_id, summary["chained_job_id"],
            )
        elif summary.get("chain_skipped"):
            logger.info(
                "TAM job %s chain skipped: %s", job_id, summary["chain_skipped"]
            )

    except Exception as exc:
        logger.exception("TAM job %s failed: %s", job_id, exc)
        store.set_failed(job_id, f"Job failed: {exc}")
        # Best-effort: if pages already flushed, keep the CSV downloadable.
        try:
            fallback_path = tam_flow.OUTPUT_DIR / f"{job_id}.csv"
            if fallback_path.exists() and fallback_path.stat().st_size > 0:
                store.set_partial_output_path(job_id, str(fallback_path))
        except Exception as reg_err:
            logger.warning(
                "Job %s: failed to register partial output: %s", job_id, reg_err
            )

    finally:
        heartbeat_task.cancel()
        try:
            job_store.get_store().remove_job_state(job_id)
        except Exception as cleanup_err:
            logger.warning(
                "Failed to clean job state for %s: %s", job_id, cleanup_err
            )
