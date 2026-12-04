# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## IMPORTANT: Safety & Workflow Guidelines

**BEFORE ANY WORK ON THIS PROJECT, load the `lead-generation-platform-workflow` skill**
(user-level: `~/.claude/skills/lead-generation-platform-workflow/`). It is the operating manual +
safety guardrail set, and holds per-action runbooks in its `references/` (provider lifecycle,
contacts write-back, external/MCP integration, testing & deploy, safety invariants, troubleshooting).
> The legacy paths `.claude/skills/lead-generation-platform-workflow.md` and `.claude/LEAD_GENERATION_SAFETY.md`
> referenced here in the past **did not exist** — the skill replaces them.

Other relevant skills: bug fixes (`superpowers:systematic-debugging`), new features
(`superpowers:brainstorming`), code review (`superpowers:requesting-code-review`),
DB changes (`everything-claude-code:database-reviewer`), security (`everything-claude-code:security-reviewer`).

**ABSOLUTE PROHIBITIONS** (full list in the skill's `references/safety-and-invariants.md`):
- NEVER delete or truncate `jobs.db` (~4.4 GB live data; the 0-byte top-level `backend/jobs.db` is dead)
- NEVER modify `.env` or commit secrets
- NEVER kill running background jobs without cause — cancel via the endpoint and wait for
  `status='cancelled'` before any `systemctl restart` (4 gunicorn workers; the DB is the only
  cross-worker source of truth for job state)
- NEVER modify systemd service files without a backup
- NEVER add a contacts-returning endpoint without routing it through `contacts_writer`

**Conventions:** conventional commits `type(scope): desc`; **attribution is DISABLED** — do NOT add a `Co-Authored-By` footer.

## Project Overview

**Unified Lead Generation Platform** combining:
1. **Google Maps Scraper** - Scrapes business listings via scraper.tech API
2. **Domain Enrichment** - Enriches domains with decision-maker contacts via cascading API calls
3. **Phone Enrichment** - Enriches LinkedIn profiles with phone numbers via Blitz Direct Phone API

**Architecture:** FastAPI backend (Python) + single-file vanilla HTML/JS frontend (`frontend/index.html`, hash-routed pages, served by nginx no-cache) — edited directly with `.bak_pre_*` backups; structure pinned by tests in `frontend/tests/`
**URL:** https://listbuilding.eagleinfoservice.com/
**Backend Port:** 8765 (managed by systemd: `lead-generation-platform.service`)

**Lead Universe classification:** every lead in the contacts DB carries `core.person.lead_universe` — one of `local_business` / `b2b_agency` / `saas` / `ecom` (NULL = unclassified, ~38%). Filter by it on the **Find People** UI page, via `POST /api/enrichment/search/employees` (`universe` field), or directly on the Contacts DB API `GET https://leadsdatabase.cc/v1/people/search?universe=`. New leads are auto-tagged on write-back (`classify_industry` in `enrichment/contacts_writer.py`); DB classifiers: `core.fn_classify_industry`, `core.fn_classify_industry_category`. Full rules: `docs/LEAD_UNIVERSE_CLASSIFICATION.md`.

## Directory Structure

```
/var/www/lead-generation-platform/
├── backend/
│   ├── main.py                  # FastAPI app, router mounts, job chaining, MCP mount, lifespan
│   ├── routes.py                # DEAD duplicate — NOT imported. Live scraper routes: scraper/routes.py
│   ├── mcp_oracle/              # ListBuilding MCP server (read-only docs oracle, mounted at /mcp)
│   ├── data/                    # SQLite DB (jobs.db ~4.4 GB), uploads/, outputs/
│   ├── enrichment/              # Domain enrichment module
│   │   ├── routes.py            # All enrichment endpoints (~3K lines)
│   │   ├── pipeline.py          # Workflow orchestrator / cascade
│   │   ├── list_builder.py      # List Building Tool (Flows 1, 2, 3) + unified /enrich
│   │   ├── providers.py         # ENABLED_PROVIDERS — single source of truth for provider on/off
│   │   ├── contacts_writer.py   # Contacts DB write-back (single entry point; USE_CONTACTS_WRITER_V2)
│   │   ├── response_normalizer.py / raw_contact_collector.py  # provider→canonical contact + collector
│   │   ├── call_tracker.py      # provider_call_log + email ledger + email-quality counters + blitz FUP meter observability
│   │   ├── blitz_client.py      # Blitz API wrapper (50 RPS/endpoint legacy plan; per-lane caps BLITZ_RPS[,_EMAIL,_DISCOVERY,_SEARCH])
│   │   ├── smartprospect_client.py  # SmartLead Find Emails (shared 1900 RPM limiter, batch ≤10)
│   │   ├── quickenrich_client.py    # QuickEnrich (shared 5800/5800 RPM lanes, GTM Unlimited; person email + domain DMs)
│   │   ├── contacts_client.py   # Contacts DB wrapper (75 RPS) + business upsert
│   │   ├── wizleads_client.py   # WizLeads (10 RPS)
│   │   ├── better_enrich_client.py  # BetterEnrich (10/5 RPS)
│   │   └── prospeo_client.py    # Disabled end-to-end (imported, never called) — see API Integrations
│   ├── phone_enrichment/        # Phone enrichment module (Blitz Direct Phone)
│   │   ├── routes.py            # Phone enrichment API endpoints
│   │   ├── pipeline.py          # Phone enrichment workflow
│   │   └── job_store.py         # Phone enrichment job storage
│   ├── scraper/                 # Google Maps scraper
│   │   ├── crawler.py           # Async scraper (8 workers)
│   │   ├── centers.py           # Region/city center data loader
│   │   ├── places_client.py     # GetLeads "Instant US Database" client (places API: free count/categories, paid exports)
│   │   ├── places_flow.py       # Places job runner (scraper jobs, source_type='getleads_places', born running, restart re-arm)
│   │   ├── places_routes.py     # /api/scraper/places/* (categories, count, fair-use, jobs)
│   │   └── data/                # Country CSV files
│   └── shared/
│       ├── auth.py              # JWT auth (7-day), API keys (lgp_), user mgmt (CLI-only creation)
│       ├── db.py                # Thread-local SQLite, WAL (30s busy_timeout, 200MB cap), 50K quota fns
│       ├── job_store_base.py    # Base class for job stores (append_event, heartbeat, checkpoints)
│       ├── mcp_auth.py          # MCPAuthMiddleware (self-scopes to /mcp*, X-API-Key or Bearer)
│       └── circuit_breaker.py   # Circuit breaker (Blitz / Contacts DB / SmartProspect / QuickEnrich only)
├── scripts/
│   ├── migrate_scraped_places_to_pg.py  # One-time SQLite → PG migration (Phase 1)
│   └── validate_migration.py             # Post-migration validation
├── frontend/                    # index.html (single-file app) + tests/ (served-HTML assertions)
├── *.sh                         # backup.sh, restore.sh, monitor.sh
└── *.service, *.timer          # Systemd service/timer files
```

## Core Architecture

### Unified Job System
Single SQLite database (`jobs.db`) with `job_type` discriminator ('scraper' | 'enrichment' | 'phone_enrichment'):

| Table | Purpose |
|-------|---------|
| `jobs` | Job metadata, status, counters |
| `job_events` | SSE progress events (`seq`, `payload` JSON) |
| `users` | Email/password (bcrypt) |
| `api_keys` | API key authentication |
| `daily_api_requests` | 50K/day quota tracking (non-admin) |

**Phone enrichment jobs** use `job_type='phone_enrichment'` with additional columns: `linkedin_col`, `phones_found`.

**Thread-local connections:** `db.get_db()` returns per-thread SQLite with WAL mode.

### Job Chaining
Scraper → Enrichment via `POST /api/jobs/{scraper_job_id}/chain`:
1. Reads scraper output CSV (requires `website` column)
2. Filters valid domains
3. Creates enrichment job with `parent_job_id`

### SSE Streaming
Per-job `asyncio.Event` signals in `enrichment_routes._job_signals[job_id]`:
- Background jobs call `append_event()` → triggers wake
- Frontend: `GET /api/{scraper|enrichment}/stream/{job_id}`

### Authentication
- **User creation:** CLI only (`backend/create_user.py`)
- **Login:** `POST /api/auth/login` → JWT (HS256, 7-day expiry)
- **API Keys:** `POST /api/api-keys` → Header `X-API-Key: <key>` or `Authorization: Bearer <key>`
- **Dependencies:** `Depends(auth.get_current_user)`, `Depends(auth.get_current_user_with_api_key)`

## Common Commands

```bash
cd /var/www/lead-generation-platform/backend
source venv/bin/activate

# Development
uvicorn main:app --reload --host 0.0.0.0 --port 8765
python create_user.py

# Service management
sudo systemctl restart lead-generation-platform.service
journalctl -u lead-generation-platform.service -f
curl http://localhost:8765/api/health

# Database
sqlite3 data/jobs.db "PRAGMA wal_checkpoint(TRUNCATE);"  # Fix locks
```

## API Integrations (Enrichment Cascade)

Each enrichment source has different cost/quality tradeoffs. Cascade order (set **2026-11-06**): `contacts_db → smartprospect → quickenrich → leadocean → getleads → blitz → moltsets → better_enrich → wizleads → prospeo (disabled)`. Domain-only decision-maker discovery arm: `contacts_db → quickenrich (dataset-search) → blitz (waterfall) → getleads (decision-makers fallback) → leadocean (domain→people, terminal, since 2026-11-07)` (moltsets does NOT join the domain arm — its search quota is the scarcest resource).

| API | Rate Limit | Priority | Purpose |
|-----|------------|----------|---------|
| **Contacts DB** | 75 RPS | 1st (free) | Domain → company → contacts with emails |
| **smartprospect** | shared cross-process 1900 RPM (`SMARTPROSPECT_RATE_LIMIT_RPM`, acct 2000/min) | 2nd | Person-email finder, batch up to 10, self-verifying |
| **QuickEnrich** | two SHARED cross-process lanes: `QUICKENRICH_RATE_LIMIT_RPM` + `QUICKENRICH_DATASET_RATE_LIMIT_RPM` — prod **5800/5800** since 2026-10-13 (GTM Unlimited/max plan: 6000 RPM cap is GLOBAL across endpoints, both lanes share it; code defaults 900/280 = Standard-safe); kill switch `ENABLE_QUICKENRICH` | 3rd | Person email (GET `/api/employees/search` by `linkedin_url` OR `company_url`+`first_name`+`last_name`; credit on match only) + domain decision-makers (GET `/api/employees/dataset-search` by `company_url`+`titles`+`has_email`, 20/page, page-capped; credit per returned employee-with-email, empty page free). Source strings `quickenrich_email` / `quickenrich_contacts` |
| **LeadOcean** | 150 RPS shared cross-process (`LEADOCEAN_RATE_LIMIT_RPS`; Agency UGC $247/mo: 1M enrich/day, 25M search/mo, 200 RPS account-wide, 1 key of 5) | 4th (since 2026-11-06) | Work email **+ personal fallback** by LinkedIn URL (`/v2/people/email/work` → `/personal`; 82% measured yield on QE misses). Misses bill 1 record (negative-cached 7d, `leadocean_miss`); the 1M/day wall THROTTLES ~400x past-limit instead of erroring — `leadocean_guards.py` cooldown makes it an instant skip until 00:00 UTC; lazy free `/v1/usage` check arms it. Status: `verified` accepted, other grades mailtester-gated, invalid/role/abuse/spam_trap dropped (`LEADOCEAN_REJECT_STATUS`). Kill switch `ENABLE_LEADOCEAN`. Gauge: `GET /api/enrichment/leadocean/usage`. Source `leadocean_email`. **Phase 2 (2026-11-07):** domain→people discovery (`GET /v1/companies/{domain}/people`, terminal discovery tier, 1 search record/row on the 25M/mo window, cursor-paged, `LEADOCEAN_DISCOVERY_MAX_ROWS=100` cap, has_email=true only, 404 domain-miss cached 7d; kill switch `ENABLE_LEADOCEAN_DISCOVERY`) + FREE industry company counts (`GET /api/enrichment/leadocean/count?industry=` repeatable OR; enum via `/leadocean/industries`; 532 exact values) |
| **GetLeads** | batch 100 (~10k/min) | 5th | Verified DM emails + bonus phones (batch of 100, unlimited plan); from-linkedin fallback in the LinkedIn-only arm (after QuickEnrich); decision-makers domain fallback when contacts_db + QuickEnrich + Blitz waterfall all find nobody (`lookup_decision_makers`, C-Team/VP/Director, 1 credit/record vs fair use) |
| **Blitz** | 50 RPS per endpoint (legacy plan 2026-09; per-lane caps `BLITZ_RPS` default + `BLITZ_RPS_EMAIL/_DISCOVERY/_SEARCH`; FUP 15M records/mo, metered live in `blitz_fair_use`) | 5th | LinkedIn-based enrichment with title cascade. Summer release (2026-09-16): find-people batch prepass (`/v2/search/people`, 50 companies/call, jobs with >5 domains), TAM-by-People flow (`/flows/tam`, 1 record/company), 30-day domain-miss negative cache (`blitz_domain_miss`, definitive misses only), optional DM phone bundle (`include_phone`, 1 record/call, US-only). Summer-followup (2026-10-16): MX records on every email response → `dm_mx_provider` CSV column (SEG vocabulary); TAM `mx_providers_include/exclude` server-side filter; `recent_hires_only` on Flow 1 + `is_recent_hire` on TAM (strict boolean, job-changers <90d). **Billing truths:** search endpoints bill 1 record per returned result (empty = free); `/v2/enrichment/email` + `/v2/enrichment/phone` bill 1 record per CALL (miss still bills); `/v2/enrichment/person` + domain-to-linkedin bill on success only; errors never bill |
| **MoltSets** | 48 RPM shared cross-process (prod since 2026-11-11, was 30; `MOLTSETS_RATE_LIMIT_RPM`, code default 30; plan: 15k records/5h, 75k/week, 7.5k searches/5h — 48 RPM × 5h = 14,400 < 15k so the 5h wall stays unreachable) | 6th | Best person email incl. personal fallback (`linkedin_to_best_email` by URL — terminal step of the LinkedIn-only arm — / `search_business_email_by_name` for name+domain); risk-graded A–F (D dropped); fair-use windows arm a cross-worker cooldown (`moltsets_guards.py`) so a spent window = instant skip, zero latency; misses negative-cached 14d. Kill switch `ENABLE_MOLTSETS`. Observability: `GET /api/enrichment/moltsets/usage` |
| **BetterEnrich** | 10 RPS | 7th (re-enabled 2026-10-14; env kill switch `ENABLE_BETTER_ENRICH`) | Person email, company email |
| **WizLeads** | shared cross-process 10 RPS (`WIZLEADS_RATE_LIMIT_RPS`); circuit breaker; 429 = skip tier, no in-request sleep | 8th (terminal tier) | Catch-all verified email enrichment |

> **Prospeo** is implemented in `backend/enrichment/prospeo_client.py` but **disabled end-to-end via a 4-layer belt-and-suspenders**: (1) `ENABLED_PROVIDERS["prospeo"]=False` in `providers.py`; (2) `ENABLE_PROSPEO=false` in `backend/.env`; (3) a hard guard at `pipeline.py` (~L294) that reads `ENABLE_PROSPEO` and skips *before* the global check; (4) `prospeo_client` is imported but **never called** anywhere in the cascade. **To re-enable requires all of:** `ENABLE_PROSPEO=true` + flip the dict to `True` + wire an actual cascade step (currently absent). Full provider lifecycle in the `lead-generation-platform-workflow` skill → `references/providers.md`.

### Blitz Cascade (title tiers)
```
Tier 1: Owner, CEO, Founder, Co-Founder, President
Tier 2: C-level (CMO, CTO, COO, VP...)
Tier 3: Director-level (Director of Marketing, etc.)
```

## Enrichment Endpoints

### Unified Enrichment
**POST** `/api/enrichment/enrich` - Returns contacts AND syncs to Contacts DB
**GET** `/api/enrichment/enrich` - **Also returns contacts AND syncs** (NOT a pure lookup — the "no sync" note in older docs is stale; both paths persist to the external Contacts DB at `leadsdatabase.cc`)

Both accept request-time cascade restrictors (mutually exclusive): `force_provider` (single provider) and `selected_providers` (allowlist; `contacts_db` is always allowed even if omitted).

| Input | Mode | Flow |
|-------|------|------|
| `domain` only | `domain_only` | All decision makers (cascade) |
| `linkedin_url` only | `linkedin_only` | Specific person via cascade |
| `domain` + `full_name` or `linkedin_url` | `enhanced` | Specific person only → NOT FOUND if not found |

**Enhanced mode:** Looks for SPECIFIC person only. Returns 0 contacts if not found (no fallback to domain cascade).

**POST** `/api/enrichment/quickenrich` - QuickEnrich-only fast path (2026-10-13): internally the unified `/enrich` executor with `force_provider="quickenrich"` — internal contacts_db NOT consulted (every result fresh from QE) — with `contacts_writer` sync receipt.
Single (`domain` | `linkedin_url` | `domain`+`full_name`) or batch (`domains` list, deduped, max 25 via `QUICKENRICH_ENDPOINT_MAX_DOMAINS`; fan-out ≤5 concurrent); `titles` / `max_results` / `validate_emails` (MailTester: non-accepted codes dropped, `ko` also marked invalid in the Contacts DB, validator outage fails open).
**GET** variant (same path, query params): Clay/spreadsheet-friendly **flat** output — `{domain, contacts_found, emails[], primary{}, contacts[], sync_to_contacts_db}`; single lookup only.
Errors: 503 disabled, 400 bad input combos, 422 batch >25. Full contract: API reference §A.4 (`docs/ListBuilding_Platform_Full_API_Reference_2026-07-16.md`).

### List Building Tool (`enrichment/list_builder.py`)

**Flow 1:** `POST /api/enrichment/flows/domain-enrich` - Domain CSV → decision makers
**Flow 2:** `POST /api/enrichment/flows/search` - Company search by criteria
**Flow 3:** `POST /api/enrichment/flows/linkedin-enrich` - Bulk LinkedIn enrichment (per URL: Contacts DB → QuickEnrich → GetLeads from-linkedin → Blitz, with a GetLeads batch pre-pass of 100/chunk)
**TAM flow:** `POST /api/enrichment/flows/tam` (2026-09-16; **UI: "Find Companies (TAM)" page**; 2026-09-18 lookalike mode (`seed_companies` + `analyze_seeds`; sources blitz/getleads/both; GetLeads leg capped `GETLEADS_LOOKALIKE_MAX_CREDITS`=500), which replaced the old sync Company Search) - TAM-by-People: persona + firmographic filters → deduplicated company CSV with `matched_people` counts (job-based `job_type='enrichment'`; 1 Blitz record/company, cursor-paginated 50/page; optional chaining into Flow-1 enrichment for rows with domains; `routes: tam_routes.py`, runner: `tam_flow.py`)

**Concurrency:** 25 domains, 15 LinkedIn URLs, 5 searches in parallel

### Job Cancellation
`POST /api/enrichment/jobs/{job_id}/cancel` sets `_cancelled_jobs[job_id]`, checked by pipelines periodically.

### External Scraper API + MCP Action Tools (2026-08-30)
`/api/external/scraper/*` — API-key-first surface (`X-API-Key` or JWT) for external clients to drive the
Google Maps scraper: `POST /estimate` (dry-run, ×3 task basis), `POST /cache` (free instant cache hits with
inline rows), `POST /jobs` (create; `prefer_cache=true` default short-circuits full cache hits — no job row,
no cost), `GET /jobs` / `GET /jobs/{id}` (curated projections, queue position), `GET /jobs/{id}/results`
(paginated JSON rows, 409 not_ready while running), `POST /jobs/{id}/cancel` (shared core with the UI),
`GET /quota`. Uniform `{success,data,error,meta}` envelope via path-scoped handlers (non-external routes keep
`{"detail":...}` byte-identical). Implementation: `scraper/external_helpers.py` (impl_*) +
`scraper/external_routes.py`; kill-switch `ENABLE_EXTERNAL_SCRAPER_API`; non-admin per-job task cap
`MAX_EXTERNAL_SCRAPER_TASKS` (422). The 5 MCP **action tools** (`mcp_oracle/scraper_actions.py`:
`scrape_local_businesses` dry_run-default, `get_scrape_job_status/results`, `check_scrape_cache`,
`cancel_scrape_job`) share the same impl code path — identity via `ctx.request_context.request.scope["user"]`
set by MCPAuthMiddleware; kill-switch `ENABLE_MCP_SCRAPER_TOOLS`; all tools async (FastMCP runs sync tools on
the event loop). Docs: API reference §H.

### Phone Enrichment (`/api/phone-enrichment`)

Enriches LinkedIn profiles with phone numbers using Blitz Direct Phone API:

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/phone-enrichment/jobs` | GET | List phone enrichment jobs |
| `/api/phone-enrichment/jobs` | POST | Create new job (upload CSV) |
| `/api/phone-enrichment/jobs/{job_id}` | GET | Get job status |
| `/api/phone-enrichment/jobs/{job_id}/stream` | GET | SSE progress stream |
| `/api/phone-enrichment/jobs/{job_id}/download` | GET | Download enriched CSV |

**Create job:** Upload CSV with LinkedIn URLs, auto-detects the URL column or specify via `linkedin_col` query param.

## Environment Variables

```bash
# Required
JWT_SECRET=<secret>
SCRAPER_TECH_KEY=<scraper-tech-key>
MAILTESTER_API_KEY=<mailtester-proxy-key>   # REQUIRED (2026-11-10: no code fallback — missing key disables verification, emails pass unverified)
BLITZ_API_KEY=<blitz-key>
GETLEADS_API_KEY=<getleads-key>
ENABLE_GETLEADS=true
SMARTPROSPECT_API_KEY=<smartprospect-key>
QUICKENRICH_API_KEY=<quickenrich-key>
ENABLE_QUICKENRICH=true                 # QuickEnrich kill switch
QUICKENRICH_RATE_LIMIT_RPM=5800         # person-search lane, SHARED cross-process; GTM Unlimited (max plan, unlimited leads) since 2026-10-13 — plan cap 6000/min is GLOBAL across endpoints, both lanes share it
QUICKENRICH_DATASET_RATE_LIMIT_RPM=5800 # dataset-search lane (same global 6000/min cap; code defaults 900/280 = Standard-safe)
MOLTSETS_API_KEY=<moltsets-key>
ENABLE_MOLTSETS=true                  # MoltSets kill switch (tier 6)
MOLTSETS_RATE_LIMIT_RPM=48            # shared cross-process limiter (raised from 30 on 2026-11-11; 48×5h=14.4k < 15k window)
MOLTSETS_MISS_TTL_DAYS=14             # person-miss negative-cache TTL
ENRICH_REQUEST_BUDGET_S=20            # interactive /enrich cascade deadline (2026-10-15; 0 disables)
WIZLEADS_RATE_LIMIT_RPS=10            # shared cross-process limiter (was per-process; 2026-10-15)
MOLTSETS_REJECT_RISK=D                # risk grades never returned (A/B/C/F pass; C/F mailtester-gated)
LEADOCEAN_API_KEY=<leadocean-key>
ENABLE_LEADOCEAN=true                  # LeadOcean kill switch (tier 4)
LEADOCEAN_RATE_LIMIT_RPS=150           # shared cross-process cap (plan 200 account-wide)
LEADOCEAN_MISS_TTL_DAYS=7              # person-miss negative-cache TTL (misses bill 1 record)
LEADOCEAN_REJECT_STATUS=invalid,role,abuse,spam_trap  # work-email statuses never returned
ENABLE_LEADOCEAN_DISCOVERY=true        # phase-2 domain→people discovery lane kill switch
LEADOCEAN_DISCOVERY_MAX_ROWS=100       # search-rows cap per domain (25M/mo search quota)
LEADOCEAN_DISCOVERY_PAGE_SIZE=50       # rows per people-page request
ENABLE_BETTER_ENRICH=true             # BetterEnrich env kill switch (added 2026-10-14)
CONTACTS_API_TOKEN=<contacts-token>
BETTER_ENRICH_API_KEY=<betterenrich-key>
PROSPEO_API_KEY=<prospeo-key>
ALLOWED_ORIGINS=http://localhost:5173,http://localhost:3000

# Optional (email notifications)
SMTP_SERVER, SMTP_PORT, SMTP_USER, SMTP_PASSWORD, SENDER_EMAIL, DEFAULT_RECIPIENT

# Website-scrape nightly sync (webscrapedash.eagleinfoservice.com → Contacts DB, tag 'website_scrape')
# Standalone systemd service lead-gen-website-scrape-sync.{service,timer} (installed, enable to activate).
# SSH alias 'webscraper-vps' (key auth) + SELECT-only role 'leadgen_sync' on the remote — no DB secrets here.
WEBSITE_SCRAPE_SYNC_ENABLED=false
WEBSITE_SCRAPE_BATCH_SIZE=500
WEBSITE_SCRAPE_SYNC_RPS=40
WEBSITE_SCRAPE_SHARED_ND_CAP=20
WEBSITE_SCRAPE_TIMEOUT_S=300
WEBSITE_SCRAPE_LOOKBACK_HOURS=48        # trailing-window re-scan (completed_at is stamped mid-pipeline remotely)

# Website-email followup (2026-09-29) — waterfall misses → webscrapedash scrape-emails API
# (auto-submit for eligible domain jobs; second CSV download + email/Slack/owner notify when done)
WEBSCRAPER_API_KEY=                    # sk_live_... (key 'leadgen-prod' on the scraper VPS)
WEBSCRAPER_API_BASE=https://webscrapedash.eagleinfoservice.com
WEBCSCRAPE_FOLLOWUP_ENABLED=true       # master kill-switch (auto-submit + poller + webhook)
WEBCSCRAPE_CALLBACK_BASE=https://listbuilding.eagleinfoservice.com
# NOTE: WEBSCRAPER_WEBHOOK_SECRET is INTENTIONALLY NEVER SET (owner decision
# 2026-09-29: no inbound webhook secrets). The poller (30s) is the only
# completion path; the HMAC webhook endpoint stays dormant in code.

# Slack notifications (2026-09-29) — direct chat.postMessage via the workspace
# bot (same one the contacts-api DM-stats alert uses). Second channel independent
# of SMTP; also the ONLY channel while SMTP credentials are rotated out.
SLACK_BOT_TOKEN=
SLACK_CHANNEL=C0AHJCP4V99
SLACK_NOTIFY_ENABLED=true

# External scraper API (/api/external/scraper/*) + MCP action tools — API-key surface
ENABLE_EXTERNAL_SCRAPER_API=true
ENABLE_MCP_SCRAPER_TOOLS=true
MAX_EXTERNAL_SCRAPER_TASKS=15000

# Blitz summer release (2026-09-16) — full docs: API reference Section I
ENABLE_BLITZ_FIND_PEOPLE_BATCH=true   # Flow-1 jobs >5 domains prepass via /v2/search/people (50 companies/call)
BLITZ_MISS_TTL_DAYS=30                # blitz_domain_miss negative-cache TTL (definitive misses only, replays skip Blitz)
ENABLE_BLITZ_MISS_SKIP=true           # arm the miss-store wiring in production callers (pipeline + list_builder)
ENABLE_PHONE_BUNDLE=true              # master switch for include_phone DM phone lookups (per-request opt-in)
TITLE_SEARCH_POOL=12                  # free contacts_db candidate pool feeding the title gate (NOT a Blitz billing knob)

# Instant US Database (GetLeads places, 2026-11-11) — scraper-page source "⚡ Instant US Database"
ENABLE_GETLEADS_PLACES=true           # kill switch (router omitted + client guarded when false)
GETLEADS_PLACES_POLL_S=5              # async-export poll interval
GETLEADS_PLACES_EXPORT_TIMEOUT_S=1800 # overall export deadline per job
# Shares GETLEADS_API_KEY + the shared "getleads" 100-RPM limiter bucket with enrichment getleads_client.
# Budget: account-wide google_maps fair use (50K rows/day, 500K/mo) — prechecked in every job; gauge: GET /api/scraper/places/fair-use

# Quota semantics overhaul (2026-12-04, PR1-4) — daily quota is an API CONSUMPTION
# limit (IST-midnight day), NOT an extraction-size cap; jobs larger than the allowance
# pause at the limit and continue automatically after each reset (checkpoint-resume).
QUOTA_TZ=Asia/Kolkata                  # quota-day boundary timezone (deploy inside 00:00-18:30 UTC for zero-transition)
QUOTA_WINDOW=25                        # pre-dispatch capacity window size (claims per BEGIN IMMEDIATE round-trip)
CRAWL_STALL_TIMEOUT_MIN=30             # watchdog: cancel a crawl with zero task completions for N min (0=off)
AUTO_RESUME_SCRAPER_ENABLED=true       # scraper crash auto-resume (independent of legacy AUTO_RESUME_ENABLED, which stays enrichment-only)
SCRAPER_QUOTA_RESUME_MAX_DAYS=30       # per-chain cap on automatic day-to-day quota continuations
SCRAPER_CLAIM_SCAN=25                  # dispatcher quota-aware claim: how many oldest queued jobs to scan per tick
# Ledgers: daily_api_requests (per user-day) + daily_api_requests_by_job (per job-day:
# claimed/attempts/completed/failed/released/uncertain). jobs.quota_paused + resume_reason
# distinguish quota pauses from manual stops; jobs.runner_phase survives journald rotation.
```

## PostgreSQL Companion Database

A PostgreSQL 16 cluster on `/mnt/disk` hosts the `lead_gen` database — a companion to SQLite for enriched data and future website enrichment.

| Property | Value |
|----------|-------|
| Cluster | `/mnt/disk/postgresql/16/main` |
| Port | **5433** (independent from existing PG on 5432) |
| Database | `lead_gen` |
| Connection | `postgresql://postgres@localhost:5433/lead_gen` |
| Table | `scraped_places` |
| Row count | ~980,585 |

**Important:** This cluster is isolated from the existing 25 PostgreSQL databases on port 5432. They are completely unaffected.

**Managing columns:** New enrichment columns are added directly via `ALTER TABLE` in PostgreSQL — no application code changes needed.

**Future sync (Phase 2+):**
- `backend/scripts/csv_to_sqlite_loader.py` — loads scraper CSV output into SQLite `scraped_places`
- `backend/scripts/sqlite_to_pg_sync.py` — continuous sync from SQLite to PostgreSQL
- `backend/scripts/pg_to_sqlite_sync.py` — enrichment write-back from PostgreSQL to SQLite

## Troubleshooting

```bash
# Service won't start
journalctl -u lead-generation-platform.service -n 50
ss -tlnp | grep 8765

# Database locked
cd backend && sqlite3 data/jobs.db "PRAGMA wal_checkpoint(TRUNCATE);"

# PostgreSQL (port 5433) — verify cluster is up
sudo pg_lsclusters

# PostgreSQL — connect to lead_gen database
sudo -u postgres psql -p 5433 lead_gen

# PostgreSQL — check row counts
sudo -u postgres psql -p 5433 lead_gen -c "SELECT COUNT(*) FROM scraped_places;"

# Stale running jobs (auto-cleaned on restart)
sqlite3 data/jobs.db "SELECT job_id, status FROM jobs WHERE status='running';"

# Monitoring scripts
./monitor.sh                    # Check system health, running jobs, recent errors
./backup.sh                     # Backup database and uploads
./restore.sh <backup_file>      # Restore from backup
```

## Monitoring

The platform includes systemd-based monitoring:
- `lead-generation-platform-monitor.service` - Runs health checks periodically
- `lead-generation-platform-monitor.timer` - Triggers the monitor service on schedule

The monitor script checks: backend process, Nginx, disk space, stale jobs, recent errors.

## Scraper Countries

The Google Maps scraper supports multiple countries with geographic center data:

| Code | Country | Cities | Notes |
|------|---------|--------|-------|
| us | United States | 842 | Full coverage with offset rings |
| gb | United Kingdom | 50+ | With offset rings |
| ie | Ireland | 15 | With offset rings |
| au | Australia | 31 | With offset rings |
| ca | Canada | ~30 | With offset rings |
| de | Germany | 20 | Major cities only |
| fr | France | 15 | Major cities only |
| it | Italy | 15 | Major cities only |
| es | Spain | 12 | Major cities only |
| nl | Netherlands | 8 | Major cities only |
| be | Belgium | 5 | Major cities only |
| pl | Poland | 10 | Major cities only |
| se | Sweden | 8 | Major cities only |
| dk | Denmark | 4 | Major cities only |
| at | Austria | 7 | Major cities only |
| ch | Switzerland | 7 | Major cities only |
| pt | Portugal | 5 | Major cities only |
| mx | Mexico | 243 | Anchor + offset rings (27 metros) |
| br | Brazil | 180 | Anchor + offset rings (20 metros) |
| ar | Argentina | 63 | Hybrid: rings on BA/Córdoba/Rosario core |
| co | Colombia | 153 | Anchor + offset rings (17 metros) |
| cl | Chile | 29 | Hybrid: rings on Santiago + Antofagasta |
| pe | Peru | 15 | Major cities only |
| ve | Venezuela | 15 | Major cities only |
| ec | Ecuador | 15 | Major cities only |
| bo | Bolivia | 12 | Major cities only |
| py | Paraguay | 6 | Major cities only |
| uy | Uruguay | 13 | Major cities only |
| id | Indonesia | 32 anchors / 288 centers | Anchor + offset rings; tourism hubs (Denpasar/Mataram/Yogyakarta) force-included |

### Adding New Countries

To add a new country to the scraper:

1. Create a CSV file in `backend/scraper/data/` with the schema:
   ```csv
   name,state,lat,lng,tier,rank,population_basis,center_type,anchor_city,country
   Berlin,Berlin,52.5200,13.4050,metro,1,major_cities,anchor_city,Berlin,de
   ```

2. Update `backend/scraper/centers.py`:
   - Add to `COUNTRY_FILES`: `(DATA_DIR / "xx_centers.csv", "xx")`
   - Add to `COUNTRY_NAMES`: `"xx": "Country Name"`
   - Update the order list in `get_countries()`

3. Update `frontend/index.html` country dropdown

### Simplified Approach (European Countries)

European countries use a simplified approach:
- Major cities only (no offset rings like US/UK)
- Each city = 1 center, 3 zoom levels (10, 11, 12)
- Good B2B coverage since most businesses are in major cities
- Faster to implement and maintain

### Latin American Countries

Latin American countries (mx, br, ar, co, cl, pe, ve, ec, bo, py, uy) are generated from the GeoNames `cities15000` dataset by `backend/scraper/data/generate_country_centers.py`, which mirrors the AU/CA generator: it ranks cities by population, dedups metros within ~20 km, and emits anchor + offset rings for the large countries. Per-country config (top-N, ring threshold, bbox, force-include) lives in `COUNTRY_CONFIGS` in that script. Re-generate all with `python backend/scraper/data/generate_country_centers.py --all` (requires `geonames_cities15000.txt` + `admin1CodesASCII.txt` in the data dir). Source: GeoNames (CC BY 4.0 — credit geonames.org).

---

## Caching System

### Overview
A comprehensive caching system prevents re-scraping identical queries, saving API costs and time.

### Cache Storage
- **Location:** cache rows live in the `scraped_cache` table inside `jobs.db` (the `/mnt/disk/lead-generation-platform/cache/` dir is created but NOT used for storage)
- **Expiry:** 90 days (`CACHE_EXPIRY_DAYS`, `shared/db.py`)
- **Available Space:** ~257 GB free on `/mnt/disk`

### Cache Tables
- `scraped_cache` - Main cache with metadata, checksums, expiry
- `task_checkpoints` - Resume capability (per-task progress)
- `cache_center_counts` - Geographic subset filtering
- `cache_stats` - Hit/miss tracking

### Cache Endpoints
- `POST /api/scraper/cache/check` - Check for cached results
- `GET /api/scraper/cache/download/{cache_id}` - Download cached files
- `POST /api/scraper/cache/subset-count` - Get subset counts
- `GET /api/scraper/jobs/{id}/resume-info` - Resume eligibility
- `POST /api/scraper/jobs/{id}/resume` - Resume from checkpoints

### Cached Data
Check live counts: `sqlite3 backend/data/jobs.db "SELECT query, result_count FROM scraped_cache ORDER BY created_at DESC LIMIT 10;"`

### Resume Capability
Jobs can be resumed from last checkpoint:
- Tracks completed (center, zoom) combinations
- Skips already-processed tasks on resume
- Requires new jobs to create checkpoints

### Download Filename Format
```
{query}_{centers}_centers_{results}_results_{status}.csv
```
Example: `dental_clinic_2526_centers_46556_results_done.csv`

### Cache Key Components
- Query (normalized)
- Region signature (hash of geographic config)
- Zoom signature (hash of [10,11,12])
- Expected types signature (hash of filters)

---

## Recent Changes & Status

This project changes often; do not rely on a frozen snapshot here. For current state:
- **Operating rules, safety guardrails, runbooks:** load the `lead-generation-platform-workflow` skill.
- **Recent code history:** `git log --oneline -20` and the per-session memory notes in
  `~/.claude/projects/-var-www-lead-generation-platform/memory/`.
- **Live health:** `curl -s http://localhost:8765/api/health` and `./monitor.sh`.
- **Canonical API contract:** `docs/ListBuilding_Platform_Full_API_Reference_2026-07-16.md`.
- **2026-11-11 shipped:** Instant US Database (GetLeads places) phase 1 — new source on the Google
  Maps Scraper page: pre-indexed 20.5M US listings with emails/socials, fetched in seconds via
  async CSV export (25K rows/export cap; fair-use precheck on every job — account-wide google_maps
  budget 50K/day, 500K/mo, gauge `GET /api/scraper/places/fair-use`). Jobs are scraper jobs with
  `source_type='getleads_places'`, born `running` (never queued — dispatcher can't claim them),
  restart re-armed via export_id in the regions blob + resume_claimed_at CAS. Output CSV carries a
  literal `website` column so "Chain to Enrichment" works unchanged. Endpoints:
  `/api/scraper/places/{categories,count,fair-use,jobs}` (JWT). Files: `scraper/places_{client,flow,routes}.py`.
  Categories/cities/count lookups are FREE; autocomplete prefers exact category picks (picked →
  `categories`, typed → `category_contains`).
- **2026-11-12 shipped:** Instant US Database phases 2–3 — (a) **90-day result cache** (`places_cache`
  table + `/mnt/disk/.../cache/places/`): identical filters served instantly, 0 budget; `/places/count`
  reports `cached`/`cached_rows`. (b) **Auto-partitioning** for >25K pulls: free-count recursive bisection
  into ≤20K ZIP groups (`GETLEADS_PLACES_PARTITION_TARGET`, max 64 parts), durable per-part CSVs
  (`{job_id}.part{i}.csv`) so restarts resume without re-billing done parts; mid-run budget exhaustion
  finalizes a clearly-labeled **PARTIAL** result (never cached). (c) **cities filter** expanded to exact
  ZIPs via `us_zips.csv` (new `centers.get_zips_for_states`; GetLeads stored-city values are dirty).
  (d) **External API** `POST /api/external/scraper/places/{count,jobs}` (API-key, envelope, `dry_run`
  default) via async `impl_places_count`/`impl_places_fetch`. (e) **MCP tools**
  `count_local_businesses_database` (free) + `fetch_local_businesses_database` (dry_run default).
  (f) UI: city input, ⚡CACHED badge, auto-split messaging, **"Scrape Live Instead"** one-click fallback
  on budget-failed cards. Live-E2E lessons baked into tests: the export_url **302-redirects** (follow it)
  and the export CSV ships **Title Case headers** (`Business Name`, `Primary Email`) — `_normalize_row`
  is header-tolerant. Real pull verified: 33 roofers/78701 → 32 rows (1 dup deduped), 18 with email,
  budget +33 exactly; identical re-run served from cache, 0 budget.
- **2026-11-07 shipped:** LeadOcean phase 2 — domain→people discovery (`/v1/companies/{domain}/people`) wired as the TERMINAL discovery tier in all domain arms (pipeline no-LI rescue + main Step 2.4b, list_builder mirrors, unified-API executor; 1 search record/row, 25M/mo window, row-capped, has_email-only, 404 domain-miss cached 7d; `leadocean_people` normalizer + stats) + search-window cooldown (`pace.search` arms `search_exhausted`) + FREE industry counts endpoints (`GET /api/enrichment/leadocean/count`, `/leadocean/industries`; 532-value enum `leadocean_industries.py`).
- **2026-11-06 shipped:** LeadOcean provider added as tier 4 (after quickenrich; work email + personal fallback by LinkedIn URL; daily-wall cooldown + 7d miss cache; `GET /api/enrichment/leadocean/usage` gauge). Cascade now `contacts_db → smartprospect → quickenrich → leadocean → getleads → blitz → moltsets → better_enrich → wizleads`.
- **2026-10-14 shipped:** MoltSets provider added as tier 6 + BetterEnrich re-enabled as tier 7 (cascade: contacts_db → smartprospect → quickenrich → getleads → blitz → moltsets → better_enrich → wizleads). MoltSets = person email only (linkedin_to_best_email / search_business_email_by_name), one request per person per attempt; fair-use windows (15k rec/5h, 75k/wk) arm a cross-worker cooldown for instant skip; person misses negative-cached (`moltsets_miss`, 14d); `moltsets_usage` ledger + `GET /api/enrichment/moltsets/usage`. New env kill switch `ENABLE_BETTER_ENRICH` (BE credits were 0.1 at re-enable — watch before expecting BE hits). WizLeads back to terminal tier.
- **2026-10-13 shipped:** QuickEnrich upgraded to GTM Unlimited (max plan, unlimited leads) —
  both shared lanes raised 900/280 → **5800/5800 RPM** (plan cap is 6000/min GLOBAL across
  endpoints; code defaults stay 900/280 Standard-safe). Labels in `/flows/help` + MCP oracle now
  read live values from the client. Workflow-skill cascade tables refreshed to the 2026-10-10 order.
- **2026-10-13 shipped (2):** QuickEnrich direct endpoint — `POST /api/enrichment/quickenrich`
  (`routes.py` `quickenrich_direct`): single lookup (`domain` / `linkedin_url` / `domain`+`full_name`)
  or batch (`domains` ≤25, deduplicated, fan-out `QUICKENRICH_BATCH_CONCURRENCY`=5, per-row errors
  isolated); reuses the unified executor with `force_provider="quickenrich"` (no internal contacts_db
  consult) and `contacts_writer` sync; optional `validate_emails` MailTester pass (non-accepted codes
  dropped, `ko` marked invalid in the Contacts DB, validator outage fails open).
- **2026-10-10 shipped:** QuickEnrich provider + cascade reorder. New provider `quickenrich`
  (app.quickenrich.io; `enrichment/quickenrich_client.py`; person email via employee-search +
  domain decision-makers via dataset-search; shared RPM lanes, kill switch
  `ENABLE_QUICKENRICH`). Cascade reordered: contacts_db → smartprospect → quickenrich → getleads →
  blitz → wizleads (Blitz demoted from 2nd for FUP 15M records/mo relief; smartprospect promoted to
  2nd; wizleads last active tier). Also: better_enrich kill-switch bypass fix (global disable now
  beats force_provider/selected_providers in list_builder).
- **2026-09-29 shipped:** Website-email followup — when a domain job (Flow 1 / google_maps_chain /
  TAM-chained) finishes, its no-email domains auto-submit to the webscrapedash scrape-emails API
  (`enrichment/webscrape_followup.py`, lease-guarded poller in lifespan, `webscrape_followups` table
  in jobs.db; manual backfill button on historical cards). Second CSV download button + email/Slack/
  owner notify on completion (`GET /api/enrichment/jobs/{id}/webscrape-followup/download?token=`).
  Excluded: Flow 3, `website_only`, restricted-provider jobs. Webhook fast path dormant until
  `WEBSCRAPER_WEBHOOK_SECRET` set (poller-only meanwhile). Nightly sync gained a 48h trailing-window
  re-scan (`WEBSITE_SCRAPE_LOOKBACK_HOURS`) — remote `completed_at` is stamped mid-pipeline.
- **2026-09-23 shipped:** Indonesia scraper country (288 centers) + campaign buckets — `POST /api/scraper/jobs`
  accepts `group` (sanitized label → `jobs.group_name`); grouped jobs render as one collapsed folder card
  in the UI with a merged-CSV download (`GET /api/scraper/jobs/group/{name}/download`, streams all group
  CSVs single-header, works mid-campaign). Resume propagates group membership.
- **2026-09-17 shipped:** TAM UI page ("Find Companies (TAM)" — replaces the old sync Company Search page) + every TAM company auto-saved to the contacts DB.
- **2026-09-16 shipped:** TAM-by-People flow (`/flows/tam`), `exact_titles`/`include_phone`/`phone_for_all`
  request fields, `dm_previous_companies`/`dm_previous_titles` CSV columns, Blitz find-people prepass +
  miss-store + phone bundle — full contract in **Section I** of the API reference.
