"""
Shared database connection and initialization for the unified jobs database.

This module provides:
- Thread-local database connections
- Unified schema with job_type discriminator
- Parent-child job relationships for chaining
- Daily API request tracking for non-admin users
"""

from __future__ import annotations

import logging
import os
import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

logger = logging.getLogger(__name__)

DATA_DIR = Path(__file__).parent.parent / "data"
DATA_DIR.mkdir(exist_ok=True)
DB_PATH = DATA_DIR / "jobs.db"

# Cache configuration
CACHE_DIR = Path("/mnt/disk/lead-generation-platform/cache")
CACHE_DIR.mkdir(parents=True, exist_ok=True)
CACHE_EXPIRY_DAYS = 90  # 90-day cache freshness as requested

_local = threading.local()

# Daily API request ceiling for non-admin users (admins are exempt, as before).
# Per-user overrides live in users.daily_quota (set by admins via
# POST /api/admin/users/{id}/quota); NULL there falls back to this env
# default. Raised 50k → 100k for the multi-user rollout (2026-11-26).
DEFAULT_USER_DAILY_QUOTA = int(os.getenv("DEFAULT_USER_DAILY_QUOTA", "100000"))
# Legacy alias kept one release so any straggler reference keeps resolving.
NON_ADMIN_DAILY_REQUEST_LIMIT = DEFAULT_USER_DAILY_QUOTA

# Quota-day boundary (2026-12-04 audit): the daily allowance used to roll at
# 00:00 UTC = 05:30 IST, so overnight jobs silently billed the "next" day for
# an all-IST user base (Rashi incident: 40,770 surprise requests). The quota
# day now rolls at midnight in QUOTA_TZ (default Asia/Kolkata — fixed UTC+5:30,
# no DST). Deployment note: ship inside the 00:00–18:30 UTC window, where the
# IST date string equals the UTC date string, so no row gets a fresh allowance.
QUOTA_TZ_NAME = os.getenv("QUOTA_TZ", "Asia/Kolkata")
try:
    QUOTA_TZ = ZoneInfo(QUOTA_TZ_NAME)
except Exception:  # unknown tz name — fall back to the previous behavior
    logger.warning("QUOTA_TZ %r unavailable — falling back to UTC", QUOTA_TZ_NAME)
    QUOTA_TZ = timezone.utc
    QUOTA_TZ_NAME = "UTC"

# 60s per-process cache for resolved per-user quotas: the limit check runs on
# hot scraper/external paths and the SELECT should not repeat per request.
# Invalidation on admin change is best-effort (invalidate_quota_cache) plus
# TTL expiry — a ≤60s lag on a freshly-raised quota is acceptable.
_quota_cache: dict[str, tuple[int, float]] = {}
_QUOTA_CACHE_TTL_S = 60.0


def get_user_daily_quota(user_id: str) -> int:
    """Resolve a user's daily request ceiling.

    ``users.daily_quota`` when set, else ``DEFAULT_USER_DAILY_QUOTA``.
    Read-only SELECT, cached 60s per process; a missing users table (fresh
    test env) falls back to the env default rather than failing the request.
    """
    now = time.monotonic()
    cached = _quota_cache.get(user_id)
    if cached and now - cached[1] < _QUOTA_CACHE_TTL_S:
        return cached[0]
    quota = DEFAULT_USER_DAILY_QUOTA
    try:
        row = get_db().execute(
            "SELECT daily_quota FROM users WHERE user_id = ?", (user_id,)
        ).fetchone()
        # IS NOT NULL semantics (2026-12-04): 0 is a real override (block all
        # scraping for that user), only NULL falls back to the env default.
        # The old truthy check silently ignored an admin's explicit 0.
        if row is not None and row["daily_quota"] is not None:
            quota = int(row["daily_quota"])
    except sqlite3.Error:
        pass
    _quota_cache[user_id] = (quota, now)
    return quota


def invalidate_quota_cache(user_id: str | None = None) -> None:
    """Drop cached quota resolution (all users, or one). Called by the admin
    quota endpoint so a change is visible without waiting out the TTL."""
    if user_id is None:
        _quota_cache.clear()
    else:
        _quota_cache.pop(user_id, None)


def get_db() -> sqlite3.Connection:
    """Return a per-thread SQLite connection with row factory enabled."""
    if not hasattr(_local, "conn") or _local.conn is None:
        conn = sqlite3.connect(str(DB_PATH), check_same_thread=False, timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA journal_size_limit=200000000")
        # 2000 pages (~8MB): at the old 400 pages, heavy scrape storms tripped
        # auto-checkpoint on nearly every commit, multiplying the BUSY windows
        # that wedged connections (2026-11-04 incident). journal_size_limit
        # above still bounds the post-checkpoint WAL size.
        conn.execute("PRAGMA wal_autocheckpoint=2000")
        conn.execute("PRAGMA synchronous=NORMAL")
        _local.conn = conn
    return _local.conn


def is_busy_error(exc: BaseException) -> bool:
    """True when an exception is SQLite reporting DB/table/lock contention.

    These are exactly the errors whose swallow-and-continue handling used to
    wedge the thread's connection (see recycle_db).
    """
    msg = str(exc).lower()
    return "locked" in msg or "busy" in msg


def recycle_db(reason: str = "") -> None:
    """Close this thread's connection; the next get_db() reconnects fresh.

    A connection that hit SQLITE_BUSY mid-commit / mid-auto-checkpoint can
    keep holding WAL shm locks (CHECKPOINT byte 124 / RECOVER byte 125) for
    the life of the process. After that, every later write on the thread
    fails with 'database is locked' — the runner wedged for hours, the WAL
    bloated to GBs, and only a service restart recovered it (incidents
    2026-10-24, 10-30, 10-31 and 11-04). Closing the fd releases all held
    locks at once. In-flight callers still holding the old conn object get a
    clean ProgrammingError that their existing task-level handlers catch;
    every store helper re-fetches via get_db(), so the next call reconnects.
    """
    conn = getattr(_local, "conn", None)
    _local.conn = None
    if conn is None:
        return
    try:
        conn.rollback()
    except sqlite3.Error:
        pass
    try:
        conn.close()
    except sqlite3.Error:
        pass
    if reason:
        logger.warning("recycled thread-local DB connection: %s", reason)


def init_db() -> None:
    """
    Initialize the unified database schema.

    Creates tables for both scraper and enrichment jobs with a job_type discriminator.
    Also creates the shared job_events table and indexes.
    """
    c = get_db()

    c.executescript(
        """
        CREATE TABLE IF NOT EXISTS jobs (
            job_id        TEXT PRIMARY KEY,
            user_id       TEXT,
            job_type      TEXT NOT NULL,  -- 'scraper' | 'enrichment' | 'phone_enrichment'
            status        TEXT NOT NULL DEFAULT 'queued',  -- queued | running | done | failed
            parent_job_id TEXT,          -- FK to jobs.job_id (for chaining)

            -- Scraper-specific fields (NULL for enrichment/phone_enrichment jobs)
            query         TEXT,
            regions       TEXT,          -- JSON
            total_tasks   INTEGER,
            done_tasks    INTEGER,
            result_count  INTEGER,

            -- Enrichment-specific fields (NULL for scraper/phone_enrichment jobs)
            total         INTEGER,       -- Total rows to enrich
            processed     INTEGER,       -- Rows processed
            emails_found  INTEGER,
            filename      TEXT,
            domain_col    TEXT,
            original_filename TEXT,     -- Original uploaded filename (for display)
            selected_providers TEXT,   -- JSON array of providers user selected (e.g., ["contacts_db","blitz","wizleads","better_enrich"])
            used_providers TEXT,       -- JSON array of providers that actually executed (e.g., ["contacts_db","blitz"])

            -- Phone Enrichment-specific fields (NULL for scraper/enrichment jobs)
            linkedin_col  TEXT,         -- Column name containing LinkedIn URLs
            phones_found  INTEGER,     -- Number of phones found

            -- Common fields
            error         TEXT,
            output_path   TEXT,
            created_at    TEXT NOT NULL,
            updated_at    TEXT NOT NULL,
            last_heartbeat TEXT,        -- Set by background heartbeat task every 30s; used for stale detection

            FOREIGN KEY (user_id) REFERENCES users(user_id),
            FOREIGN KEY (parent_job_id) REFERENCES jobs(job_id)
        );

        CREATE TABLE IF NOT EXISTS job_events (
            id      INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id  TEXT NOT NULL,
            seq     INTEGER NOT NULL,
            payload TEXT NOT NULL,  -- JSON event
            FOREIGN KEY (job_id) REFERENCES jobs(job_id)
        );

        CREATE TABLE IF NOT EXISTS daily_api_requests (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id     TEXT NOT NULL,
            date        TEXT NOT NULL,  -- quota-day date (QUOTA_TZ) in YYYY-MM-DD format
            request_count INTEGER NOT NULL DEFAULT 0,
            UNIQUE(user_id, date),
            FOREIGN KEY (user_id) REFERENCES users(user_id)
        );

        -- Per-job usage attribution (2026-12-04 audit): one row per job per
        -- quota-day, settled atomically with the task checkpoint. Lets the
        -- quota panel explain WHERE today's usage came from — including work
        -- done by jobs STARTED on a previous quota-day (overnight carryover).
        CREATE TABLE IF NOT EXISTS daily_api_requests_by_job (
            user_id     TEXT NOT NULL,
            date        TEXT NOT NULL,
            job_id      TEXT NOT NULL,
            claimed     INTEGER NOT NULL DEFAULT 0,  -- capacity units claimed pre-dispatch (PR2 windows)
            attempts    INTEGER NOT NULL DEFAULT 0,  -- settled API attempts
            tasks_completed INTEGER NOT NULL DEFAULT 0,
            tasks_failed    INTEGER NOT NULL DEFAULT 0,
            released    INTEGER NOT NULL DEFAULT 0,  -- capacity returned unused
            uncertain   INTEGER NOT NULL DEFAULT 0,  -- unresolvable after a crash
            PRIMARY KEY (user_id, date, job_id)
        );

        CREATE INDEX IF NOT EXISTS idx_job_events_job_seq
            ON job_events (job_id, seq);

        CREATE INDEX IF NOT EXISTS idx_jobs_user_type
            ON jobs (user_id, job_type, created_at);

        CREATE INDEX IF NOT EXISTS idx_jobs_parent
            ON jobs (parent_job_id);

        CREATE INDEX IF NOT EXISTS idx_daily_api_requests_user_date
            ON daily_api_requests (user_id, date);

        -- API Keys table for programmatic access
        CREATE TABLE IF NOT EXISTS api_keys (
            key_id        TEXT PRIMARY KEY,
            user_id       TEXT NOT NULL,
            key_hash      TEXT NOT NULL,
            key_plain     TEXT NOT NULL,  -- Plain text key for viewing (in production, encrypt this!)
            name          TEXT NOT NULL,
            created_at    TEXT NOT NULL,
            last_used_at  TEXT,
            is_active     INTEGER NOT NULL DEFAULT 1,
            FOREIGN KEY (user_id) REFERENCES users(user_id)
        );

        CREATE INDEX IF NOT EXISTS idx_api_keys_user
            ON api_keys (user_id);

        CREATE INDEX IF NOT EXISTS idx_api_keys_hash
            ON api_keys (key_hash);

        -- Phone Enrichments cache table (stores phone lookup results for caching)
        CREATE TABLE IF NOT EXISTS phone_enrichments (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            linkedin_url TEXT UNIQUE NOT NULL,
            phone_number TEXT,
            phone_found INTEGER NOT NULL,  -- 1 = true, 0 = false
            enriched_at TEXT NOT NULL
        );

        -- Persistent job state (survives worker restarts)
        -- Stores _cancelled_jobs and _active_jobs sets so worker recycling doesn't lose them
        CREATE TABLE IF NOT EXISTS job_state (
            job_id    TEXT PRIMARY KEY,
            state     TEXT NOT NULL,  -- 'cancelled' | 'active'
            set_at    TEXT NOT NULL,
            FOREIGN KEY (job_id) REFERENCES jobs(job_id)
        );

        CREATE INDEX IF NOT EXISTS idx_job_state_type
            ON job_state (state);

        -- Per-row enrichment checkpoints (incremental resume support)
        -- Tracks processed row indices per enrichment job so a resumed run
        -- can skip already-completed rows. Idempotent — the live DB already
        -- has this table (created by migrations/add_checkpoint_support.py),
        -- so this is a no-op there; fresh DBs need it.
        CREATE TABLE IF NOT EXISTS job_checkpoints (
            job_id      TEXT NOT NULL,
            row_index   INTEGER NOT NULL,
            processed_at TEXT NOT NULL,
            PRIMARY KEY (job_id, row_index)
        );

        CREATE INDEX IF NOT EXISTS idx_checkpoints_job
            ON job_checkpoints (job_id);

        -- Domain-keyed enrichment checkpoints (2026-08-24). Positional
        -- job_checkpoints are written in the PARENT job's deduped-subset index
        -- space, but /restart filters against the FULL re-deduped file — an
        -- index-space mismatch that re-enriched already-done domains (the
        -- hyperke-saas chain). Resume now also unions the DONE DOMAINS across
        -- the whole restart chain. Idempotent CREATE IF NOT EXISTS: existing
        -- installs get the table on next boot; done jobs' rows are removed by
        -- cleanup_checkpoints alongside the index rows.
        CREATE TABLE IF NOT EXISTS job_checkpoints_domains (
            job_id      TEXT NOT NULL,
            domain      TEXT NOT NULL,
            processed_at TEXT NOT NULL,
            PRIMARY KEY (job_id, domain)
        );

        CREATE INDEX IF NOT EXISTS idx_checkpoints_domain_job
            ON job_checkpoints_domains (job_id);

        CREATE INDEX IF NOT EXISTS idx_phone_enrichments_url
            ON phone_enrichments (linkedin_url);

        -- Contacts DB write-back outbox (2026-06-14)
        -- Durable retry queue for write_enrichment_result() calls that fail
        -- with transient errors. Idempotent — the underlying upsert is keyed
        -- by email, so re-sending a queued payload is safe.
        CREATE TABLE IF NOT EXISTS contacts_write_outbox (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id          TEXT,
            row_index       INTEGER,
            payload_json    TEXT NOT NULL,
            status          TEXT NOT NULL DEFAULT 'pending',  -- pending|done|failed
            attempt_count   INTEGER NOT NULL DEFAULT 0,
            last_error      TEXT,
            next_retry_at   INTEGER NOT NULL DEFAULT 0,
            created_at      TEXT NOT NULL,
            updated_at      TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_outbox_status
            ON contacts_write_outbox (status, next_retry_at);

        CREATE INDEX IF NOT EXISTS idx_outbox_job
            ON contacts_write_outbox (job_id, row_index);

        -- Cross-process token-bucket rate limiter state (2026-08-14)
        -- Shared across gunicorn workers via SQLite (WAL). One row per
        -- provider; shared/rate_limiter.py performs atomic refills under
        -- BEGIN IMMEDIATE. Idempotent — the limiter module also creates
        -- this lazily as defense in depth.
        CREATE TABLE IF NOT EXISTS provider_rate_limit (
            provider       TEXT PRIMARY KEY,
            tokens         REAL NOT NULL,
            last_refill_ts REAL NOT NULL,
            capacity       REAL NOT NULL,
            refill_per_sec REAL NOT NULL
        );

        -- Blitz fair-usage meter (2026-09-13). Every 2xx Blitz response
        -- carries a top-level fair_usage object (records_used per response,
        -- records_remaining against the 15M records/month plan cap,
        -- next_reset_at). call_tracker captures it: single-row snapshot of
        -- the latest gauge + one rollup row per UTC day for burn-rate trend.
        -- Idempotent — call_tracker also creates these lazily as defense in
        -- depth.
        CREATE TABLE IF NOT EXISTS blitz_fair_use (
            id                INTEGER PRIMARY KEY CHECK (id = 1),
            endpoint          TEXT    NOT NULL,
            records_used      REAL,
            records_remaining REAL,
            next_reset_at     TEXT,
            rate_limit        TEXT,
            request_id        TEXT,
            updated_at        TEXT    NOT NULL
        );
        CREATE TABLE IF NOT EXISTS blitz_fair_use_daily (
            day               TEXT PRIMARY KEY,
            records_remaining REAL,
            next_reset_at     TEXT,
            updated_at        TEXT NOT NULL
        );

        -- Email-quality scoreboard (2026-09-13): per-(day, provider,
        -- endpoint, email_status) counters from the call_tracker response
        -- hook. VALID/CATCH_ALL/INVALID from providers reporting per-email
        -- status; UNKNOWN otherwise. Idempotent — call_tracker also creates
        -- it lazily as defense in depth.
        CREATE TABLE IF NOT EXISTS provider_email_quality_daily (
            day          TEXT    NOT NULL,
            provider     TEXT    NOT NULL,
            endpoint     TEXT    NOT NULL,
            email_status TEXT    NOT NULL,
            responses    INTEGER NOT NULL DEFAULT 0,
            emails       INTEGER NOT NULL DEFAULT 0,
            updated_at   TEXT    NOT NULL,
            PRIMARY KEY (day, provider, endpoint, email_status)
        );

        -- SEG (Secure Email Gateway) MX classification cache (2026-08-25).
        -- Written by enrichment/seg.py: one row per normalized domain, both
        -- contacts-DB hits (source='contacts_db') and DoH scan results
        -- (source='doh'). Domains no layer could classify are negative-cached
        -- with seg_classification='' (empty-string sentinel, column is NOT
        -- NULL but '' is legal) so repeated misses don't re-hit the API/DNS;
        -- '' rows are re-checked after a 7-day TTL via fetched_at. Idempotent
        -- CREATE IF NOT EXISTS — no migration of existing tables.
        CREATE TABLE IF NOT EXISTS domain_seg_cache (
            domain            TEXT PRIMARY KEY,
            seg_classification TEXT,
            seg_provider       TEXT,
            source             TEXT NOT NULL DEFAULT '',
            mx_hosts           TEXT,                      -- JSON array text
            fetched_at         TEXT NOT NULL DEFAULT (datetime('now'))
        );

        CREATE INDEX IF NOT EXISTS idx_domain_seg_cache_fetched
            ON domain_seg_cache(fetched_at);

        -- Website-scrape nightly sync state (2026-08-26). Single row (id=1)
        -- holding the incremental watermark (remote terminal completed_at of
        -- the last fully-pushed batch) plus last-run telemetry. Written ONLY
        -- by the standalone sync process (enrichment/website_scrape_sync.py);
        -- the app creates the table and reads it for the UI "data as of"
        -- display. Idempotent CREATE IF NOT EXISTS — no migration.
        CREATE TABLE IF NOT EXISTS website_scrape_sync_state (
            id               INTEGER PRIMARY KEY CHECK (id = 1),
            watermark        TEXT,
            watermark_id     INTEGER,
            last_run_at      TEXT,
            last_run_status  TEXT,
            rows_pulled      INTEGER NOT NULL DEFAULT 0,
            rows_pushed      INTEGER NOT NULL DEFAULT 0,
            skipped_junk     INTEGER NOT NULL DEFAULT 0,
            errors           INTEGER NOT NULL DEFAULT 0
        );

        -- Per-user activity audit log (2026-11-26). One row per audited
        -- action: every non-GET /api/* mutation, download-shaped GETs,
        -- logins (success + failure) and admin operations. Written ONLY via
        -- shared/audit.py's batched writer thread (queue + executemany,
        -- ≤1 commit/s per worker) or its sync=True login path — never inline
        -- from request handlers, per the write-contention doctrine
        -- (shared/auth.py last_used debounce RCA 2026-08-24). Retention:
        -- pruned at boot to AUDIT_RETENTION_DAYS (default 90) by main.py's
        -- _maybe_prune_audit_log, marker-file deduped across the 4 workers.
        CREATE TABLE IF NOT EXISTS user_activity_log (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            ts          TEXT NOT NULL,     -- ISO-8601 UTC
            user_id     TEXT,              -- NULL for unauthenticated (401) requests
            email       TEXT,              -- attempted email on login_failed
            key_id      TEXT,              -- API-key identity when key-authed
            action      TEXT NOT NULL,     -- 'login','login_failed','job.cancel','download','admin.…'
            method      TEXT,
            path        TEXT,              -- request path, ids intact
            resource_id TEXT,              -- UUID / group name / cache id extracted from path
            status      INTEGER,
            ip          TEXT,
            meta        TEXT               -- small JSON blob (≤2KB)
        );

        CREATE INDEX IF NOT EXISTS idx_ual_ts
            ON user_activity_log (ts);

        CREATE INDEX IF NOT EXISTS idx_ual_action_ts
            ON user_activity_log (action, ts);

        -- email + ip indexes serve the admin activity feed filter and the
        -- login lockout COUNT respectively; both must stay index-served
        -- because count_recent runs on every login attempt.
        CREATE INDEX IF NOT EXISTS idx_ual_email_ts
            ON user_activity_log (email, ts);

        CREATE INDEX IF NOT EXISTS idx_ual_ip_ts
            ON user_activity_log (ip, ts);
        """
    )

    # Safe migrations: add columns to existing jobs table (idempotent).
    # (job_events/users are created above by the script, or by auth.init_auth_db
    # / history on an existing install — the script's CREATE IF NOT EXISTS no-ops.)
    # last_heartbeat must migrate AFTER the CREATE so a FRESH database — where
    # jobs did not exist before this call — does not crash on the ALTER.
    try:
        c.execute("SELECT last_heartbeat FROM jobs LIMIT 1")
    except sqlite3.OperationalError:
        c.execute("ALTER TABLE jobs ADD COLUMN last_heartbeat TEXT")
    existing_columns = {row[1] for row in c.execute("PRAGMA table_info(jobs)").fetchall()}
    if "used_providers" not in existing_columns:
        c.execute("ALTER TABLE jobs ADD COLUMN used_providers TEXT DEFAULT ''")
    if "selected_providers" not in existing_columns:
        c.execute("ALTER TABLE jobs ADD COLUMN selected_providers TEXT DEFAULT ''")
    # Per-provider email counters (2026-06-12) — surface in frontend job
    # stats. Frontend line ~2633 in frontend/index.html reads
    # job.emails_wizleads; without this column the value is undefined.
    for col in (
        "emails_contacts_db",
        "emails_blitz",
        "emails_smartprospect",
        "emails_better_enrich",
        "emails_wizleads",
        "emails_prospeo",
    ):
        if col not in existing_columns:
            c.execute(f"ALTER TABLE jobs ADD COLUMN {col} INTEGER DEFAULT 0")
    # Identifier column mappings (2026-06-12) — survive restarts and resume.
    for col in (
        "linkedin_url_col",
        "phone_col",
        "company_name_col",
        "existing_email_col",
    ):
        if col not in existing_columns:
            c.execute(f"ALTER TABLE jobs ADD COLUMN {col} TEXT DEFAULT ''")
    # Partial output path (2026-06-14) — tracks where the in-progress CSV
    # was renamed to when a job was abandoned. Used by the resume flow to
    # surface a "Download Partial" button and to merge into the restarted
    # job's output. Without this column the user had no way to recover any
    # rows that were completed before a server crash.
    if "partial_output_path" not in existing_columns:
        c.execute("ALTER TABLE jobs ADD COLUMN partial_output_path TEXT DEFAULT ''")
    # Pre-processing flags (2026-06-16) — two user-toggleable knobs that
    # run before the provider cascade: normalize_domains (whether
    # identifier_utils.normalize_domain() is applied per row) and
    # dedupe_by_domain (whether to collapse input rows by the domain
    # column before enrichment). deduped_rows counts the collapsed rows;
    # dedupe_skipped_domains stores the raw values of the dropped rows
    # for auditability. Defaults preserve prior behavior.
    for col, default in (
        ("normalize_domains", "1"),
        ("dedupe_by_domain", "1"),
        ("deduped_rows", "0"),
    ):
        if col not in existing_columns:
            c.execute(
                f"ALTER TABLE jobs ADD COLUMN {col} INTEGER DEFAULT {default}"
            )
    if "dedupe_skipped_domains" not in existing_columns:
        c.execute("ALTER TABLE jobs ADD COLUMN dedupe_skipped_domains TEXT DEFAULT ''")
    # Source provenance (2026-07-30) — distinguishes how an enrichment job
    # originated so the UI can label/filter jobs by origin in one click,
    # disambiguating the overloaded parent_job_id (scraper-chain vs restart):
    #   'google_maps_chain' — chained from a Google Maps scraper job
    #   'csv_upload'        — started from a manually-uploaded domains CSV
    #   'restart'           — resumed/restarted from a prior enrichment job
    if "source_type" not in existing_columns:
        c.execute("ALTER TABLE jobs ADD COLUMN source_type TEXT DEFAULT ''")
    # Website-only mode flag (2026-08-27) — Flow 1 jobs run with
    # website_only=True read exclusively from the website_scrape cohort in the
    # Contacts DB (zero paid providers). Persisted so restarts/resumes keep
    # the mode; '0'/NULL = normal cascade (today's behavior).
    if "website_only" not in existing_columns:
        c.execute("ALTER TABLE jobs ADD COLUMN website_only INTEGER DEFAULT 0")
    # Human-readable job title. Scraper jobs have used it via a legacy
    # migration; enrichment TAM jobs (2026-09-18) set it to the submitted-
    # filter summary so the Jobs page shows WHAT was run, not a generated
    # filename. Guarded ALTER keeps fresh installs + test DBs in sync with
    # the already-migrated production table.
    if "display_name" not in existing_columns:
        c.execute("ALTER TABLE jobs ADD COLUMN display_name TEXT")
    # Resume claim marker (2026-08-24) — cross-process mutex for enrichment
    # auto-resume. The 4-worker fan-out bug (hyperke-saas chain, 4 children in
    # 5ms) happened because the "already has a child?" check and the child
    # creation were not atomic. The claim transaction sets this timestamp on
    # the abandoned parent inside BEGIN IMMEDIATE; only the winner proceeds to
    # build the resume child. NULL = never claimed.
    if "resume_claimed_at" not in existing_columns:
        c.execute("ALTER TABLE jobs ADD COLUMN resume_claimed_at TEXT")
    # Strict-title gate drop counter (2026-10-06): how many off-ICP people
    # the local title gate filtered out of this job. Bumped atomically by
    # append_event from the per-domain progress events; surfaced on the job
    # card badge ("Strict titles ON · N off-ICP filtered") so users can see
    # the gate working instead of inferring it from the CSV.
    if "title_gate_dropped" not in existing_columns:
        c.execute("ALTER TABLE jobs ADD COLUMN title_gate_dropped INTEGER DEFAULT 0")

    # Retained catch-all candidate counter (PR-1.2, 2026-11-11): rows whose
    # dm_email_catch_all column carries at least one `mb` candidate the
    # accept policy rejected. Same guarded-ALTER pattern; surfaced on the job
    # card so operators can see how much was retained vs dropped.
    if "catch_all_retained" not in existing_columns:
        c.execute("ALTER TABLE jobs ADD COLUMN catch_all_retained INTEGER DEFAULT 0")

    # AM-feedback 2026-11-27: TAM discovery sources + budget mode persisted so
    # job cards report what ACTUALLY ran (the "Blitz company search" label was
    # hardcoded and misrepresented multi-provider runs).
    if "tam_sources" not in existing_columns:
        c.execute("ALTER TABLE jobs ADD COLUMN tam_sources TEXT DEFAULT ''")
    if "tam_budget_mode" not in existing_columns:
        c.execute("ALTER TABLE jobs ADD COLUMN tam_budget_mode TEXT DEFAULT ''")

    # Quota semantics PR2 (2026-12-04): capacity windows acquired BEFORE
    # dispatch, and quota-pause distinct from manual stop. quota_paused=1 on
    # a 'stopped' job means "paused at the daily allowance — auto-continues
    # after reset"; resume_reason distinguishes crash-resume children from
    # quota-continuation children (different retry budgets, PR3).
    if "quota_paused" not in existing_columns:
        c.execute("ALTER TABLE jobs ADD COLUMN quota_paused INTEGER DEFAULT 0")
    if "resume_reason" not in existing_columns:
        c.execute("ALTER TABLE jobs ADD COLUMN resume_reason TEXT DEFAULT ''")
    # PR4 (2026-12-04): durable runner-phase marker. The 2026-12-03 stall
    # (job aed4d1a3: crawl finished at 06:33, runner hung inside gather for
    # 16h with live heartbeats) was undiagnosable because journald rotated
    # the logs — the phase lives on the job row now.
    if "runner_phase" not in existing_columns:
        c.execute("ALTER TABLE jobs ADD COLUMN runner_phase TEXT DEFAULT ''")
    # Fresh-install parity (2026-12-04): these legacy columns exist in every
    # long-lived install (added ad-hoc over 2026-06..09) but were never in the
    # base CREATE, so a fresh init_db() produced a jobs table the stores'
    # INSERTs rejected ("no such column"). Guarded ALTERs keep both aligned.
    for col, ddl in (
        ("cancelled_at", "TEXT"),
        ("cascade_config", "TEXT DEFAULT ''"),
        ("checkpoint_count", "INTEGER DEFAULT 0"),
        ("first_name_col", "TEXT DEFAULT ''"),
        ("group_name", "TEXT"),
        ("hidden_from_ui", "INTEGER DEFAULT 0"),
        ("is_resumable", "INTEGER DEFAULT 1"),
        ("last_name_col", "TEXT DEFAULT ''"),
        ("max_results", "INTEGER DEFAULT 5"),
        ("name_col", "TEXT DEFAULT ''"),
        ("restart_count", "INTEGER DEFAULT 0"),
    ):
        if col not in existing_columns:
            c.execute(f"ALTER TABLE jobs ADD COLUMN {col} {ddl}")
    # daily_api_requests_by_job predates the claimed column in production
    # (PR-1 deploy) — guarded ALTER keeps fresh + existing installs aligned.
    byjob_cols = {
        r["name"] for r in c.execute("PRAGMA table_info(daily_api_requests_by_job)")
    }
    if byjob_cols and "claimed" not in byjob_cols:
        c.execute(
            "ALTER TABLE daily_api_requests_by_job ADD COLUMN claimed INTEGER NOT NULL DEFAULT 0"
        )

    c.commit()


def _today_date() -> str:
    """Return today's quota-day date in YYYY-MM-DD format (QUOTA_TZ calendar)."""
    return datetime.now(QUOTA_TZ).strftime("%Y-%m-%d")


def quota_resets_at(now: datetime | None = None) -> datetime:
    """Next midnight in QUOTA_TZ (aware datetime). Quota day boundary."""
    current = now.astimezone(QUOTA_TZ) if now else datetime.now(QUOTA_TZ)
    tomorrow = (current + timedelta(days=1)).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    return tomorrow


def quota_day_for(ts: datetime) -> str:
    """Quota-day date string for an arbitrary aware datetime (attribution)."""
    return ts.astimezone(QUOTA_TZ).strftime("%Y-%m-%d")


def settle_quota_usage(
    conn: sqlite3.Connection,
    user_id: str,
    job_id: str,
    attempts: int = 0,
    tasks_completed: int = 0,
    tasks_failed: int = 0,
    released: int = 0,
    uncertain: int = 0,
    claimed: int = 0,
    daily_delta: int | None = None,
    day: str | None = None,
) -> None:
    """Settle usage into the quota ledgers on the caller's open transaction.

    Runs on the caller's connection WITHOUT committing, so it joins the
    caller's atomic unit (task-checkpoint write + usage settlement commit or
    roll back together — closing the batch-of-10 window that lost up to 9
    requests per crash, 2026-12-04 audit). Must be called between the
    caller's DML and the caller's commit().

    Semantics (PR2):
      - ``daily_delta``: units added to daily_api_requests (the enforcement
        counter). Defaults to ``attempts`` (window-less paths). Windowed
        settlement passes 0 — the daily row moved at claim time.
      - ``claimed``: capacity units claimed pre-dispatch (claims book
        claimed + daily_delta, with ``attempts`` left for real outcomes).
      - ``attempts``: settled API attempts (by-job attribution only when a
        claim already carried the daily side).
    """
    if (attempts == 0 and tasks_completed == 0 and tasks_failed == 0
            and released == 0 and uncertain == 0 and claimed == 0):
        return
    if daily_delta is None:
        daily_delta = attempts
    today = day or _today_date()
    if daily_delta:
        conn.execute(
            """
            INSERT INTO daily_api_requests (user_id, date, request_count)
            VALUES (?, ?, ?)
            ON CONFLICT(user_id, date) DO UPDATE SET
                request_count = request_count + ?
            """,
            (user_id, today, daily_delta, daily_delta),
        )
    conn.execute(
        """
        INSERT INTO daily_api_requests_by_job
            (user_id, date, job_id, claimed, attempts, tasks_completed, tasks_failed, released, uncertain)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(user_id, date, job_id) DO UPDATE SET
            claimed = claimed + excluded.claimed,
            attempts = attempts + excluded.attempts,
            tasks_completed = tasks_completed + excluded.tasks_completed,
            tasks_failed = tasks_failed + excluded.tasks_failed,
            released = released + excluded.released,
            uncertain = uncertain + excluded.uncertain
        """,
        (user_id, today, job_id, claimed, attempts, tasks_completed, tasks_failed, released, uncertain),
    )


def claim_quota_capacity(user_id: str, job_id: str, requested: int) -> int:
    """Atomically claim up to ``requested`` units of today's remaining quota.

    PRE-DISPATCH acquisition (PR2): the runner calls this BEFORE making API
    requests, so collective consumption across concurrent jobs/workers can
    never exceed the user's daily allowance — every spent unit was inside a
    claimed window, and windows are serialized by BEGIN IMMEDIATE.

    Claims count as consumed immediately (conservative): a crash forfeits at
    most one unearned window (≤ QUOTA_WINDOW units), reclaimed at resume via
    release_quota_capacity(reconcile=True).

    Returns the granted amount (0..requested); 0 = allowance exhausted.
    """
    if requested <= 0:
        return 0
    conn = get_db()
    today = _today_date()
    quota = get_user_daily_quota(user_id)
    granted = 0
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT request_count FROM daily_api_requests WHERE user_id = ? AND date = ?",
            (user_id, today),
        ).fetchone()
        used = int(row["request_count"]) if row else 0
        available = quota - used
        granted = max(0, min(requested, available))
        if granted > 0:
            settle_quota_usage(
                conn, user_id, job_id, claimed=granted, daily_delta=granted, day=today,
            )
        conn.execute("COMMIT")
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise
    return granted


def release_quota_capacity(user_id: str, job_id: str, reconcile: bool = False) -> int:
    """Return a job's claimed-but-unsettled capacity to the daily allowance.

    Clean finalize (``reconcile=False``): the unused remainder of the last
    claimed window goes back to the user's allowance (daily counter drops,
    by-job ``released`` rises).

    Crash recovery (``reconcile=True``, PR3): same arithmetic, but the
    returned units are also recorded as ``uncertain`` — the worker died with
    them in flight, so whether the upstream API actually consumed them is
    unknowable. We refund policy-wise but surface the uncertainty honestly.

    Quota-day transitions (final verification, 2026-12-04): refunds scan
    EVERY day-row the job claimed against, not just today's — a run that
    claimed at 23:58 IST and finished after midnight must return
    yesterday's unused tail to yesterday's allowance, where it was debited.

    Returns the number of units released.
    """
    conn = get_db()
    released = 0
    try:
        conn.execute("BEGIN IMMEDIATE")
        rows = conn.execute(
            """SELECT date, claimed, attempts, released FROM daily_api_requests_by_job
               WHERE user_id = ? AND job_id = ? AND released < claimed - attempts""",
            (user_id, job_id),
        ).fetchall()
        for row in rows:
            already = int(row["released"] or 0)
            unused = max(0, int(row["claimed"] or 0) - int(row["attempts"] or 0) - already)
            if unused <= 0:
                continue
            uncertain = unused if reconcile else 0
            conn.execute(
                """UPDATE daily_api_requests_by_job
                   SET released = released + ?, uncertain = uncertain + ?
                   WHERE user_id = ? AND date = ? AND job_id = ?""",
                (unused, uncertain, user_id, row["date"], job_id),
            )
            conn.execute(
                """UPDATE daily_api_requests
                   SET request_count = MAX(0, request_count - ?)
                   WHERE user_id = ? AND date = ?""",
                (unused, user_id, row["date"]),
            )
            released += unused
        conn.execute("COMMIT")
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise
    return released


def get_user_available_quota(user_id: str, is_admin: bool) -> int:
    """Unclaimed allowance right now (quota − claimed/consumed today).

    Admins are exempt — returns a large sentinel so callers' >0 checks pass.
    """
    if is_admin:
        return 1 << 30
    return max(0, get_user_daily_quota(user_id) - get_daily_request_count(user_id))


def get_daily_request_count(user_id: str) -> int:
    """Get the API request count for a user today.

    Resilient to a missing ledger table (minimal test fixtures): reads
    failing at the schema level read as 0 — same posture as
    get_user_daily_quota. Production always has the table (init_db).
    """
    c = get_db()
    try:
        row = c.execute(
            "SELECT request_count FROM daily_api_requests WHERE user_id = ? AND date = ?",
            (user_id, _today_date())
        ).fetchone()
    except sqlite3.OperationalError:
        return 0
    return row["request_count"] if row else 0


def check_daily_request_limit(user_id: str, is_admin: bool, estimated_requests: int = 0) -> tuple[bool, str]:
    """
    Check if a user can make more API requests today.

    Args:
        user_id: The user's ID
        is_admin: Whether the user is an admin (admins are exempt from limits)
        estimated_requests: Estimated number of requests for the pending operation

    Returns:
        (allowed: bool, message: str)
    """
    if is_admin:
        return True, ""

    current_count = get_daily_request_count(user_id)
    projected_count = current_count + estimated_requests
    daily_limit = get_user_daily_quota(user_id)

    if projected_count > daily_limit:
        remaining = daily_limit - current_count
        reset_dt = quota_resets_at()
        reset_label = reset_dt.strftime("%I:%M %p").lstrip("0")
        head = (
            f"This job needs ~{estimated_requests:,} API requests but only "
            f"{remaining:,} remain today (used {current_count:,} of {daily_limit:,})."
        )
        if estimated_requests > daily_limit:
            tail = (
                f" Its scope exceeds a full day's quota — narrow the region or "
                f"ask an admin to raise your daily quota."
            )
        else:
            tail = (
                f" Narrow the region, wait for the quota reset at {reset_label} "
                f"{QUOTA_TZ_NAME.split('/')[-1]} time, or ask an admin to raise "
                f"your daily quota."
            )
        return False, head + tail

    return True, ""


def record_api_requests(user_id: str, count: int) -> None:
    """
    Record API requests for a user today.

    Args:
        user_id: The user's ID
        count: Number of requests to record (can be 0, will upsert)
    """
    c = get_db()
    today = _today_date()

    # Upsert: insert or update the request count
    c.execute(
        """
        INSERT INTO daily_api_requests (user_id, date, request_count)
        VALUES (?, ?, ?)
        ON CONFLICT(user_id, date) DO UPDATE SET
            request_count = request_count + ?
        """,
        (user_id, today, count, count)
    )
    c.commit()


def record_api_request(user_id: str) -> None:
    """Record a single API request for a user today."""
    record_api_requests(user_id, 1)


def get_api_quota_status(user_id: str, is_admin: bool) -> dict[str, any]:
    """
    Get the current API quota status for a user.

    Returns a dict with:
        - limit: The daily limit (None for admins)
        - used: Number of requests used today
        - remaining: Number of requests remaining (None for admins)
        - resets_at: When the quota resets (next midnight in QUOTA_TZ)
        - timezone: The quota timezone name
    """
    if is_admin:
        return {
            "limit": None,
            "used": 0,
            "remaining": None,
            "resets_at": None,
            "timezone": QUOTA_TZ_NAME,
            "is_admin": True
        }

    used = get_daily_request_count(user_id)
    daily_limit = get_user_daily_quota(user_id)
    remaining = max(0, daily_limit - used)

    return {
        "limit": daily_limit,
        "used": used,
        "remaining": remaining,
        "resets_at": quota_resets_at().isoformat(),
        "timezone": QUOTA_TZ_NAME,
        "is_admin": False
    }


def get_user_quota_overview(user_id: str, is_admin: bool) -> dict[str, any]:
    """Full quota picture for the scraper UI panel (2026-12-04 audit).

    Distinguishes:
      - consumed:  settled API attempts against today's quota day
      - outstanding: total remaining workload of the user's queued/running
        scraper jobs (can exceed the daily allowance — multi-day work)
      - jobs: per-job attribution of today's consumption, flagged when the
        job was STARTED on an earlier quota-day (overnight carryover)
      - uncertain: attempts that could not be reconciled after a crash
    Admins get is_admin=True and no numbers (exempt, unchanged behavior).
    """
    status = get_api_quota_status(user_id, is_admin)
    if is_admin:
        return {**status, "outstanding": 0, "jobs": [], "uncertain": 0}

    today = _today_date()
    conn = get_db()
    outstanding = 0
    active_jobs: list[dict[str, any]] = []
    try:
        rows = conn.execute(
            """SELECT job_id, status, total_tasks, done_tasks, created_at,
                      COALESCE(display_name, query) AS label
               FROM jobs
               WHERE user_id = ? AND job_type = 'scraper'
                 AND status IN ('queued', 'running')""",
            (user_id,),
        ).fetchall()
        for r in rows:
            remaining_work = max(0, int(r["total_tasks"] or 0) - int(r["done_tasks"] or 0))
            outstanding += remaining_work
            active_jobs.append({
                "job_id": r["job_id"],
                "label": (r["label"] or "")[:80],
                "status": r["status"],
                "remaining_work": remaining_work,
            })
    except sqlite3.Error as exc:
        logger.warning("quota overview: active-jobs query failed: %s", exc)

    by_job: list[dict[str, any]] = []
    uncertain_total = 0
    reserved = 0
    try:
        rows = conn.execute(
            """SELECT j.job_id, j.claimed, j.attempts, j.tasks_completed, j.tasks_failed,
                      j.released, j.uncertain,
                      COALESCE(jb.display_name, jb.query) AS label,
                      jb.created_at, jb.status
               FROM daily_api_requests_by_job j
               LEFT JOIN jobs jb ON jb.job_id = j.job_id
               WHERE j.user_id = ? AND j.date = ?
               ORDER BY j.attempts DESC""",
            (user_id, today),
        ).fetchall()
        for r in rows:
            uncertain_total += int(r["uncertain"] or 0)
            reserved += max(
                0,
                int(r["claimed"] or 0) - int(r["attempts"] or 0) - int(r["released"] or 0),
            )
            created_day = quota_day_for(
                datetime.fromisoformat(r["created_at"])
            ) if r["created_at"] else today
            by_job.append({
                "job_id": r["job_id"],
                "label": (r["label"] or r["job_id"][:8])[:80],
                "status": r["status"],
                "claimed": int(r["claimed"] or 0),
                "attempts": int(r["attempts"] or 0),
                "tasks_completed": int(r["tasks_completed"] or 0),
                "tasks_failed": int(r["tasks_failed"] or 0),
                "uncertain": int(r["uncertain"] or 0),
                "started_previous_day": created_day < today,
            })
    except sqlite3.Error as exc:
        logger.warning("quota overview: by-job query failed: %s", exc)

    return {
        **status,
        "outstanding": outstanding,
        "reserved": reserved,
        "jobs": by_job,
        "active_jobs": active_jobs,
        "uncertain": uncertain_total,
    }


def close_db() -> None:
    """Close the current thread's database connection."""
    if hasattr(_local, "conn") and _local.conn is not None:
        _local.conn.close()
        _local.conn = None
