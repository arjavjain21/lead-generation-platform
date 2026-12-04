"""
Auto-resume of abandoned jobs (2026-08-20 enrichment incident; 2026-08-24 scraper).

When a gunicorn worker dies mid-job (WORKER TIMEOUT murder or max-requests
recycle), the in-worker asyncio job runner dies with it. The reaper marks the
job 'abandoned'. This module closes the loop: freshly-abandoned, resumable
jobs are atomically claimed and resumed through the same code paths as the
user-facing resume/restart endpoints (partial CSV carry-over + checkpoint
skipping — no data loss, no duplicate rows; the resume machinery is proven
in production).

Two independent flows:
  1. Enrichment (boot-time, since 2026-08-20): after the startup reaper runs,
     one worker claims each freshly-abandoned enrichment job and resumes it
     through ``_restart_job_core`` (auto=True).
  2. Scraper (runtime guard, 2026-08-24): the dispatcher's guard loop reaps
     stale-running scraper jobs every minute and immediately re-queues the
     freshly abandoned ones through the resume path (checkpoints preserved).
     Cap: SCRAPER_AUTO_RESUME_MAX_RESTARTS (default 2) counted on the ROOT
     job of the chain — i.e. after 2 automatic retries the job is left for a
     human, exactly as requested ("tried at least 2x before leaving it on
     abandoned").

Safety rails:
- ``try_claim_abandoned`` is an atomic compare-and-set on ``jobs.status``
  (running -> abandoned) so exactly one of the 4 gunicorn workers claims a job.
- Only jobs whose heartbeat went stale RECENTLY (default 24h) are considered,
  so ancient abandoned jobs from weeks ago are not suddenly resurrected.
- ``restart_count`` is capped per job type.
- ``AUTO_RESUME_ENABLED`` env kill-switch (default on).
- Everything is best-effort: an exception here must never block a worker.
"""

from __future__ import annotations

import asyncio
import logging
import os
from typing import Any

from shared import db
from shared.env_utils import env_float

logger = logging.getLogger(__name__)

# Jobs whose heartbeat went stale longer ago than this are NOT auto-resumed
# (they predate this boot cycle; resurrecting weeks-old jobs would surprise
# the user and burn provider credits).
AUTO_RESUME_MAX_STALE_AGE_HOURS = env_float("AUTO_RESUME_MAX_STALE_AGE_HOURS", "24")

# Hard cap on enrichment restart_count — beyond this the job is presumed
# pathological and left for a human.
AUTO_RESUME_MAX_RESTARTS = int(os.getenv("AUTO_RESUME_MAX_RESTARTS", "10"))

# How long to wait after boot before resuming (lets the flood settle and the
# reaper finish marking everything first).
AUTO_RESUME_DELAY_SECONDS = env_float("AUTO_RESUME_DELAY_SECONDS", "15")

# Scraper-specific: max automatic resume attempts per job CHAIN (counted on
# the root job via restart_count). After this, the job stays abandoned for a
# human decision. Default 2 = "try twice automatically, then give up".
SCRAPER_AUTO_RESUME_MAX_RESTARTS = int(os.getenv("SCRAPER_AUTO_RESUME_MAX_RESTARTS", "2"))

# How recently a scraper job must have been abandoned to auto-resume it
# (guards the runtime guard loop from resurrecting old rows when it starts).
SCRAPER_AUTO_RESUME_MAX_ABANDONED_AGE_MINUTES = float(
    os.getenv("SCRAPER_AUTO_RESUME_MAX_ABANDONED_AGE_MINUTES", "30")
)

AUTO_RESUME_ENABLED = os.getenv("AUTO_RESUME_ENABLED", "true").lower() in ("1", "true", "yes")

# Scraper-specific kill-switch (PR3, 2026-12-04): INDEPENDENT of the legacy
# AUTO_RESUME_ENABLED flag. Production ran with AUTO_RESUME_ENABLED=false
# (set during an earlier incident), which silently disabled scraper crash
# recovery too — both of 2026-12-03's abandoned jobs sat dead for hours. The
# scraper machinery now defaults ON under its own flag; enrichment keeps
# reading the legacy flag (unchanged operations posture).
AUTO_RESUME_SCRAPER_ENABLED = os.getenv(
    "AUTO_RESUME_SCRAPER_ENABLED", "true"
).lower() in ("1", "true", "yes")

# Quota continuation (PR3): max automatic day-to-day continuations for one
# chain (a job paused at the daily allowance resumes daily until done).
# Counted per chain on quota-reason children; the crash budget
# (SCRAPER_AUTO_RESUME_MAX_RESTARTS) is separate.
SCRAPER_QUOTA_RESUME_MAX_DAYS = int(os.getenv("SCRAPER_QUOTA_RESUME_MAX_DAYS", "30"))

# Enrichment-specific: max automatic resume attempts per job CHAIN (counted on
# the root job, mirroring the scraper cap). Per-generation counting resets on
# every hop (each child starts restart_count=0), which is how the Aug 24
# hyperke-saas chain laddered to 22 cards: by the time any single job neared a
# cap, the head of the chain had moved on. Default 2 = "try twice, then leave
# it for a human" — same contract as the scraper.
ENRICHMENT_AUTO_RESUME_MAX_RESTARTS = int(
    os.getenv("ENRICHMENT_AUTO_RESUME_MAX_RESTARTS", "2")
)

# A resume claim older than this (with still no child job) is treated as
# abandoned by a crashed worker: the job becomes claimable again. The real
# claim->child gap is seconds (a CSV read + one INSERT), so 30 minutes is
# conservatively huge — no legitimate claimant can still be mid-flight.
RESUME_CLAIM_STALE_MINUTES = env_float("RESUME_CLAIM_STALE_MINUTES", "30")


def try_claim_abandoned(job_id: str) -> bool:
    """Atomically transition a job from 'running' to 'abandoned' and claim it.

    Returns True if THIS caller won the claim (i.e. the row was still
    'running' and is now 'abandoned' with our marker), False otherwise.

    The claim doubles as the abandonment itself: the compare-and-set
    ``WHERE status='running'`` guarantees exactly one writer flips the state,
    even across processes/workers (SQLite serializes writers; the rowcount
    tells us if we were first).
    """
    conn = db.get_db()
    error_text = (
        "Job was interrupted by a server restart. Your results so far are saved — "
        "the system will resume it from its last checkpoint."
    )
    cursor = conn.execute(
        """UPDATE jobs
           SET status='abandoned',
               error=?,
               updated_at=?
           WHERE job_id=? AND status='running'""",
        (error_text, _utc_now_iso(), job_id),
    )
    conn.commit()
    return cursor.rowcount == 1


def get_recently_abandoned_resumable_jobs() -> list[dict[str, Any]]:
    """Enrichment jobs abandoned by THIS boot cycle's reaper that are safe to resume.

    Selection criteria (all must hold):
    - job_type='enrichment' and status='abandoned'
    - heartbeat went stale within AUTO_RESUME_MAX_STALE_AGE_HOURS (fresh death,
      not an ancient job)
    - restart_count below the per-row cap (see note below)
    - is_resumable flag set on the row
    - no resume claim already held, OR a STALE claim (older than
      RESUME_CLAIM_STALE_MINUTES) — see the claim-recovery note below
    - no child job (a child means a restart already happened; checked again
      authoritatively inside the claim transaction)

    restart_count filter note (deliberate): this ROW-level filter uses the
    loose per-row AUTO_RESUME_MAX_RESTARTS (10), NOT the chain budget
    ENRICHMENT_AUTO_RESUME_MAX_RESTARTS (2). The authoritative cap is the
    claim's ROOT-counted check — this pre-filter cannot cheaply know the
    root (it would need a parent-walk per candidate on every boot). A chain
    at its cap therefore shows up as a candidate and is rejected by the claim
    (one log line, no side effects). That is far cheaper than walking every
    candidate's ancestry on every boot, and only at-cap chains pay the cost.

    Claim-recovery note: a worker crash between the claim COMMIT and the
    child INSERT used to leave the job permanently un-auto-resumable (nothing
    ever cleared resume_claimed_at). A claim older than
    RESUME_CLAIM_STALE_MINUTES with still no child is treated as unclaimed.
    Safe because the gunicorn arbiter kills a stalled worker at --timeout 900
    (15 min), well inside the 30-min window, and _restart_job_core's
    claim->child prefix is one synchronous run with no awaits — so an organic
    gap cannot straddle the threshold. (See claim_enrichment_resume_job for
    the full reasoning; a >30-min host-level freeze is the only theoretical
    bypass and no such mechanism exists here.)
    """
    conn = db.get_db()
    rows = conn.execute(
        """SELECT job_id, user_id, restart_count, last_heartbeat
           FROM jobs
           WHERE job_type='enrichment'
             AND status='abandoned'
             AND is_resumable=1
             AND restart_count < ?
             AND last_heartbeat IS NOT NULL
             AND datetime(last_heartbeat) >= datetime('now', ?)
             AND NOT EXISTS (SELECT 1 FROM jobs c WHERE c.parent_job_id = jobs.job_id)
             AND (
               resume_claimed_at IS NULL
               OR resume_claimed_at = ''
               OR datetime(resume_claimed_at) < datetime('now', ?)
             )""",
        (
            AUTO_RESUME_MAX_RESTARTS,
            f"-{int(AUTO_RESUME_MAX_STALE_AGE_HOURS)} hours",
            f"-{RESUME_CLAIM_STALE_MINUTES} minutes",
        ),
    ).fetchall()
    return [dict(r) for r in rows]


def get_recently_abandoned_scraper_jobs() -> list[dict[str, Any]]:
    """Freshly-abandoned scraper jobs eligible for automatic resume.

    Eligibility:
    - job_type='scraper', status='abandoned', is_resumable=1
    - abandoned within SCRAPER_AUTO_RESUME_MAX_ABANDONED_AGE_MINUTES
    - ROOT of its chain (no children of its own — a child means a resume
      already happened; if the child dies it becomes the new abandoned head)
    - root's restart_count below SCRAPER_AUTO_RESUME_MAX_RESTARTS
    """
    conn = db.get_db()
    rows = conn.execute(
        """SELECT j.job_id, j.user_id, j.restart_count, j.updated_at, j.last_heartbeat
           FROM jobs j
           WHERE j.job_type='scraper'
             AND j.status='abandoned'
             AND j.is_resumable=1
             AND j.restart_count < ?
             AND datetime(j.updated_at) >= datetime('now', ?)
             AND NOT EXISTS (
               SELECT 1 FROM jobs c WHERE c.parent_job_id = j.job_id
             )""",
        (
            SCRAPER_AUTO_RESUME_MAX_RESTARTS,
            f"-{int(SCRAPER_AUTO_RESUME_MAX_ABANDONED_AGE_MINUTES)} minutes",
        ),
    ).fetchall()
    return [dict(r) for r in rows]


def _utc_now_iso() -> str:
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat()


def claim_enrichment_resume_job(job_id: str) -> bool:
    """Atomically claim the right to resume an abandoned ENRICHMENT job.

    Port of the scraper claim (``claim_scraper_resume_job``, 5b0842a) to the
    enrichment flow. The enrichment resume child is built by
    ``_restart_job_core`` (CSV read, dedupe, runner spawn — too heavy to run
    inside a transaction), so instead of inserting the child here, this txn
    stamps a claim marker on the parent: eligibility re-check + chain-root
    attempt bump + ``resume_claimed_at`` stamp, all inside ONE
    ``BEGIN IMMEDIATE``. Concurrently-booting workers block on the reserved
    lock; after commit they re-read the row, see the marker, and bail.

    Why the marker is durable (not just in-memory): the 4 workers are separate
    processes, and the claim must survive a worker crash between claim and
    child creation. Recovery: a claim is only authoritative for
    RESUME_CLAIM_STALE_MINUTES (30 min) — after that a childless claim is
    treated as unclaimed and the job can be claimed again (the crash-orphan
    case would otherwise leave the job permanently un-auto-resumable).
    Safety of re-claiming rests on the gunicorn arbiter's murder deadline,
    NOT on the child re-check alone: _restart_job_core has no await before
    the child INSERT (it is one synchronous run: get_job -> pd.read_csv ->
    dedupe -> filter -> INSERT), and a worker whose event loop stalls mid-run
    is killed at --timeout 900 (15 min) — well inside the 30-min window — so
    an organic claim->child gap cannot straddle the stale threshold. A
    pathological pause longer than 30 min (SIGSTOP / VM freeze with the
    arbiter paused too) could in principle let two children be born; no such
    mechanism exists on this host. The marker is also cleared by
    ``_restart_job_core`` once the child row exists.

    The attempt budget lives on the chain ROOT (walk parent_job_id links under
    the txn), because each generation's child starts restart_count=0 — the
    per-row cap the previous code used resets every hop.

    Returns True if THIS caller won the claim.
    """
    import sqlite3 as _sqlite3

    conn = _sqlite3.connect(str(db.DB_PATH), timeout=30.0, isolation_level=None)
    conn.row_factory = _sqlite3.Row
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            parent = conn.execute(
                """SELECT job_id, user_id, parent_job_id, restart_count
                   FROM jobs
                   WHERE job_id=? AND job_type='enrichment'
                     AND status='abandoned'
                     AND is_resumable=1
                     AND (
                       resume_claimed_at IS NULL
                       OR resume_claimed_at = ''
                       OR datetime(resume_claimed_at) < datetime('now', ?)
                     )
                     AND NOT EXISTS (SELECT 1 FROM jobs c WHERE c.parent_job_id = jobs.job_id)""",
                (job_id, f"-{RESUME_CLAIM_STALE_MINUTES} minutes"),
            ).fetchone()
            if not parent:
                conn.execute("ROLLBACK")
                return False

            # Walk to the chain root under the write lock; the budget is
            # root-counted (per-generation counts reset every hop).
            root = parent
            hops = 0
            while root["parent_job_id"] and hops < 10:
                row = conn.execute(
                    "SELECT job_id, parent_job_id, restart_count FROM jobs WHERE job_id=?",
                    (root["parent_job_id"],),
                ).fetchone()
                if not row:
                    break
                root = row
                hops += 1
            if int(root["restart_count"] or 0) >= ENRICHMENT_AUTO_RESUME_MAX_RESTARTS:
                conn.execute("ROLLBACK")
                logger.info(
                    "Enrichment auto-resume: chain of %s at attempt cap (%d) — leaving abandoned",
                    job_id[:8], root["restart_count"],
                )
                return False

            conn.execute(
                "UPDATE jobs SET restart_count = restart_count + 1, updated_at=? WHERE job_id=?",
                (_utc_now_iso(), root["job_id"]),
            )
            conn.execute(
                "UPDATE jobs SET resume_claimed_at=?, updated_at=? WHERE job_id=?",
                (_utc_now_iso(), _utc_now_iso(), job_id),
            )
            conn.execute("COMMIT")
            logger.info(
                "Enrichment auto-resume: %s claimed (chain attempt %d)",
                job_id[:8], int(root["restart_count"] or 0) + 1,
            )
            return True
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise
    finally:
        conn.close()


async def resume_one(job_id: str, user_id: str) -> bool:
    """Resume a single abandoned ENRICHMENT job through the restart code path.

    First wins the atomic claim (``claim_enrichment_resume_job``) so only one
    of the concurrently-booting workers builds the resume child; the losers
    bail before touching the restart machinery. Then reuses
    ``enrichment.routes._restart_job_core``'s logic by invoking the function
    directly with a synthetic admin identity. This keeps a single source of
    truth for resume semantics (partial CSV carry-over, checkpoint space
    dedupe, cascade preservation).

    Returns True if a new job was created.
    """
    if not claim_enrichment_resume_job(job_id):
        logger.info("Enrichment auto-resume: lost claim on %s, skipping", job_id[:8])
        return False

    # Import inside the function: enrichment.routes imports shared.db and is
    # heavy; also avoids circular imports at module load.
    from enrichment import routes as enrichment_routes

    synthetic_user = {"user_id": user_id, "email": "auto-resume@system", "is_admin": True}

    try:
        result = await enrichment_routes._restart_job_core(
            job_id, current_user=synthetic_user, auto=True, claim_already_won=True
        )
        logger.info(
            "Auto-resume: job %s resumed as %s (total=%s)",
            job_id, result.get("job_id"), result.get("total"),
        )
        return True
    except Exception as exc:
        logger.warning("Auto-resume failed for job %s: %s", job_id, exc)
        return False


def claim_scraper_resume_job(job_id: str, reason: str = "crash") -> "str | None":
    """Atomically create the resume child for an abandoned/quota-paused scraper job.

    ``reason='crash'`` (default): the classic abandoned-job recovery — chain
    attempt cap (SCRAPER_AUTO_RESUME_MAX_RESTARTS) applies.
    ``reason='quota'`` (PR3): continuation of a job paused at the daily
    allowance (status='stopped' + quota_paused=1) — does NOT consume the
    crash budget; bounded by SCRAPER_QUOTA_RESUME_MAX_DAYS quota-children on
    the chain instead. Child carries resume_reason for the distinction.

    Everything — the eligibility re-check, the chain attempt-count bump on
    the ROOT job, and the child row INSERT — happens inside ONE
    ``BEGIN IMMEDIATE`` transaction on a dedicated connection. Concurrent
    claimants (4 workers' guard loops tick in the same second) block on the
    reserved lock; after commit they re-read, see the child, and bail. This
    closes both races the first two deploy iterations exposed:
      1. SELECT/UPDATE CAS on the thread-local conn read stale snapshots
         (no cross-process serialization) → N winners.
      2. Serializing only the counter bump still left the child INSERT
         outside the txn → rivals claimed in the gap after COMMIT.

    The child is created fully-formed (status='queued', regions copied
    verbatim, total/done counters from the chain root, result_count from the
    carried-over CSV). The parent's partial CSV is copied BEFORE the txn
    (deterministic child path); on any bail the copy is unlinked. The
    dispatcher claims the child within seconds and the standard
    checkpoint-aware runner does the work — exactly like a user-clicked
    resume, minus the HTTP layer.

    Returns the new child job_id, or None when this claimant lost / the job
    is ineligible (already has a child, chain at cap, not abandoned).
    """
    import sqlite3 as _sqlite3
    import uuid as _uuid
    from pathlib import Path as _Path
    from scraper.dispatch import safe_copy_csv

    output_dir = _Path(__file__).resolve().parent.parent / "data" / "outputs"

    conn = _sqlite3.connect(str(db.DB_PATH), timeout=30.0, isolation_level=None)
    conn.row_factory = _sqlite3.Row
    new_child_id = str(_uuid.uuid4())
    copied_csv = output_dir / f"{new_child_id}.csv"
    try:
        status_filter = (
            "status='stopped' AND quota_paused=1" if reason == "quota"
            else "status='abandoned'"
        )
        parent = conn.execute(
            f"""SELECT * FROM jobs
               WHERE job_id=? AND job_type='scraper' AND {status_filter}
                 AND is_resumable=1""",
            (job_id,),
        ).fetchone()
        if not parent:
            return None

        # Carry over the partial CSV (truncated-tail repaired). Copied before
        # the txn under the child's deterministic path; unlinked on bail.
        src = None
        if parent["output_path"]:
            candidate = _Path(parent["output_path"])
            if candidate.exists():
                src = candidate
        if src is None:
            fallback = output_dir / f"{job_id}.csv"
            if fallback.exists():
                src = fallback
        carried_rows = 0
        if src is not None and safe_copy_csv(src, copied_csv) > 0:
            import csv as _csv
            try:
                with open(copied_csv, newline="", encoding="utf-8") as f:
                    carried_rows = sum(1 for _ in _csv.DictReader(f))
            except Exception:
                carried_rows = 0

        conn.execute("BEGIN IMMEDIATE")
        try:
            # Re-check under the write lock: another claimant may have won
            # while we copied the CSV.
            parent = conn.execute(
                f"""SELECT * FROM jobs
                   WHERE job_id=? AND job_type='scraper' AND {status_filter}
                     AND is_resumable=1
                     AND NOT EXISTS (SELECT 1 FROM jobs c WHERE c.parent_job_id = jobs.job_id)""",
                (job_id,),
            ).fetchone()
            if not parent:
                conn.execute("ROLLBACK")
                copied_csv.unlink(missing_ok=True)
                return None

            # Walk to the chain root INSIDE the txn. The attempt budget lives
            # on the root: each generation's child starts restart_count=0, so
            # counting on the abandoned row would reset the cap every restart.
            root = parent
            hops = 0
            while root["parent_job_id"] and hops < 10:
                row = conn.execute(
                    "SELECT * FROM jobs WHERE job_id=?", (root["parent_job_id"],)
                ).fetchone()
                if not row:
                    break
                root = row
                hops += 1
            if reason == "quota":
                # Continuation budget: quota-reason children on the chain.
                quota_children = int(conn.execute(
                    """SELECT COUNT(*) n FROM jobs
                       WHERE resume_reason='quota'
                         AND (parent_job_id = ? OR parent_job_id IN (
                             SELECT job_id FROM jobs WHERE parent_job_id = ?))""",
                    (root["job_id"], root["job_id"]),
                ).fetchone()["n"] or 0)
                if quota_children >= SCRAPER_QUOTA_RESUME_MAX_DAYS:
                    conn.execute("ROLLBACK")
                    copied_csv.unlink(missing_ok=True)
                    logger.info(
                        "Quota continuation: chain of %s at %d-day cap — leaving paused",
                        job_id[:8], quota_children,
                    )
                    return None
            elif int(root["restart_count"] or 0) >= SCRAPER_AUTO_RESUME_MAX_RESTARTS:
                conn.execute("ROLLBACK")
                copied_csv.unlink(missing_ok=True)
                logger.info(
                    "Scraper auto-resume: chain of %s at attempt cap (%d) — leaving abandoned",
                    job_id[:8], root["restart_count"],
                )
                return None
            else:
                conn.execute(
                    "UPDATE jobs SET restart_count = restart_count + 1, updated_at=? WHERE job_id=?",
                    (_utc_now_iso(), root["job_id"]),
                )
            now = _utc_now_iso()
            conn.execute(
                """INSERT INTO jobs (job_id, user_id, job_type, status, parent_job_id,
                     query, regions, total_tasks, done_tasks, result_count,
                     is_resumable, resume_reason, created_at, updated_at)
                   VALUES (?, ?, 'scraper', 'queued', ?, ?, ?, ?, ?, ?, 1, ?, ?, ?)""",
                (
                    new_child_id, parent["user_id"], job_id,
                    parent["query"], parent["regions"],
                    int(root["total_tasks"] or 0), int(root["done_tasks"] or 0),
                    carried_rows, reason, now, now,
                ),
            )
            conn.execute("COMMIT")
            logger.info(
                "Scraper auto-resume: %s -> new child %s (carried %d rows, chain attempt %d)",
                job_id[:8], new_child_id[:8], carried_rows, int(root["restart_count"] or 0) + 1,
            )
            return new_child_id
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            copied_csv.unlink(missing_ok=True)
            raise
    finally:
        conn.close()


async def resume_one_scraper(job_id: str, user_id: str) -> bool:
    """Resume a single abandoned SCRAPER job via claim_scraper_resume_job.

    Thin wrapper: the claim function creates the queued child atomically;
    the dispatcher picks it up. No HTTP-layer involvement.
    """
    try:
        child = claim_scraper_resume_job(job_id)
        if child is None:
            logger.info("Scraper auto-resume: skipped %s (lost race / ineligible / at cap)", job_id[:8])
            return False
        return True
    except Exception as exc:
        logger.warning("Scraper auto-resume failed for job %s: %s", job_id, exc)
        return False

    try:
        # Drive the same endpoint function the UI's "Resume (N tasks)" button
        # calls — single source of truth for resume semantics.
        result = await scraper_routes.resume_scraper_job(
            job_id,
            req=scraper_routes.ResumeJobRequest(include_previous=True),
            background_tasks=None,  # unused now — resume enqueues via dispatcher
            current_user=synthetic_user,
        )
        logger.info(
            "Scraper auto-resume: job %s -> %s (pending=%s)",
            job_id[:8], result.get("job_id", "?")[:8], result.get("pending_tasks"),
        )
        return True
    except HTTPException as http_exc:
        logger.warning(
            "Scraper auto-resume skipped for %s: %s", job_id[:8], http_exc.detail
        )
        return False
    except Exception as exc:
        logger.warning("Scraper auto-resume failed for job %s: %s", job_id, exc)
        return False


async def maybe_auto_resume_abandoned_jobs() -> None:
    """Entry point called from the FastAPI lifespan after the reaper ran.

    Best-effort: never raises. Claims and resumes at most the jobs found in
    ``get_recently_abandoned_resumable_jobs``; concurrency across the 4
    workers is resolved by the atomic claim.
    """
    if not AUTO_RESUME_ENABLED:
        logger.info("Auto-resume disabled via AUTO_RESUME_ENABLED")
        return

    try:
        await asyncio.sleep(AUTO_RESUME_DELAY_SECONDS)
        candidates = get_recently_abandoned_resumable_jobs()
        if not candidates:
            logger.info("Auto-resume: no freshly-abandoned resumable jobs found")
            return

        logger.info("Auto-resume: %d candidate job(s) after boot", len(candidates))
        for job in candidates:
            job_id = job["job_id"]
            # Cheap fast-path: ANY existing child (regardless of its status)
            # means a restart already happened. The authoritative gate is the
            # atomic claim inside resume_one (BEGIN IMMEDIATE + resume_claimed_at
            # marker + root-counted attempt cap) — the 4-worker fan-out of
            # Aug 24 slipped through this SELECT-only check alone.
            if _has_child_job(job_id):
                logger.info("Auto-resume: job %s already has a restart child, skipping", job_id)
                continue
            await resume_one(job_id, job["user_id"] or "")
    except Exception as exc:
        logger.warning("Auto-resume pass failed (non-fatal): %s", exc)


# --- Enrichment runtime watchdog (2026-09-11) -------------------------------
#
# The boot-time reaper only runs at worker startup. When a worker murder is
# followed by a replacement boot whose reaper misses the job (the Sep-11
# shopify case: replacement worker booted 13s after the murder, heartbeat was
# still "fresh"), the job stays 'running' forever with a dead runner. This
# loop closes that gap the same way the scraper runtime guard does for
# scraper jobs: periodically reap heartbeat-stale running enrichment jobs and
# feed them to the SAME atomic-claim auto-resume machinery.
#
# Deliberately LONGER staleness threshold than the boot reaper's 2 minutes:
# a runner whose loop is briefly starved (but alive) must not be reaped and
# double-processed. At GUARD_STALE_MINUTES the runner has missed 20 heartbeat
# cycles; if it recovers afterwards it sees its own 'abandoned' status via
# the per-batch is_job_cancelled_or_abandoned check and stops itself, so the
# overlap is bounded to one in-flight batch.

# How often the guard polls for stale running enrichment jobs.
ENRICHMENT_GUARD_POLL_SECONDS = env_float("ENRICHMENT_GUARD_POLL_SECONDS", "60")

# A running enrichment job whose heartbeat is older than this is presumed
# dead (runner murdered with its worker) and is reaped + auto-resumed.
ENRICHMENT_GUARD_STALE_MINUTES = env_float("ENRICHMENT_GUARD_STALE_MINUTES", "10")

# Kill-switch for the whole guard loop (default on; no .env entry required).
ENABLE_ENRICHMENT_RUNTIME_GUARD = os.getenv(
    "ENABLE_ENRICHMENT_RUNTIME_GUARD", "true"
).lower() in ("1", "true", "yes")


def get_heartbeat_stale_running_enrichment_jobs(stale_minutes: float) -> list[dict[str, Any]]:
    """Enrichment jobs in 'running'/'queued' whose heartbeat is older than
    ``stale_minutes`` (and which are older than that themselves, so a job
    still in its pre-heartbeat startup window is never reaped)."""
    conn = db.get_db()
    rows = conn.execute(
        """SELECT job_id, user_id, status, last_heartbeat
           FROM jobs
           WHERE job_type='enrichment'
             AND status IN ('running', 'queued')
             AND (last_heartbeat IS NULL OR datetime(last_heartbeat) < datetime('now', ?))
             AND datetime(created_at) < datetime('now', ?)""",
        (
            f"-{int(stale_minutes)} minutes",
            f"-{int(stale_minutes)} minutes",
        ),
    ).fetchall()
    return [dict(r) for r in rows]


async def enrichment_runtime_guard_once() -> int:
    """One guard pass: reap heartbeat-stale running enrichment jobs and
    auto-resume them. Returns the number of jobs reaped by THIS pass.

    Safe across the N workers (each runs its own loop): the flip is the
    atomic ``try_claim_abandoned`` compare-and-set (exactly one winner), and
    the resume goes through ``resume_one``'s BEGIN IMMEDIATE claim with the
    root-counted attempt cap — a chain at its budget is left abandoned for a
    human, exactly like the boot path.
    """
    if not ENABLE_ENRICHMENT_RUNTIME_GUARD:
        return 0
    if not AUTO_RESUME_ENABLED:
        # Reaping without resume would still fix the "stuck forever" state,
        # but the user asked for parity with the boot path: reap + resume.
        return 0

    stale = get_heartbeat_stale_running_enrichment_jobs(ENRICHMENT_GUARD_STALE_MINUTES)
    reaped = 0
    for row in stale:
        job_id = row["job_id"]
        if not try_claim_abandoned(job_id):
            # Another worker flipped it first, or it completed/cancelled in
            # the gap between the SELECT and the UPDATE — either way, done.
            continue
        reaped += 1
        logger.warning(
            "Enrichment runtime guard: job %s had no heartbeat for >%s min "
            "(runner presumed dead) — marked abandoned, auto-resuming",
            job_id, int(ENRICHMENT_GUARD_STALE_MINUTES),
        )
        await resume_one(job_id, row.get("user_id") or "")
    return reaped


async def enrichment_runtime_guard_loop() -> None:
    """Periodic watchdog for enrichment jobs (mirror of the scraper's
    ``runtime_guard_loop``). Runs forever; a pass failure is logged and never
    propagates."""
    if not ENABLE_ENRICHMENT_RUNTIME_GUARD:
        logger.info("Enrichment runtime guard disabled via ENABLE_ENRICHMENT_RUNTIME_GUARD")
        return
    logger.info(
        "Enrichment runtime guard active (poll=%ss, stale=%smin)",
        int(ENRICHMENT_GUARD_POLL_SECONDS), int(ENRICHMENT_GUARD_STALE_MINUTES),
    )
    while True:
        await asyncio.sleep(ENRICHMENT_GUARD_POLL_SECONDS)
        try:
            await enrichment_runtime_guard_once()
        except Exception as exc:
            logger.warning("Enrichment runtime guard pass failed (non-fatal): %s", exc)


def get_quota_paused_continuation_candidates() -> list[dict[str, Any]]:
    """Quota-paused jobs eligible for automatic continuation (PR3).

    - status='stopped' AND quota_paused=1 (distinct from manual stop), root
      of its chain (no child yet), still has remaining work, AND the owner
      has allowance available right now — otherwise the dispatcher would
      just hold the child in queue (fine, but we prefer creating the child
      the moment capacity exists to keep the queue FIFO-honest).
    """
    conn = db.get_db()
    rows = conn.execute(
        """SELECT j.job_id, j.user_id, j.total_tasks, j.done_tasks, j.checkpoint_count
           FROM jobs j
           WHERE j.job_type='scraper'
             AND j.status='stopped'
             AND j.quota_paused=1
             AND j.is_resumable=1
             AND NOT EXISTS (SELECT 1 FROM jobs c WHERE c.parent_job_id = j.job_id)
             AND COALESCE(j.checkpoint_count, j.done_tasks, 0) < COALESCE(j.total_tasks, 0)"""
    ).fetchall()
    out: list[dict[str, Any]] = []
    for r in rows:
        uid = r["user_id"] or ""
        try:
            urow = conn.execute(
                "SELECT is_admin FROM users WHERE user_id = ?", (uid,)
            ).fetchone()
            if urow and urow["is_admin"]:
                continue  # admins never quota-pause; defensive
            if db.get_user_available_quota(uid, is_admin=False) <= 0:
                continue
        except sqlite3.Error:
            continue
        out.append(dict(r))
    return out


async def maybe_continue_quota_paused_jobs() -> None:
    """Guard-loop pass (PR3): continue quota-paused jobs when allowance exists.

    Creates one continuation child per paused chain (resume_reason='quota',
    crash budget untouched, capped by SCRAPER_QUOTA_RESUME_MAX_DAYS). The
    child is 'queued'; the dispatcher's existing concurrency caps and its
    PR2 quota-aware claim decide when it actually launches.
    """
    if not AUTO_RESUME_SCRAPER_ENABLED:
        return
    try:
        candidates = get_quota_paused_continuation_candidates()
        if not candidates:
            return
        logger.info("Quota continuation: %d candidate(s)", len(candidates))
        for job in candidates:
            child = claim_scraper_resume_job(job["job_id"], reason="quota")
            if child:
                logger.info(
                    "Quota continuation: %s -> child %s (resumes paused work)",
                    job["job_id"][:8], child[:8],
                )
    except Exception as exc:
        logger.warning("Quota continuation pass failed (non-fatal): %s", exc)


async def maybe_auto_resume_scraper_jobs() -> None:
    """Scraper counterpart of maybe_auto_resume_abandoned_jobs.

    Called by the dispatcher's runtime guard loop every GUARD_POLL_SECONDS and
    once at boot (after the boot reaper). Atomic in the sense that the resume
    creates a child with parent_job_id — a second caller sees the child via
    _has_child_job (baked into the candidate query) and skips. The
    restart_count bump happens BEFORE the child insert, so even a crash
    between the two only ever over-counts attempts (safe direction).

    PR3 (2026-12-04): gated by AUTO_RESUME_SCRAPER_ENABLED (default ON),
    independent of the legacy AUTO_RESUME_ENABLED flag that production keeps
    at false for enrichment.
    """
    if not AUTO_RESUME_SCRAPER_ENABLED:
        return
    try:
        candidates = get_recently_abandoned_scraper_jobs()
        if not candidates:
            return
        logger.info("Scraper auto-resume: %d candidate(s)", len(candidates))
        for job in candidates:
            await resume_one_scraper(job["job_id"], job["user_id"] or "")
    except Exception as exc:
        logger.warning("Scraper auto-resume pass failed (non-fatal): %s", exc)


def _has_child_job(job_id: str) -> bool:
    """True if this job has ANY restart-child, regardless of child status.

    A child means the resume decision already happened (manually or by a
    prior auto-resume pass). See maybe_auto_resume_abandoned_jobs.
    """
    conn = db.get_db()
    row = conn.execute(
        "SELECT 1 FROM jobs WHERE parent_job_id=? LIMIT 1",
        (job_id,),
    ).fetchone()
    return row is not None
